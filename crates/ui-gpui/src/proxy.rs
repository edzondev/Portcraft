//! Proxy en su propio hilo, con un runtime de Tokio: GPUI usa otro ejecutor.
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    thread,
    time::{Duration, Instant},
};

use proxy_core::{CaptureConfig, CaptureStore, Proxy, ProxyConfig, ReplayConfig};
#[cfg(windows)]
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use tokio::{runtime, sync::oneshot};

use crate::{https, replay::Replays, webhooks};

pub const ADDRESS: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9090);

// La restauración y el drenaje comparten un único plazo. Reservar tiempo para
// soltar el runtime y entregar la confirmación al ejecutor de GPUI.
const RUNTIME_MARGIN: Duration = Duration::from_millis(20);
const GPUI_MARGIN: Duration = Duration::from_millis(20);

fn proxy_budget(elapsed: Duration) -> Duration {
    gpui::SHUTDOWN_TIMEOUT
        .saturating_sub(GPUI_MARGIN)
        .saturating_sub(RUNTIME_MARGIN)
        .saturating_sub(elapsed)
}

/// Lo que necesita la interfaz de un proxy que ya acepta conexiones.
pub struct Listening {
    pub address: SocketAddr,
    pub captures: CaptureStore,
    pub replays: Replays,
    pub https: https::Control,
    pub webhooks: webhooks::Control,
    #[cfg(windows)]
    pub system: SystemControl,
}

#[cfg(windows)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SystemState {
    Off,
    On,
    /// Activo, pero quien abrió Portcraft puede cerrar a la vez el watchdog que lo restauraría.
    Unprotected,
}

#[cfg(windows)]
enum SystemCommand {
    Toggle(oneshot::Sender<io::Result<SystemState>>),
    Stop,
}

#[cfg(windows)]
pub struct SystemControl(mpsc::Sender<SystemCommand>);

#[cfg(windows)]
impl SystemControl {
    pub fn toggle(&self) -> oneshot::Receiver<io::Result<SystemState>> {
        let (reply, result) = oneshot::channel();
        let _ = self.0.send(SystemCommand::Toggle(reply));
        result
    }
}

pub type Startup = oneshot::Receiver<io::Result<Listening>>;

pub struct ProxyThread {
    stop: oneshot::Sender<Instant>,
    stopped: oneshot::Receiver<io::Result<()>>,
}

impl ProxyThread {
    /// Envía la orden de forma síncrona. GPUI espera la confirmación sin
    /// bloquear su ejecutor en una llamada a WinINet ni en recv_timeout.
    pub fn stop(self) -> impl Future<Output = io::Result<()>> {
        let _ = self.stop.send(Instant::now());
        async move { self.stopped.await.map_err(io::Error::other)? }
    }
}

/// Arranca sin interceptar HTTPS: de eso se encarga `Listening::https`.
pub fn start(
    address: SocketAddr,
    config: CaptureConfig,
    setup: https::Setup,
) -> (ProxyThread, Startup) {
    let (stop, stopping) = oneshot::channel();
    let (finished, stopped) = oneshot::channel();
    let (started, startup) = oneshot::channel();
    // Si el hilo no se puede crear, se cierran los canales y la UI muestra el fallo.
    let _ = thread::Builder::new()
        .name("portcraft-proxy".to_owned())
        .spawn(move || {
            let result = run(address, config, setup, started, stopping);
            let _ = finished.send(result);
        });
    (ProxyThread { stop, stopped }, startup)
}

fn run(
    address: SocketAddr,
    config: CaptureConfig,
    setup: https::Setup,
    started: oneshot::Sender<io::Result<Listening>>,
    stopping: oneshot::Receiver<Instant>,
) -> io::Result<()> {
    let runtime = match runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = started.send(Err(error));
            return Ok(());
        }
    };
    let mut shutdown_start = None;
    let result = runtime.block_on(async {
        let mut proxy = match listen(address, config).await {
            Ok(proxy) => proxy,
            Err(error) => {
                let _ = started.send(Err(error));
                return Ok(());
            }
        };
        #[cfg(windows)]
        let (control, commands) = mpsc::channel();
        #[cfg(windows)]
        let closing = Arc::new(AtomicBool::new(false));
        #[cfg(windows)]
        let worker = {
            let port = proxy.local_addr().port();
            let closing = closing.clone();
            tokio::task::spawn_blocking(move || serve_system_proxy(port, commands, &closing))
        };
        let (https, requests) = https::channel();
        let (webhooks, orders) = webhooks::channel();
        let captures = proxy.captures().clone();
        // Fuera de `serve`, que se descarta al cerrar, para detenerlo con el resto.
        let mut receiver = None;
        let replays = ReplayConfig {
            extra_origin_roots: setup.origin_roots.clone(),
            ..ReplayConfig::default()
        };
        let _ = started.send(Ok(Listening {
            address: proxy.local_addr(),
            captures: proxy.captures().clone(),
            replays: Replays::new(proxy.captures().clone(), replays),
            https,
            webhooks,
            #[cfg(windows)]
            system: SystemControl(control.clone()),
        }));

        // Al cerrar no se espera a que el usuario conteste a Windows.
        let start = tokio::select! {
            start = stopping => start.unwrap_or_else(|_| Instant::now()),
            never = https::serve(&mut proxy, setup, requests) => match never {},
            never = webhooks::serve(&mut receiver, captures, orders) => match never {},
        };
        shutdown_start = Some(start);
        #[cfg(windows)]
        let restored = {
            closing.store(true, Ordering::Release);
            let _ = control.send(SystemCommand::Stop);
            await_restore(worker, proxy_budget(start.elapsed())).await
        };
        #[cfg(not(windows))]
        let restored = Ok(());

        // Una conexión infinita podría agotar los dos segundos de gracia de
        // proxy-core. Darle tiempo para soltar el listener y drenar las cortas. El receptor se detiene
        // a la vez, dentro del mismo plazo.
        let closing = async {
            let (proxy, webhooks) = tokio::join!(proxy.shutdown(), webhooks::stop(&mut receiver));
            proxy.and(webhooks)
        };
        let closed = tokio::time::timeout(proxy_budget(start.elapsed()), closing)
            .await
            .unwrap_or(Ok(()));
        restored.and(closed)
    });
    // Cancela lo que no drenó sin esperar indefinidamente por las consultas DNS.
    let remaining = shutdown_start.map_or(RUNTIME_MARGIN, |start| {
        gpui::SHUTDOWN_TIMEOUT
            .saturating_sub(GPUI_MARGIN)
            .saturating_sub(start.elapsed())
    });
    runtime.shutdown_timeout(remaining.min(RUNTIME_MARGIN));
    result
}

#[cfg(windows)]
async fn await_restore(
    worker: tokio::task::JoinHandle<io::Result<()>>,
    budget: Duration,
) -> io::Result<()> {
    tokio::time::timeout(budget, worker)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "WinINet shutdown timed out"))?
        .map_err(io::Error::other)?
}

/// Un único trabajador bloqueante posee el guard y lo descarta en el mismo
/// hilo. Nunca se ejecutan dos modificaciones del registro en paralelo.
#[cfg(windows)]
fn serve_system_proxy(
    port: u16,
    commands: mpsc::Receiver<SystemCommand>,
    closing: &AtomicBool,
) -> io::Result<()> {
    let mut active: Option<watchdog::SystemProxy> = None;
    let cancelled = || closing.load(Ordering::Acquire);
    while let Ok(SystemCommand::Toggle(reply)) = commands.recv() {
        if cancelled() {
            break;
        }
        let result = if let Some(guard) = &mut active {
            guard.restore().map(|()| {
                active = None;
                SystemState::Off
            })
        } else {
            watchdog::SystemProxy::enable(port, cancelled).map(|guard| {
                let state = if guard.confined() {
                    SystemState::Unprotected
                } else {
                    SystemState::On
                };
                active = Some(guard);
                state
            })
        };
        let _ = reply.send(result);
    }
    // Restaurar antes de apagar el listener. Drop y el watchdog son los respaldos.
    if let Some(mut guard) = active {
        guard.restore()?;
    }
    Ok(())
}

async fn listen(address: SocketAddr, config: CaptureConfig) -> io::Result<Proxy> {
    let captures = CaptureStore::open(config).await?;
    Proxy::start_with(address, ProxyConfig::default(), captures).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_budget_accounts_for_restoration_and_runtime_teardown() {
        let initial = proxy_budget(Duration::ZERO);
        assert!(initial + RUNTIME_MARGIN < gpui::SHUTDOWN_TIMEOUT);
        let restore = Duration::from_millis(85);
        assert_eq!(proxy_budget(restore), initial - restore);
        assert_eq!(proxy_budget(initial), Duration::ZERO);
        assert_eq!(proxy_budget(gpui::SHUTDOWN_TIMEOUT), Duration::ZERO);
    }

    #[tokio::test]
    async fn stop_signals_immediately_and_awaits_worker_completion() {
        let (stop, mut stopping) = oneshot::channel();
        let (finished, stopped) = oneshot::channel();
        let before = Instant::now();
        let done = ProxyThread { stop, stopped }.stop();
        assert!(stopping.try_recv().unwrap() >= before);
        finished
            .send(Err(io::Error::from(io::ErrorKind::PermissionDenied)))
            .unwrap();
        assert_eq!(
            done.await.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn a_stalled_system_worker_cannot_hold_shutdown_open() {
        let (release, blocked) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let _ = blocked.recv_timeout(Duration::from_secs(3));
            Ok(())
        });
        let result = await_restore(worker, Duration::from_millis(25)).await;
        let _ = release.send(());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
    }
}
