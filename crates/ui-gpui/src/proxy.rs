//! Proxy en su propio hilo, con un runtime de Tokio: GPUI usa otro ejecutor.
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::mpsc,
    thread,
    time::Duration,
};

use proxy_core::{CaptureConfig, CaptureStore, Proxy, ProxyConfig};
use tokio::{runtime, sync::oneshot};

pub const ADDRESS: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9090);

// Reservar tiempo para despertar ambos hilos y soltar el runtime de Tokio.
const STOP_TIMEOUT: Duration = gpui::SHUTDOWN_TIMEOUT.saturating_sub(Duration::from_millis(20));

/// Lo que necesita la interfaz de un proxy que ya acepta conexiones.
pub struct Listening {
    pub address: SocketAddr,
    pub captures: CaptureStore,
    #[cfg(windows)]
    pub system: SystemControl,
}

/// Los cambios de WinINet se serializan con el cierre en el hilo del proxy.
#[cfg(windows)]
pub struct SystemControl(tokio::sync::mpsc::UnboundedSender<oneshot::Sender<io::Result<bool>>>);

#[cfg(windows)]
impl SystemControl {
    pub fn toggle(&self) -> oneshot::Receiver<io::Result<bool>> {
        let (reply, result) = oneshot::channel();
        let _ = self.0.send(reply);
        result
    }
}

pub type Startup = oneshot::Receiver<io::Result<Listening>>;

pub struct ProxyThread {
    stop: oneshot::Sender<()>,
    stopped: mpsc::Receiver<io::Result<()>>,
}

impl ProxyThread {
    /// Espera la restauración y el cierre incluso si GPUI ya no sondea futuros.
    pub fn stop(self) -> io::Result<()> {
        let _ = self.stop.send(());
        self.stopped
            .recv_timeout(STOP_TIMEOUT)
            .map_err(|error| match error {
                mpsc::RecvTimeoutError::Timeout => io::Error::new(io::ErrorKind::TimedOut, error),
                mpsc::RecvTimeoutError::Disconnected => io::Error::other(error),
            })?
    }
}

pub fn start(address: SocketAddr, config: CaptureConfig) -> (ProxyThread, Startup) {
    let (stop, stopping) = oneshot::channel();
    let (finished, stopped) = mpsc::channel();
    let (started, startup) = oneshot::channel();
    // Si el hilo no se puede crear, se cierran los canales y la UI muestra el fallo.
    let _ = thread::Builder::new()
        .name("portcraft-proxy".to_owned())
        .spawn(move || {
            let result = run(address, config, started, stopping);
            let _ = finished.send(result);
        });
    (ProxyThread { stop, stopped }, startup)
}

fn run(
    address: SocketAddr,
    config: CaptureConfig,
    started: oneshot::Sender<io::Result<Listening>>,
    stopping: oneshot::Receiver<()>,
) -> io::Result<()> {
    let runtime = match runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = started.send(Err(error));
            return Ok(());
        }
    };
    let result = runtime.block_on(async {
        let proxy = match listen(address, config).await {
            Ok(proxy) => proxy,
            Err(error) => {
                let _ = started.send(Err(error));
                return Ok(());
            }
        };
        #[cfg(windows)]
        let (control, commands) = tokio::sync::mpsc::unbounded_channel();
        let _ = started.send(Ok(Listening {
            address: proxy.local_addr(),
            captures: proxy.captures().clone(),
            #[cfg(windows)]
            system: SystemControl(control),
        }));

        #[cfg(windows)]
        let restored = serve_system_proxy(proxy.local_addr().port(), commands, stopping).await;
        #[cfg(not(windows))]
        let restored = {
            let _ = stopping.await;
            Ok(())
        };

        // Una conexión infinita podría agotar los dos segundos de gracia de
        // proxy-core. Darle tiempo para soltar el listener y drenar las cortas.
        let closed = tokio::time::timeout(gpui::SHUTDOWN_TIMEOUT / 2, proxy.shutdown())
            .await
            .unwrap_or(Ok(()));
        restored.and(closed)
    });
    // Cancela lo que no drenó sin esperar indefinidamente por las consultas DNS.
    runtime.shutdown_timeout(Duration::from_millis(20));
    result
}

#[cfg(windows)]
async fn serve_system_proxy(
    port: u16,
    mut commands: tokio::sync::mpsc::UnboundedReceiver<oneshot::Sender<io::Result<bool>>>,
    mut stopping: oneshot::Receiver<()>,
) -> io::Result<()> {
    let mut active: Option<watchdog::SystemProxy> = None;
    loop {
        tokio::select! {
            biased;
            _ = &mut stopping => break,
            Some(reply) = commands.recv() => {
                let result = if let Some(guard) = &mut active {
                    guard.restore().map(|()| {
                        active = None;
                        false
                    })
                } else {
                    watchdog::SystemProxy::enable(port).map(|guard| {
                        active = Some(guard);
                        true
                    })
                };
                let _ = reply.send(result);
            }
        }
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
