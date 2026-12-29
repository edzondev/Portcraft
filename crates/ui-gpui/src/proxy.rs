//! Proxy en su propio hilo, con un runtime de Tokio: GPUI usa otro ejecutor.
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    thread,
};

use proxy_core::{CaptureConfig, CaptureStore, Proxy, ProxyConfig};
use tokio::{runtime, sync::oneshot};

pub const ADDRESS: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9090);

/// Lo que necesita la interfaz de un proxy que ya acepta conexiones.
pub struct Listening {
    pub address: SocketAddr,
    pub captures: CaptureStore,
}

/// Resultado del arranque. Se puede esperar desde el ejecutor de GPUI.
pub type Startup = oneshot::Receiver<io::Result<Listening>>;

/// Hilo del proxy. Al descartarlo se cierra en segundo plano.
pub struct ProxyThread {
    /// No envía nada: el hilo termina cuando se descarta.
    stop: oneshot::Sender<()>,
    /// Tampoco envía nada: se cierra cuando el hilo ha soltado el proxy.
    stopped: oneshot::Receiver<()>,
}

impl ProxyThread {
    /// Corta las conexiones abiertas en vez de esperarlas: al salir de la app no hay tiempo.
    pub async fn stop(self) {
        drop(self.stop);
        let _ = self.stopped.await;
    }
}

pub fn start(address: SocketAddr, config: CaptureConfig) -> (ProxyThread, Startup) {
    let (stop, stopping) = oneshot::channel();
    let (running, stopped) = oneshot::channel();
    let (started, startup) = oneshot::channel();
    // Si el hilo no se puede crear, `started` se descarta y la interfaz lo muestra como un fallo.
    let _ = thread::Builder::new()
        .name("portcraft-proxy".to_owned())
        .spawn(move || {
            run(address, config, started, stopping);
            drop(running);
        });
    (ProxyThread { stop, stopped }, startup)
}

fn run(
    address: SocketAddr,
    config: CaptureConfig,
    started: oneshot::Sender<io::Result<Listening>>,
    stopping: oneshot::Receiver<()>,
) {
    // En los `send`, un fallo significa que la ventana ya se cerró.
    let runtime = match runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = started.send(Err(error));
            return;
        }
    };
    runtime.block_on(async {
        match listen(address, config).await {
            Ok(proxy) => {
                let _ = started.send(Ok(Listening {
                    address: proxy.local_addr(),
                    captures: proxy.captures().clone(),
                }));
                let _ = stopping.await;
            }
            Err(error) => {
                let _ = started.send(Err(error));
            }
        }
    });
    // Descartar el runtime esperaría a las consultas DNS pendientes.
    runtime.shutdown_background();
}

async fn listen(address: SocketAddr, config: CaptureConfig) -> io::Result<Proxy> {
    let captures = CaptureStore::open(config).await?;
    Proxy::start_with(address, ProxyConfig::default(), captures).await
}
