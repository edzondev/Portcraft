//! Motor proxy de Portcraft.
//!
//! De momento reenvía HTTP/1.1 en claro y guarda una copia de cada intercambio en un
//! [`CaptureStore`]; todavía no admite HTTPS ni WebSocket.

// Un panic provocado por datos de red corta la conexión sin un error que mostrar al usuario.
#![cfg_attr(
    not(test),
    warn(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::cast_sign_loss,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unwrap_used,
    )
)]

mod capture;
mod forward;

use std::{error::Error, io, iter, net::SocketAddr, pin::pin, sync::Arc, time::Duration};

use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use tokio::{
    net::{TcpListener, TcpStream},
    select,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

pub use capture::{
    CaptureConfig, CaptureEvent, CaptureStore, CapturedBody, ExchangeDetail, ExchangeId,
    ExchangeState, ExchangeSummary, Header, Protocol, REDACTED,
};
use forward::Forwarder;

/// Tiempo que tienen las respuestas en curso para terminar al cerrar. Un stream SSE no acaba nunca.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Evita consumir una CPU entera si `accept` falla de forma continuada.
const ACCEPT_RETRY: Duration = Duration::from_millis(50);

/// Límites del proxy.
#[derive(Clone, Debug)]
pub struct ProxyConfig {
    /// Conexiones de clientes atendidas a la vez (al menos una). Las demás esperan su turno.
    pub max_connections: usize,
    /// Plazo para conectar con el origen. Al agotarse, el cliente recibe un 504.
    pub connect_timeout: Duration,
    /// Tiempo que puede pasar el origen sin leer la petición ni enviar las cabeceras de la
    /// respuesta. Al agotarse, el cliente recibe un 504. No limita la duración de los cuerpos.
    pub response_timeout: Duration,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            max_connections: 512,
            connect_timeout: Duration::from_secs(10),
            // Holgado: el origen suele ser un servidor en desarrollo, a veces parado en un depurador.
            response_timeout: Duration::from_secs(120),
        }
    }
}

/// Proxy en ejecución. Si se descarta sin llamar a [`Proxy::shutdown`], se cierra en segundo plano.
#[derive(Debug)]
pub struct Proxy {
    local_addr: SocketAddr,
    /// No envía nada: al descartarlo, el bucle de `accept` y las conexiones saben que deben cerrar.
    stop: watch::Sender<()>,
    accept_loop: JoinHandle<()>,
    captures: CaptureStore,
}

impl Proxy {
    /// Como [`Proxy::start_with`], con los límites por defecto y un store nuevo.
    pub async fn start(addr: SocketAddr) -> io::Result<Self> {
        let captures = CaptureStore::open(CaptureConfig::default()).await?;
        Self::start_with(addr, ProxyConfig::default(), captures).await
    }

    /// Escucha en `addr` y empieza a reenviar peticiones. Con puerto 0 elige uno libre.
    ///
    /// Solo admite direcciones loopback: el proxy no pide autenticación, así que en otra dirección
    /// lo podría usar cualquiera de la red. Necesita un runtime de Tokio activo.
    pub async fn start_with(
        addr: SocketAddr,
        config: ProxyConfig,
        captures: CaptureStore,
    ) -> io::Result<Self> {
        if !addr.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{addr} no es una dirección loopback"),
            ));
        }
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        let (stop, stopping) = watch::channel(());
        Ok(Self {
            local_addr,
            stop,
            accept_loop: tokio::spawn(accept_loop(
                listener,
                Forwarder::new(&config, captures.clone()),
                config.max_connections,
                stopping,
            )),
            captures,
        })
    }

    /// Dirección real en la que escucha el proxy.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Tráfico capturado por este proxy.
    pub fn captures(&self) -> &CaptureStore {
        &self.captures
    }

    /// Deja de aceptar conexiones, cierra las inactivas y libera el puerto antes de volver.
    ///
    /// Las respuestas en curso tienen 2 segundos para terminar; después se cortan.
    pub async fn shutdown(self) -> io::Result<()> {
        drop(self.stop);
        self.accept_loop.await.map_err(io::Error::other)
    }
}

async fn accept_loop(
    listener: TcpListener,
    forwarder: Forwarder,
    max_connections: usize,
    mut stopping: watch::Receiver<()>,
) {
    let slots = Arc::new(Semaphore::new(
        max_connections.clamp(1, Semaphore::MAX_PERMITS),
    ));
    let mut connections = JoinSet::new();

    loop {
        select! {
            _ = stopping.changed() => break,
            Some(_) = connections.join_next() => {}
            accepted = accept(&listener, &slots) => match accepted {
                Ok((stream, slot)) => {
                    connections.spawn(serve(stream, slot, forwarder.clone(), stopping.clone()));
                }
                Err(_) => sleep(ACCEPT_RETRY).await,
            },
        }
    }

    drop(listener);
    let all_closed = async { while connections.join_next().await.is_some() {} };
    if timeout(SHUTDOWN_GRACE, all_closed).await.is_err() {
        connections.shutdown().await;
    }
}

/// Espera primero un hueco: mientras no lo hay, las conexiones nuevas se quedan en la cola del
/// sistema operativo en vez de rechazarse.
async fn accept(
    listener: &TcpListener,
    slots: &Arc<Semaphore>,
) -> io::Result<(TcpStream, OwnedSemaphorePermit)> {
    let slot = Arc::clone(slots)
        .acquire_owned()
        .await
        .map_err(io::Error::other)?;
    let (stream, _) = listener.accept().await?;
    Ok((stream, slot))
}

async fn serve(
    stream: TcpStream,
    _slot: OwnedSemaphorePermit,
    forwarder: Forwarder,
    mut stopping: watch::Receiver<()>,
) {
    // Solo afecta a la latencia: si falla, la conexión sirve igual.
    let _ = stream.set_nodelay(true);
    let mut connection = pin!(
        http1::Builder::new()
            .preserve_header_case(true)
            .auto_date_header(false)
            .serve_connection(
                TokioIo::new(stream),
                service_fn(|request| forwarder.forward(request)),
            )
    );

    // Un error aquí es de esta conexión (el cliente se fue o envió algo que no es HTTP).
    let _ = select! {
        result = connection.as_mut() => result,
        _ = stopping.changed() => {
            connection.as_mut().graceful_shutdown();
            connection.await
        }
    };
}

/// El motivo útil (conexión rechazada, DNS…) está en las causas, no en el error exterior.
fn error_chain(error: &dyn Error) -> String {
    iter::successors(Some(error), |error| (*error).source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}
