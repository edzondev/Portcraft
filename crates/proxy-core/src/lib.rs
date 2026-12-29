//! Motor proxy de Portcraft.
//!
//! De momento reenvía HTTP/1.1 en claro; todavía no admite HTTPS ni WebSocket.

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

mod forward;

use std::{io, net::SocketAddr, pin::pin, time::Duration};

use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use tokio::{
    net::{TcpListener, TcpStream},
    select,
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

use forward::OriginClient;

/// Tiempo que tienen las respuestas en curso para terminar al cerrar. Un stream SSE no acaba nunca.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Evita consumir una CPU entera si `accept` falla de forma continuada.
const ACCEPT_RETRY: Duration = Duration::from_millis(50);

/// Proxy en ejecución. Si se descarta sin llamar a [`Proxy::shutdown`], se cierra en segundo plano.
#[derive(Debug)]
pub struct Proxy {
    local_addr: SocketAddr,
    /// No envía nada: al descartarlo, el bucle de `accept` y las conexiones saben que deben cerrar.
    stop: watch::Sender<()>,
    accept_loop: JoinHandle<()>,
}

impl Proxy {
    /// Escucha en `addr` y empieza a reenviar peticiones. Con puerto 0 elige uno libre.
    ///
    /// Necesita un runtime de Tokio activo.
    pub async fn start(addr: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        let (stop, stopping) = watch::channel(());
        Ok(Self {
            local_addr,
            stop,
            accept_loop: tokio::spawn(accept_loop(listener, stopping)),
        })
    }

    /// Dirección real en la que escucha el proxy.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Deja de aceptar conexiones, cierra las inactivas y libera el puerto antes de volver.
    ///
    /// Las respuestas en curso tienen 2 segundos para terminar; después se cortan.
    pub async fn shutdown(self) -> io::Result<()> {
        drop(self.stop);
        self.accept_loop.await.map_err(io::Error::other)
    }
}

async fn accept_loop(listener: TcpListener, mut stopping: watch::Receiver<()>) {
    let client = forward::origin_client();
    let mut connections = JoinSet::new();

    loop {
        select! {
            _ = stopping.changed() => break,
            Some(_) = connections.join_next() => {}
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(serve(stream, client.clone(), stopping.clone()));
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

async fn serve(stream: TcpStream, client: OriginClient, mut stopping: watch::Receiver<()>) {
    // Solo afecta a la latencia: si falla, la conexión sirve igual.
    let _ = stream.set_nodelay(true);
    let mut connection = pin!(
        http1::Builder::new()
            .preserve_header_case(true)
            .auto_date_header(false)
            .serve_connection(
                TokioIo::new(stream),
                service_fn(|request| forward::forward(client.clone(), request)),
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
