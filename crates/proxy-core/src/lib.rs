//! Motor proxy de Portcraft.
//!
//! Reenvía HTTP y HTTPS y guarda una copia de cada intercambio en un [`CaptureStore`]. Para ver el
//! contenido de HTTPS necesita una [`CertificateAuthority`] en la que confíe el cliente; sin ella,
//! los túneles `CONNECT` pasan cifrados y no se capturan. Todavía no admite WebSocket.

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

mod ca;
mod capture;
mod forward;
mod origin;
mod tls;
mod trust;

use std::{
    convert::Infallible,
    error::Error,
    future::poll_fn,
    io, iter,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::{Arc, OnceLock},
    time::Duration,
};

use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::{http1, http2},
    service::{Service, service_fn},
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, copy_bidirectional, join},
    net::{TcpListener, TcpStream},
    select,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::{JoinHandle, JoinSet, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_rustls::TlsAcceptor;

pub use ca::CertificateAuthority;
pub use capture::{
    BodyPolicy, CaptureConfig, CaptureEvent, CaptureStore, CapturedBody, ExchangeDetail,
    ExchangeId, ExchangeState, ExchangeSummary, Header, Protocol, REDACTED, Scheme,
};
use forward::{Forwarder, ResponseBody, Tunnel};
pub use tls::HttpsConfig;
pub use trust::{install_ca, is_ca_installed, uninstall_ca};

/// Tiempo que tienen las respuestas en curso para terminar al cerrar. Un stream SSE no acaba nunca.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Margen para que el cliente lea una respuesta que llega antes de que termine su subida.
const CLOSE_GRACE: Duration = Duration::from_secs(2);
/// Evita consumir una CPU entera si `accept` falla de forma continuada.
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// Peticiones a la vez en una conexión HTTP/2. Cada una puede abrir su propia conexión con el
/// origen. Es explícito porque el límite por defecto de hyper puede cambiar entre versiones.
const MAX_HTTP2_STREAMS: u32 = 128;

/// Límites del proxy y tratamiento de HTTPS.
#[derive(Clone, Debug)]
pub struct ProxyConfig {
    /// Conexiones de clientes atendidas a la vez (al menos una). Las demás esperan su turno. Una
    /// conexión HTTP/2 admite hasta 128 peticiones a la vez.
    pub max_connections: usize,
    /// Plazo para conectar con el origen, y otro igual para el handshake si es HTTPS. Al agotarse,
    /// el cliente recibe un 504. También limita el handshake del cliente con el proxy.
    pub connect_timeout: Duration,
    /// Tiempo que puede pasar el origen sin leer la petición ni enviar las cabeceras de la
    /// respuesta. Al agotarse, el cliente recibe un 504. No limita la duración de los cuerpos, pero
    /// también corta la conexión si el origen ya respondió y deja de leer una subida pendiente.
    pub response_timeout: Duration,
    /// Cómo se intercepta HTTPS. Con `None`, el valor por defecto, los túneles `CONNECT` pasan
    /// cifrados: interceptar sin que el cliente confíe en la CA solo rompería sus conexiones.
    pub https: Option<HttpsConfig>,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            max_connections: 512,
            connect_timeout: Duration::from_secs(10),
            // Holgado: el origen suele ser un servidor en desarrollo, a veces parado en un depurador.
            response_timeout: Duration::from_secs(120),
            https: None,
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
        let origin_tls = match &config.https {
            Some(https) => {
                let extra_roots = https.extra_origin_roots.clone();
                let config = spawn_blocking(move || tls::origin_config(&extra_roots))
                    .await
                    .map_err(io::Error::other)??;
                Some(Arc::new(config))
            }
            None => None,
        };
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        let (stop, stopping) = watch::channel(());
        Ok(Self {
            local_addr,
            stop,
            accept_loop: tokio::spawn(accept_loop(
                listener,
                Forwarder::new(&config, origin_tls, captures.clone()),
                config.max_connections,
                config.connect_timeout,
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
    /// Las respuestas en curso tienen 2 segundos para terminar; después se cortan. Los túneles sin
    /// interceptar se cortan en el acto, porque no se puede saber si tienen algo en curso.
    pub async fn shutdown(self) -> io::Result<()> {
        drop(self.stop);
        self.accept_loop.await.map_err(io::Error::other)
    }
}

async fn accept_loop(
    listener: TcpListener,
    forwarder: Forwarder,
    max_connections: usize,
    handshake_timeout: Duration,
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
                    connections.spawn(serve(
                        stream,
                        slot,
                        forwarder.clone(),
                        handshake_timeout,
                        stopping.clone(),
                    ));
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
    handshake_timeout: Duration,
    mut stopping: watch::Receiver<()>,
) {
    // Solo afecta a la latencia: si falla, la conexión sirve igual.
    let _ = stream.set_nodelay(true);
    let tunnel = OnceLock::new();
    let service = service_fn(|request| Box::pin(forwarder.forward(request, &tunnel)));
    let Some((stream, early)) = serve_http1(stream, service, &mut stopping).await else {
        return;
    };
    let Some(tunnel) = tunnel.into_inner() else {
        return close(stream, &mut stopping).await;
    };
    // hyper pudo leer, junto con el `CONNECT`, el principio de lo que va por el túnel.
    let (read, write) = stream.into_split();
    let mut client = join(io::Cursor::new(early).chain(read), write);
    let (target, tls) = match tunnel {
        Tunnel::Intercept(target, tls) => (target, tls),
        Tunnel::Bypass(mut origin) => {
            select! {
                // Si un lado corta la conexión, el otro se entera al cerrarse la suya.
                _ = copy_bidirectional(&mut client, &mut origin) => {}
                _ = stopping.changed() => {}
            }
            return;
        }
    };

    let accepted = select! {
        accepted = timeout(handshake_timeout, TlsAcceptor::from(tls).accept(client)) => accepted,
        _ = stopping.changed() => return,
    };
    // El cliente no confía en la CA, no habla TLS o no llegó a empezar: no hay a quién avisar.
    let Ok(Ok(stream)) = accepted else { return };
    let http2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
    let service = service_fn(move |request| {
        let (forwarder, target) = (forwarder.clone(), Arc::clone(&target));
        Box::pin(async move { forwarder.forward_tunneled(request, &target).await })
    });
    if http2 {
        serve_http2(stream, service, &mut stopping).await;
    } else if let Some((stream, _)) = serve_http1(stream, service, &mut stopping).await {
        close(stream, &mut stopping).await;
    }
}

/// Atiende peticiones hasta que la conexión no admite más. La devuelve sin cerrar, con los bytes
/// que sobraron, salvo que el cliente se haya ido o el proxy se esté cerrando.
async fn serve_http1<I, S>(
    stream: I,
    service: S,
    stopping: &mut watch::Receiver<()>,
) -> Option<(I, Bytes)>
where
    I: AsyncRead + AsyncWrite + Unpin,
    S: Service<Request<Incoming>, Response = Response<ResponseBody>, Error = Infallible> + Unpin,
    S::Future: Unpin,
{
    let mut connection = http1::Builder::new()
        .preserve_header_case(true)
        .auto_date_header(false)
        .serve_connection(TokioIo::new(stream), service);
    let served = select! {
        served = poll_fn(|cx| connection.poll_without_shutdown(cx)) => Some(served),
        _ = stopping.changed() => None,
    };
    match served {
        None => {
            Pin::new(&mut connection).graceful_shutdown();
            // Un error aquí es de esta conexión, igual que abajo.
            let _ = connection.await;
            None
        }
        // El cliente se fue o envió algo que no es HTTP: no queda nadie a quien esperar.
        Some(Err(_)) => None,
        Some(Ok(())) => {
            let parts = connection.into_parts();
            Some((parts.io.into_inner(), parts.read_buf))
        }
    }
}

async fn serve_http2<I, S>(stream: I, service: S, stopping: &mut watch::Receiver<()>)
where
    I: AsyncRead + AsyncWrite + Unpin,
    S: Service<Request<Incoming>, Response = Response<ResponseBody>, Error = Infallible>,
    S::Future: Send + 'static,
{
    let mut connection = pin!(
        // Cada stream es una tarea aparte, que acaba sola cuando se cierra la conexión.
        http2::Builder::new(TokioExecutor::new())
            .auto_date_header(false)
            // Los 16 KB por defecto no dan para algunas cookies que HTTP/1.1 sí deja pasar.
            .max_header_list_size(256 * 1024)
            .max_concurrent_streams(MAX_HTTP2_STREAMS)
            .serve_connection(TokioIo::new(stream), service)
    );
    select! {
        // Un error es de esta conexión, y HTTP/2 ya se lo comunicó al cliente.
        _ = connection.as_mut() => return,
        _ = stopping.changed() => connection.as_mut().graceful_shutdown(),
    }
    let _ = connection.await;
}

/// Cierra sin perder la respuesta: con datos sin leer, el sistema enviaría un reset y el cliente
/// podría descartar un 504 que ya había recibido.
async fn close<I>(mut stream: I, stopping: &mut watch::Receiver<()>)
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let closing = async {
        if stream.shutdown().await.is_ok() {
            let mut discarded = [0; 4096];
            while matches!(stream.read(&mut discarded).await, Ok(1..)) {}
        }
    };
    select! {
        _ = timeout(CLOSE_GRACE, closing) => {}
        _ = stopping.changed() => {}
    }
}

/// El motivo útil (conexión rechazada, DNS…) está en las causas, no en el error exterior.
fn error_chain(error: &dyn Error) -> String {
    iter::successors(Some(error), |error| (*error).source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}
