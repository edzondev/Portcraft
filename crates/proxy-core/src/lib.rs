//! Motor proxy de Portcraft.
//!
//! Reenvía HTTP, HTTPS y WebSocket y guarda una copia de cada intercambio en un [`CaptureStore`].
//! Para ver el contenido de `https://` y `wss://` necesita una [`CertificateAuthority`] en la que
//! confíe el cliente; sin ella pasan cifrados y no se capturan.
//!
//! De los WebSocket y de las respuestas SSE se captura cada mensaje según llega. Los mensajes de un
//! WebSocket no van comprimidos aunque los dos extremos sepan hacerlo, y uno de más de 64 MB cierra
//! la conexión.
//!
//! Una petición capturada se puede volver a enviar con [`replay()`]. Un [`WebhookReceiver`] captura
//! además los webhooks que se envíen a este equipo y los entrega a un servidor local, el
//! [`WebhookTarget`].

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
mod replay;
mod tls;
mod trust;
mod webhook;
mod websocket;

use std::{
    convert::Infallible,
    error::Error,
    future::poll_fn,
    io, iter, mem,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::{Arc, OnceLock},
    time::Duration,
};

use hyper::{
    Request, Response,
    body::{Body, Bytes, Incoming},
    http::uri::Authority,
    server::conn::{http1, http2},
    service::{Service, service_fn},
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::ServerConfig;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, copy_bidirectional, join, split},
    net::{TcpListener, TcpStream},
    select,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};
use tokio_rustls::TlsAcceptor;

pub use ca::CertificateAuthority;
pub use capture::{
    BodyPolicy, CaptureConfig, CaptureEvent, CaptureStore, CapturedBody, Direction, Discarded,
    ExchangeDetail, ExchangeId, ExchangeState, ExchangeSummary, Header, MessageKind, Protocol,
    REDACTED, Scheme, StreamKind, StreamMessage, StreamMessages,
};
use forward::{Forwarder, ResponseBody, Target, Tunnel};
use origin::{Dialed, Purpose};
pub use replay::{ReplayBody, ReplayConfig, ReplayError, ReplayRequest, Replayed, replay};
pub use tls::HttpsConfig;
pub use trust::{install_ca, is_ca_installed, uninstall_all_cas, uninstall_ca, user_declined};
pub use webhook::{InvalidWebhookTarget, WebhookConfig, WebhookReceiver, WebhookTarget};

/// Tiempo que tienen las respuestas en curso para terminar al cerrar. Un stream SSE no acaba nunca.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Margen para que el cliente lea una respuesta que llega antes de que termine su subida.
const CLOSE_GRACE: Duration = Duration::from_secs(2);
/// Evita consumir una CPU entera si `accept` falla de forma continuada.
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// Peticiones a la vez en una conexión HTTP/2. Cada una puede abrir su propia conexión con el
/// origen. Es explícito porque el límite por defecto de hyper puede cambiar entre versiones.
const MAX_HTTP2_STREAMS: u32 = 128;
/// Primer byte de lo que envía un cliente TLS: el tipo de registro del handshake.
const TLS_HANDSHAKE: u8 = 0x16;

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
    /// cifrados: interceptar sin que el cliente confíe en la CA solo rompería sus conexiones. Lo
    /// único que se lee entonces de un túnel es un WebSocket sin cifrar (`ws://`).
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
    /// También lo tiene el bucle de `accept`: guardarlo aquí permite cambiar de bucle sin soltar el
    /// puerto.
    listener: Arc<TcpListener>,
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
        let listener = Arc::new(TcpListener::bind(addr).await?);
        let local_addr = listener.local_addr()?;
        let (stop, accept_loop) = accept_with(&listener, &config, &captures).await?;
        Ok(Self {
            listener,
            local_addr,
            stop,
            accept_loop,
            captures,
        })
    }

    /// Cambia de configuración sin soltar el puerto ni perder lo capturado.
    ///
    /// Las conexiones nuevas usan `config` sin esperar a las que ya había, que se cierran como en
    /// [`Proxy::shutdown`]. Al volver no queda ninguna de ellas: ni un túnel que se siga sin
    /// capturar ni una conexión que se siga interceptando. Si `config` no es válida, todo queda
    /// como estaba.
    pub async fn restart_with(&mut self, config: ProxyConfig) -> io::Result<()> {
        let (stop, accept_loop) = accept_with(&self.listener, &config, &self.captures).await?;
        // Al descartar el anterior, su bucle deja de aceptar y cierra sus conexiones.
        self.stop = stop;
        let previous = mem::replace(&mut self.accept_loop, accept_loop);
        // Si acabó en un panic, sus conexiones se han cortado igual.
        let _ = previous.await;
        Ok(())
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
    /// interceptar se cortan en el acto, porque no se puede saber si tienen algo en curso, y los
    /// WebSocket también, después de avisar a los dos lados con un cierre 1001.
    pub async fn shutdown(self) -> io::Result<()> {
        drop(self.stop);
        drop(self.listener);
        self.accept_loop.await.map_err(io::Error::other)
    }
}

/// Empieza a aceptar conexiones, salvo que `config` no sea válida. Se detiene al descartar el canal
/// que devuelve.
async fn accept_with(
    listener: &Arc<TcpListener>,
    config: &ProxyConfig,
    captures: &CaptureStore,
) -> io::Result<(watch::Sender<()>, JoinHandle<()>)> {
    let origin_tls = match &config.https {
        Some(https) => Some(tls::origin_config(&https.extra_origin_roots).await?),
        None => None,
    };
    let (stop, stopping) = watch::channel(());
    let accept_loop = tokio::spawn(accept_loop(
        Arc::clone(listener),
        Forwarder::new(config, origin_tls, captures.clone(), Purpose::Proxy),
        config.max_connections,
        config.connect_timeout,
        stopping,
    ));
    Ok((stop, accept_loop))
}

async fn accept_loop(
    listener: Arc<TcpListener>,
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
    let Some((stream, early)) = serve_http1(&http1_server(), stream, service, &mut stopping).await
    else {
        return;
    };
    let Some(tunnel) = tunnel.into_inner() else {
        return close(stream, &mut stopping).await;
    };
    // hyper pudo leer, junto con la última petición, el principio de lo que viene detrás.
    let client = unread(stream, early);
    match tunnel {
        Tunnel::Intercept(authority, tls) => {
            intercept(
                client,
                authority,
                tls,
                &forwarder,
                handshake_timeout,
                &mut stopping,
            )
            .await;
        }
        Tunnel::Detect(authority, origin) => {
            detect(client, authority, origin, &forwarder, &mut stopping).await;
        }
        Tunnel::Bypass(origin) => copy(client, origin.stream, &mut stopping).await,
        Tunnel::WebSocket(websocket) => websocket.relay(client, &mut stopping).await,
    }
}

/// Atiende un túnel cuyo contenido se puede descifrar.
async fn intercept<C>(
    mut client: C,
    authority: Authority,
    tls: Arc<ServerConfig>,
    forwarder: &Forwarder,
    handshake_timeout: Duration,
    stopping: &mut watch::Receiver<()>,
) where
    C: AsyncRead + AsyncWrite + Unpin,
{
    let mut early = Vec::new();
    let started = select! {
        read = timeout(handshake_timeout, client.read_buf(&mut early)) => matches!(read, Ok(Ok(1..))),
        _ = stopping.changed() => return,
    };
    if !started {
        return;
    }
    let encrypted = early.first() == Some(&TLS_HANDSHAKE);
    let client = unread(client, early.into());
    if !encrypted {
        let target = Target {
            scheme: Scheme::Http,
            authority,
        };
        return serve_tunneled(client, forwarder, &target, stopping).await;
    }
    let accepted = select! {
        accepted = timeout(handshake_timeout, TlsAcceptor::from(tls).accept(client)) => accepted,
        _ = stopping.changed() => return,
    };
    // El cliente no confía en la CA o no llegó a terminar: no hay a quién avisar.
    let Ok(Ok(stream)) = accepted else { return };
    let target = Target {
        scheme: Scheme::Https,
        authority,
    };
    if stream.get_ref().1.alpn_protocol() != Some(b"h2") {
        return serve_tunneled(stream, forwarder, &target, stopping).await;
    }
    let (forwarder, target) = (forwarder.clone(), Arc::new(target));
    let service = service_fn(move |request| {
        let (forwarder, target) = (forwarder.clone(), Arc::clone(&target));
        async move {
            // Los navegadores abren los WebSocket en una conexión HTTP/1.1 aparte, porque el proxy
            // no anuncia que los admita en HTTP/2 (RFC 8441).
            let websocket = OnceLock::new();
            forwarder
                .forward_tunneled(request, &target, &websocket)
                .await
        }
    });
    serve_http2(stream, service, stopping).await;
}

/// Atiende un túnel que no se puede descifrar: solo se captura si es un WebSocket sin cifrar.
async fn detect<C>(
    mut client: C,
    authority: Authority,
    origin: Dialed,
    forwarder: &Forwarder,
    stopping: &mut watch::Receiver<()>,
) where
    C: AsyncRead + AsyncWrite + Unpin,
{
    let mut early = Vec::new();
    let websocket = select! {
        websocket = starts_websocket(&mut client, &mut early, &origin.stream) => websocket,
        _ = stopping.changed() => return,
    };
    let client = unread(client, early.into());
    if !websocket {
        return copy(client, origin.stream, stopping).await;
    }
    let forwarder = forwarder.starting_with(origin);
    let target = Target {
        scheme: Scheme::Http,
        authority,
    };
    serve_tunneled(client, &forwarder, &target, stopping).await;
}

/// Pone delante de `stream` los bytes que ya se leyeron de él.
fn unread<I>(stream: I, early: Bytes) -> impl AsyncRead + AsyncWrite + Unpin
where
    I: AsyncRead + AsyncWrite,
{
    let (read, write) = split(stream);
    join(io::Cursor::new(early).chain(read), write)
}

/// Copia los bytes de un túnel que no se intercepta.
async fn copy<C>(mut client: C, mut origin: TcpStream, stopping: &mut watch::Receiver<()>)
where
    C: AsyncRead + AsyncWrite + Unpin,
{
    select! {
        // Si un lado corta la conexión, el otro se entera al cerrarse la suya.
        _ = copy_bidirectional(&mut client, &mut origin) => {}
        _ = stopping.changed() => {}
    }
}

/// Lee de un túnel en `early` hasta saber si el cliente abre un WebSocket sin cifrar.
///
/// No hace falta un plazo: con otros protocolos se sabe con los primeros bytes, y un cliente que no
/// envía nada tampoco recibiría nada sin el proxy.
async fn starts_websocket<C>(client: &mut C, early: &mut Vec<u8>, origin: &TcpStream) -> bool
where
    C: AsyncRead + Unpin,
{
    let mut first = [0];
    loop {
        select! {
            read = client.read_buf(early) => if !matches!(read, Ok(1..)) {
                return false;
            },
            // En HTTP el servidor no habla primero. También se despierta si cierra la conexión.
            _ = origin.peek(&mut first) => return false,
        }
        if let Some(websocket) = websocket::is_handshake(early) {
            return websocket;
        }
    }
}

/// Atiende las peticiones HTTP/1 de un túnel y, si una abre un WebSocket, reenvía sus mensajes.
async fn serve_tunneled<I>(
    stream: I,
    forwarder: &Forwarder,
    target: &Target,
    stopping: &mut watch::Receiver<()>,
) where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let websocket = OnceLock::new();
    let service =
        service_fn(|request| Box::pin(forwarder.forward_tunneled(request, target, &websocket)));
    let Some((stream, early)) = serve_http1(&http1_server(), stream, service, stopping).await
    else {
        return;
    };
    match websocket.into_inner() {
        Some(websocket) => websocket.relay(unread(stream, early), stopping).await,
        None => close(stream, stopping).await,
    }
}

/// Lo que comparten el proxy y el receptor de webhooks al hablar HTTP/1.
fn http1_server() -> http1::Builder {
    let mut server = http1::Builder::new();
    server.preserve_header_case(true).auto_date_header(false);
    server
}

/// Atiende peticiones hasta que la conexión no admite más. La devuelve sin cerrar, con los bytes
/// que sobraron, salvo que el cliente se haya ido o el proxy se esté cerrando.
async fn serve_http1<I, S, B>(
    server: &http1::Builder,
    stream: I,
    service: S,
    stopping: &mut watch::Receiver<()>,
) -> Option<(I, Bytes)>
where
    I: AsyncRead + AsyncWrite + Unpin,
    S: Service<Request<Incoming>, Response = Response<B>, Error = Infallible> + Unpin,
    S::Future: Unpin,
    B: Body<Data = Bytes> + 'static,
    B::Error: Into<Box<dyn Error + Send + Sync>>,
{
    let mut connection = server.serve_connection(TokioIo::new(stream), service);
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
        // Aunque el proxy se esté cerrando, intenta al menos avisar de que la conexión termina.
        biased;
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
