//! Receptor local de webhooks: los captura como el proxy y los reenvía a un servidor de este equipo. Sin
//! él, responde 200.

mod delivery;
mod target;

use std::{
    convert::Infallible,
    future::poll_fn,
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use http_body_util::{BodyExt, Either};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Body, Bytes, Incoming},
    header::{ALLOW, CONNECTION, CONTENT_TYPE, HeaderValue},
    http::request,
    service::service_fn,
};
use hyper_util::rt::TokioTimer;
use socket2::{Domain, Socket, Type};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    select,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, watch},
    task::{JoinHandle, JoinSet},
    time::{Sleep, sleep, timeout},
};

use crate::{
    ACCEPT_RETRY, SHUTDOWN_GRACE,
    capture::{BodyFormat, CaptureStore, Receiver, Receiving, Side, Tap, to_usize},
    close, error_chain, http1_server,
    replay::Chunks,
    serve_http1,
};

use delivery::{Deliveries, Relay, Undelivered, Webhook, deliver};
pub use target::{InvalidWebhookTarget, WebhookTarget};

/// Puertos que se prueban si se pide uno libre: el que elige Windows para `127.0.0.1` puede estar
/// ocupado en `::1`.
const FREE_PORT_ATTEMPTS: u32 = 10;
/// `WSAEAFNOSUPPORT`: Windows tiene IPv6 desactivado.
const NO_IPV6: i32 = 10047;
/// Conexiones que esperan en cada dirección a que haya un hueco. Es lo que usa tokio.
const BACKLOG: i32 = 1024;
/// Límite de los plazos. Con uno que no cabe en el reloj, hyper haría panic en cada conexión.
const MAX_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

/// Puerto y límites del receptor de webhooks.
#[derive(Clone, Debug)]
pub struct WebhookConfig {
    /// Puerto en `127.0.0.1` y en `::1`. Con 0 elige uno libre.
    pub port: u16,
    /// Bytes que puede ocupar un cuerpo, este tamaño incluido. Uno mayor recibe un 413.
    ///
    /// Si es mayor que [`CaptureConfig::max_body_size`](crate::CaptureConfig::max_body_size), lo que
    /// pase de ahí se acepta sin guardarse.
    ///
    /// Con [`WebhookConfig::forward_to`], cada cuerpo ocupa memoria hasta que se entrega: no se envía
    /// nada al destino hasta tenerlo entero. [`WebhookConfig::max_memory`] limita la de todos.
    pub max_body_size: u64,
    /// Conexiones atendidas a la vez (al menos una). Las demás esperan su turno.
    pub max_connections: usize,
    /// Bytes que pueden sumar los cuerpos que esperan a entregarse a [`WebhookConfig::forward_to`],
    /// también los que se están recibiendo. Como mucho, 4 GB. El que no cabe recibe un 503, y el
    /// remitente puede volver a enviarlo; si es menor que `max_body_size`, hay cuerpos que no cabrán
    /// nunca. Sin destino no se retienen: cada conexión ocupa como mucho los 64 KB de su copia para la
    /// captura.
    pub max_memory: usize,
    /// Plazo para recibir las cabeceras de una petición y otro igual para su cuerpo. Una conexión sin
    /// peticiones se cierra también al agotarse, y una en la que el cliente pase ese tiempo sin leer
    /// las respuestas. Como mucho, 24 horas.
    pub read_timeout: Duration,
    /// Único servidor al que se reenvían los webhooks, sea cual sea la URL o el `Host` que lleven. Con
    /// `None`, el valor por defecto, se capturan sin más.
    pub forward_to: Option<WebhookTarget>,
    /// Plazo para que el destino reciba un webhook y termine de contestarlo. Si se agota antes de que
    /// empiece la respuesta, o si la empezó sin leerlo entero, el remitente recibe un 504; si es después,
    /// se le corta la conexión. Cuenta también el tiempo que el destino espere a que el remitente lea.
    /// Como mucho, 24 horas.
    pub forward_timeout: Duration,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            // El siguiente al del proxy en la aplicación.
            port: 9091,
            max_body_size: 10 * 1024 * 1024,
            max_connections: 512,
            max_memory: 64 * 1024 * 1024,
            read_timeout: Duration::from_secs(30),
            forward_to: None,
            forward_timeout: Duration::from_secs(30),
        }
    }
}

/// Receptor de webhooks en ejecución. Si se descarta sin llamar a [`WebhookReceiver::shutdown`], se
/// cierra en segundo plano.
///
/// Acepta peticiones `POST` con JSON o un formulario `application/x-www-form-urlencoded`, los
/// formatos en los que la captura sabe tapar secretos, y responde 200 sin contenido cuando ya están
/// capturadas. Las demás reciben un 405, un 415 o, si el cuerpo no cabe, un 413, y también se
/// capturan, sin el cuerpo o con lo que llegara de él: así se ve por qué falla un webhook. No se
/// captura lo que no llega a ser una petición HTTP, ni lo que envía [`replay`](crate::replay()) con la
/// misma captura, que ya consta ahí.
///
/// Con [`WebhookConfig::forward_to`], lo que se acepta se entrega a ese servidor con el cuerpo y las
/// cabeceras intactos, para que pueda comprobar su firma. Solo cambian `Host`, la ruta, que es siempre
/// la configurada, y lo que es de cada conexión; los parámetros de la URL se conservan y los trailers se
/// descartan. El remitente recibe su respuesta, que queda en la misma captura que la petición. Si no se
/// puede conectar, contesta algo que no es HTTP o dice que lo acepta y se va sin leerlo entero, recibe un
/// 502; si no contesta a tiempo, un 504. El webhook está entonces entero en la captura y se puede
/// repetir. Aquí no se reintenta: eso lo decide el remitente.
///
/// Que el remitente se vaya no cancela la entrega, y la respuesta del destino se captura entera.
///
/// Como en el proxy, un 200 no garantiza que la copia del cuerpo esté entera. De uno comprimido se
/// guarda solo el tamaño, porque no se pueden tapar sus secretos, y si SQLite no da abasto con muchos
/// grandes a la vez se guarda el principio. [`CapturedBody::is_truncated`](crate::CapturedBody::is_truncated)
/// lo indica.
#[derive(Debug)]
pub struct WebhookReceiver {
    local_addrs: Vec<SocketAddr>,
    /// No envía nada: al descartarlo, el bucle de `accept` y las conexiones saben que deben cerrar.
    stop: watch::Sender<()>,
    accept_loop: JoinHandle<()>,
}

impl WebhookReceiver {
    /// Escucha en `127.0.0.1` y en `::1`, y guarda lo que reciba en `captures`, que puede ser el
    /// store del proxy. Si Windows tiene IPv6 desactivado, solo en `127.0.0.1`.
    ///
    /// No se puede pedir otra dirección: no hay autenticación, así que cualquiera de la red podría
    /// llenar la captura. Si el puerto está ocupado, falla con `AddrInUse`, o con
    /// `PermissionDenied` si está reservado o en uso exclusivo, y un mensaje que se puede mostrar al
    /// usuario. Falla con `InvalidInput` si `read_timeout` o `forward_timeout` pasan de 24 horas o si el
    /// destino es el propio receptor.
    ///
    /// Necesita un runtime de Tokio activo.
    pub async fn start(config: WebhookConfig, captures: CaptureStore) -> io::Result<Self> {
        for (name, limit) in [
            ("read_timeout", config.read_timeout),
            ("forward_timeout", config.forward_timeout),
        ] {
            if limit > MAX_TIMEOUT {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} no puede pasar de {MAX_TIMEOUT:?}"),
                ));
            }
        }
        let listeners = listen(config.port)?;
        let local_addrs = listeners
            .iter()
            .map(TcpListener::local_addr)
            .collect::<io::Result<Vec<_>>>()?;
        // Cada webhook se reenviaría a sí mismo hasta ocupar todas las conexiones.
        if let Some(target) = &config.forward_to
            && local_addrs.iter().any(|addr| target.includes(addr))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "el destino de los webhooks no puede ser el propio receptor",
            ));
        }
        let receiving = captures.receiving(&local_addrs);
        let (stop, stopping) = watch::channel(());
        Ok(Self {
            local_addrs,
            stop,
            accept_loop: tokio::spawn(accept_loop(
                listeners, receiving, config, captures, stopping,
            )),
        })
    }

    /// Puerto real en el que escucha.
    pub fn port(&self) -> u16 {
        self.local_addrs.first().map_or(0, SocketAddr::port)
    }

    /// Direcciones reales en las que escucha, todas loopback y con el mismo puerto.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.local_addrs
    }

    /// Deja de aceptar conexiones, cierra las inactivas y libera el puerto antes de volver. Las
    /// peticiones en curso tienen 2 segundos para terminar; después se cortan.
    pub async fn shutdown(self) -> io::Result<()> {
        drop(self.stop);
        self.accept_loop.await.map_err(io::Error::other)
    }
}

/// Escucha en las dos direcciones loopback con el mismo puerto.
fn listen(port: u16) -> io::Result<Vec<TcpListener>> {
    // Hasta que termina `reserve` nadie se puede conectar: si el puerto era de otro programa, no se le
    // ha quitado ninguna conexión.
    let listeners =
        reserve(port).and_then(|sockets| sockets.into_iter().map(start_listening).collect());
    listeners.map_err(|error| match port {
        0 => error,
        _ => explain(port, &error),
    })
}

fn start_listening(socket: Socket) -> io::Result<TcpListener> {
    socket.set_nonblocking(true)?;
    socket.listen(BACKLOG)?;
    TcpListener::from_std(socket.into())
}

/// Se queda con el puerto en las dos direcciones, sin escuchar todavía.
fn reserve(port: u16) -> io::Result<Vec<Socket>> {
    let mut attempts = 1;
    loop {
        match reserve_exactly(port) {
            Err(error) if port == 0 && is_taken(&error) && attempts < FREE_PORT_ATTEMPTS => {
                attempts += 1;
            }
            result => return result,
        }
    }
}

fn reserve_exactly(port: u16) -> io::Result<Vec<Socket>> {
    let v4 = bind((Ipv4Addr::LOCALHOST, port).into(), None)?;
    let port = v4
        .local_addr()?
        .as_socket()
        .map_or(port, |addr| addr.port());
    check_other_programs(port)?;
    let mut sockets = vec![v4];
    match bind((Ipv6Addr::LOCALHOST, port).into(), Some(true)) {
        Ok(v6) => sockets.push(v6),
        Err(error) if lacks_ipv6(&error) => {}
        Err(error) => return Err(error),
    }
    Ok(sockets)
}

/// Pide una dirección sin escuchar en ella. `only_v6` solo tiene sentido en IPv6.
fn bind(addr: SocketAddr, only_v6: Option<bool>) -> io::Result<Socket> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, None)?;
    if let Some(only_v6) = only_v6 {
        socket.set_only_v6(only_v6)?;
    }
    socket.bind(&addr.into())?;
    Ok(socket)
}

/// Falla si otro programa tiene el puerto en todas las direcciones, como hacen muchos servidores de
/// desarrollo. Windows deja escuchar también en una concreta, que tiene prioridad: el receptor se
/// quedaría con las peticiones locales de ese programa sin que nadie se enterara.
///
/// Los sockets de aquí solo piden el puerto para ver si choca. Nunca llegan a escuchar, así que no
/// abren nada a la red. Hace falta probar cada modo: Windows no avisa si son distintos.
fn check_other_programs(port: u16) -> io::Result<()> {
    let v4 = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
    let v6 = SocketAddr::from((Ipv6Addr::UNSPECIFIED, port));
    for (addr, only_v6) in [(v4, None), (v6, Some(true)), (v6, Some(false))] {
        match bind(addr, only_v6) {
            Err(error) if is_taken(&error) => return Err(error),
            // Si falla por otra cosa, como no tener IPv6, tampoco lo usa nadie.
            _ => {}
        }
    }
    Ok(())
}

/// Windows deniega el acceso, en vez de decir que está ocupado, si el otro programa pidió el puerto en
/// exclusiva o si el propio sistema lo tiene reservado, por ejemplo para Hyper-V.
fn is_taken(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
    )
}

fn lacks_ipv6(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::AddrNotAvailable || error.raw_os_error() == Some(NO_IPV6)
}

/// Añade al error lo que el usuario puede hacer. Conserva su tipo.
fn explain(port: u16, error: &io::Error) -> io::Error {
    let problem = match error.kind() {
        io::ErrorKind::AddrInUse => {
            format!("el puerto {port} ya lo usa otro programa: ciérralo o elige otro puerto")
        }
        io::ErrorKind::PermissionDenied => format!(
            "Windows no deja usar el puerto {port}, porque lo tiene reservado o porque otro programa \
             lo usa en exclusiva: elige otro puerto"
        ),
        _ => format!("no se pudo escuchar en el puerto {port}"),
    };
    io::Error::new(error.kind(), format!("{problem} ({error})"))
}

async fn accept_loop(
    listeners: Vec<TcpListener>,
    receiving: Receiving,
    config: WebhookConfig,
    captures: CaptureStore,
    mut stopping: watch::Receiver<()>,
) {
    let slots = Arc::new(Semaphore::new(
        config.max_connections.clamp(1, Semaphore::MAX_PERMITS),
    ));
    // Un permiso por byte. Un cuerpo reúne los suyos en uno solo, que los cuenta con un `u32`.
    let memory = config
        .max_memory
        .min(Semaphore::MAX_PERMITS)
        .min(to_usize(u32::MAX.into()));
    let shared = Arc::new(Shared {
        memory: Arc::new(Semaphore::new(memory)),
        config,
        captures,
        receiver: receiving.receiver.clone(),
        deliveries: Deliveries::default(),
    });
    let mut connections = JoinSet::new();
    let mut next = 0;

    loop {
        select! {
            _ = stopping.changed() => break,
            Some(_) = connections.join_next() => {}
            accepted = accept(&listeners, &mut next, &slots) => match accepted {
                Ok((stream, sender, slot)) => {
                    let (shared, stopping) = (Arc::clone(&shared), stopping.clone());
                    connections.spawn(async move {
                        serve(stream, sender, slot, &shared, stopping).await;
                        // Otro cliente puede usar después la misma dirección.
                        shared.receiver.forget(sender);
                    });
                }
                Err(_) => sleep(ACCEPT_RETRY).await,
            },
        }
    }

    // Antes de dejar el puerto a otro programa: una repetición no debe ir a parar a él.
    drop(receiving);
    drop(listeners);
    let mut pending = JoinSet::new();
    let all_closed = async {
        while connections.join_next().await.is_some() {}
        // Sin conexiones ya no empieza ninguna más. Quedan las de los remitentes que se fueron.
        pending = shared.deliveries.take();
        while pending.join_next().await.is_some() {}
    };
    if timeout(SHUTDOWN_GRACE, all_closed).await.is_err() {
        connections.shutdown().await;
        pending.shutdown().await;
        shared.deliveries.take().shutdown().await;
    }
}

/// Espera primero un hueco, que sirve para cualquiera de las direcciones: con uno para cada una, la
/// que no recibe nada podría quedarse con el último.
///
/// Empieza por la dirección `next` y deja en ella la siguiente a la que atendió: si empezara siempre
/// por la misma, bastaría con que no parara de recibir para que la otra no se atendiera nunca.
///
/// Devuelve también la dirección de quien se conecta.
async fn accept(
    listeners: &[TcpListener],
    next: &mut usize,
    slots: &Arc<Semaphore>,
) -> io::Result<(TcpStream, SocketAddr, OwnedSemaphorePermit)> {
    let slot = Arc::clone(slots)
        .acquire_owned()
        .await
        .map_err(io::Error::other)?;
    let (stream, sender) = poll_fn(|cx| {
        let turns = listeners.iter().enumerate().cycle().skip(*next);
        for (index, listener) in turns.take(listeners.len()) {
            if let Poll::Ready(accepted) = listener.poll_accept(cx) {
                *next = index.saturating_add(1) % listeners.len();
                return Poll::Ready(accepted);
            }
        }
        Poll::Pending
    })
    .await?;
    Ok((stream, sender, slot))
}

async fn serve(
    stream: TcpStream,
    sender: SocketAddr,
    slot: OwnedSemaphorePermit,
    shared: &Shared,
    mut stopping: watch::Receiver<()>,
) {
    // Solo afecta a la latencia: si falla, la conexión sirve igual.
    let _ = stream.set_nodelay(true);
    // Solo falla si el cliente ya se fue.
    let Ok(local_addr) = stream.local_addr() else {
        return;
    };
    let Ok(host) = HeaderValue::from_str(&local_addr.to_string()) else {
        return;
    };
    let connection = Connection {
        host,
        sender,
        shared,
        slot: Arc::new(slot),
        cut: Arc::default(),
    };
    let read_timeout = shared.config.read_timeout;
    let service = service_fn(|request| Box::pin(receive(request, &connection)));
    let mut server = http1_server();
    server
        .timer(TokioTimer::new())
        .header_read_timeout(read_timeout)
        // Hay clientes que cierran su mitad de la conexión tras enviar la petición y esperan la
        // respuesta. Por eso no se nota que uno se ha ido del todo: la entrega sigue hasta el final.
        .half_close(true);
    let stream = WriteTimeout {
        inner: stream,
        limit: read_timeout,
        stalled: None,
    };
    let served = select! {
        served = serve_http1(&server, stream, service, &mut stopping) => served,
        // No basta con que falle el cuerpo: hyper no lo mira mientras el remitente no lee.
        () = connection.cut.notified() => None,
    };
    if let Some((stream, _)) = served {
        close(stream, &mut stopping).await;
    }
}

/// Conexión que falla si el cliente pasa `limit` sin leer nada de lo que se le envía. hyper no lee más
/// peticiones mientras tanto, así que tampoco vencería el plazo de las cabeceras.
#[derive(Debug)]
struct WriteTimeout<I> {
    inner: I,
    limit: Duration,
    /// Está solo mientras hay una escritura parada.
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<I> WriteTimeout<I> {
    /// Pone el plazo en marcha si `written` no ha avanzado y lo quita en cuanto avanza.
    fn watch<T>(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if written.is_ready() {
            self.stalled = None;
            return written;
        }
        let limit = self.limit;
        self.stalled
            .get_or_insert_with(|| Box::pin(sleep(limit)))
            .as_mut()
            .poll(cx)
            .map(|()| Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for WriteTimeout<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for WriteTimeout<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.watch(cx, written)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let flushed = Pin::new(&mut self.inner).poll_flush(cx);
        self.watch(cx, flushed)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let closed = Pin::new(&mut self.inner).poll_shutdown(cx);
        self.watch(cx, closed)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.watch(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

/// Lo que comparten todas las conexiones.
#[derive(Debug)]
struct Shared {
    config: WebhookConfig,
    captures: CaptureStore,
    /// El que las atiende, tal como consta en `captures`.
    receiver: Receiver,
    deliveries: Deliveries,
    /// Lo que queda de [`WebhookConfig::max_memory`].
    memory: Arc<Semaphore>,
}

/// Lo que necesitan las peticiones de una conexión.
#[derive(Debug)]
struct Connection<'a> {
    /// Dirección en la que se recibe, y no el `Host` que lleva cada petición, que elige quien la envía:
    /// una repetición va a donde diga la captura.
    host: HeaderValue,
    /// Desde dónde llega.
    sender: SocketAddr,
    shared: &'a Shared,
    /// Queda libre cuando acaban la conexión y su última entrega.
    slot: Arc<OwnedSemaphorePermit>,
    /// Avisa de que la respuesta en curso no va a terminar.
    cut: Arc<Notify>,
}

/// Cuerpo de una respuesta, propia o del destino.
type Reply = Either<Tap, Relay>;

/// Captura una petición y la responde, con lo que conteste el destino si lo hay.
async fn receive(
    request: Request<Incoming>,
    connection: &Connection<'_>,
) -> Result<Response<Reply>, Infallible> {
    let shared = connection.shared;
    let config = &shared.config;
    // Se mira con la petición aquí, y no al aceptar la conexión: se anuncia después de conectar y antes
    // de enviarla.
    let link = shared.receiver.link(connection.sender);
    let is_replay = link.as_ref().is_some_and(|link| link.is_replay());
    let exchange = shared
        .captures
        .begin_webhook(&request, &connection.host, is_replay);
    let (parts, body) = request.into_parts();
    let format = webhook_format(&parts);
    // La captura ya tiene las cabeceras originales, que son también las que recibe el destino.
    let mut headers = parts.headers.clone();
    if let Ok(format) = &format {
        // Quien tapa los secretos leería la original a su manera, y podría ver otro formato en lo que
        // dicen los parámetros.
        headers.insert(CONTENT_TYPE, format.clone());
    }
    let body = Tap::new(
        Either::Left(body),
        Side::Request,
        BodyFormat::of(&headers),
        Arc::clone(&exchange),
    );
    // Al volver ya se ha soltado el cuerpo: está en la captura antes de entregarlo y de responder.
    let received = match format {
        Ok(_) => {
            let memory = config.forward_to.is_some().then_some(&shared.memory);
            let body = read(body, config.max_body_size, memory);
            timeout(config.read_timeout, body)
                .await
                .unwrap_or(Err(Rejection::TooSlow(config.read_timeout)))
        }
        Err(rejection) => {
            drop(body);
            Err(rejection)
        }
    };

    let is_head = parts.method == Method::HEAD;
    let rejection = match (received, &config.forward_to) {
        (Ok(_), None) => None,
        (Ok(body), Some(target)) => {
            let webhook = Webhook {
                parts,
                body,
                exchange: Arc::clone(&exchange),
            };
            let answer = deliver(
                &shared.deliveries,
                target.clone(),
                webhook,
                config.forward_timeout,
                Arc::clone(&connection.slot),
                Arc::clone(&connection.cut),
            );
            match answer.await {
                Ok((response, format)) => {
                    if let Some(link) = link {
                        link.answer(format);
                    }
                    return Ok(response.map(Either::Right));
                }
                Err(undelivered) => Some(Rejection::Undelivered(undelivered)),
            }
        }
        (Err(rejection), _) => Some(rejection),
    };

    let mut response = Response::new(Bytes::new());
    if let Some(rejection) = rejection {
        let (status, message) = rejection.describe(config.max_body_size);
        if rejection.is_failure() {
            exchange.finish(Err(message.clone()));
        }
        *response.status_mut() = status;
        let headers = response.headers_mut();
        if !matches!(rejection, Rejection::Undelivered(_)) {
            // Puede quedar cuerpo sin leer, y detrás no se encontraría la siguiente petición.
            headers.insert(CONNECTION, HeaderValue::from_static("close"));
        }
        if status == StatusCode::METHOD_NOT_ALLOWED {
            headers.insert(ALLOW, HeaderValue::from_static("POST"));
        }
        // La respuesta a un HEAD no lleva cuerpo.
        if !is_head {
            headers.insert(
                CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            *response.body_mut() = format!("{message}\n").into();
        }
    }
    let format = BodyFormat::of(response.headers());
    exchange.respond(response.status(), response.headers(), format);
    let (parts, body) = response.into_parts();
    let body = Tap::new(
        Either::Right(Chunks(body)),
        Side::Response,
        format,
        exchange,
    );
    Ok(Response::from_parts(parts, Either::Left(body)))
}

/// Por qué no se acepta una petición, o por qué no se pudo entregar.
#[derive(Debug)]
enum Rejection {
    Method,
    ContentType,
    TooLarge,
    /// No queda memoria para su cuerpo hasta que se entreguen otros.
    Full,
    TooSlow(Duration),
    /// La conexión se cortó o el cuerpo no es HTTP válido. Contiene el motivo.
    Broken(String),
    Undelivered(Undelivered),
}

impl Rejection {
    /// Si algo falló a medias. En los demás casos, el rechazo es una respuesta como otra cualquiera.
    fn is_failure(&self) -> bool {
        matches!(
            self,
            Self::TooSlow(_) | Self::Broken(_) | Self::Undelivered(_)
        )
    }

    fn describe(&self, max_body_size: u64) -> (StatusCode, String) {
        match self {
            Self::Method => (
                StatusCode::METHOD_NOT_ALLOWED,
                "Portcraft solo recibe webhooks con POST".to_owned(),
            ),
            Self::ContentType => (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Portcraft solo recibe webhooks con un Content-Type JSON o \
                 application/x-www-form-urlencoded"
                    .to_owned(),
            ),
            Self::TooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("El cuerpo del webhook pasa del límite de {max_body_size} bytes"),
            ),
            Self::Full => (
                StatusCode::SERVICE_UNAVAILABLE,
                "Portcraft tiene demasiados webhooks sin entregar: vuelve a enviarlo más tarde"
                    .to_owned(),
            ),
            Self::TooSlow(limit) => (
                StatusCode::REQUEST_TIMEOUT,
                format!("El cuerpo del webhook no llegó entero en {limit:?}"),
            ),
            Self::Broken(reason) => (
                StatusCode::BAD_REQUEST,
                format!("No se pudo leer el cuerpo del webhook: {reason}"),
            ),
            Self::Undelivered(Undelivered { status, reason }) => (
                *status,
                format!("Portcraft no pudo entregar el webhook: {reason}"),
            ),
        }
    }
}

/// Comprueba que la petición es un webhook y devuelve el `Content-Type` de su cuerpo, sin parámetros.
///
/// Es más estricto que la captura, que ante la duda tapa de más. Todos los tipos JSON se devuelven
/// igual: se tapan igual.
fn webhook_format(request: &request::Parts) -> Result<HeaderValue, Rejection> {
    if request.method != Method::POST {
        return Err(Rejection::Method);
    }
    let mut values = request.headers.get_all(CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return Err(Rejection::ContentType);
    };
    let (main, sub) = media_type(value.as_bytes()).ok_or(Rejection::ContentType)?;
    match (main.as_slice(), sub.as_slice()) {
        (b"application", b"x-www-form-urlencoded") => Ok(HeaderValue::from_static(
            "application/x-www-form-urlencoded",
        )),
        (b"application" | b"text", b"json") => Ok(HeaderValue::from_static("application/json")),
        (_, sub) if sub.len() > b"+json".len() && sub.ends_with(b"+json") => {
            Ok(HeaderValue::from_static("application/json"))
        }
        _ => Err(Rejection::ContentType),
    }
}

/// Tipo y subtipo de un `Content-Type`, en minúsculas. `None` si no es válido entero, con sus
/// parámetros (RFC 9110 §8.3.1): puede llevar una lista de tipos, y cada programa haría caso a uno.
fn media_type(value: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    let (main, rest) = token(value.trim_ascii())?;
    let (sub, mut rest) = token(rest.strip_prefix(b"/")?)?;
    loop {
        rest = rest.trim_ascii_start();
        if rest.is_empty() {
            return Some((main.to_ascii_lowercase(), sub.to_ascii_lowercase()));
        }
        rest = rest.strip_prefix(b";")?.trim_ascii_start();
        // Se admite un `;` sin nada detrás.
        if rest.is_empty() || rest.starts_with(b";") {
            continue;
        }
        let (_, value) = token(rest)?;
        let value = value.strip_prefix(b"=")?;
        rest = match value.strip_prefix(b"\"") {
            Some(quoted) => after_quotes(quoted)?,
            None => token(value)?.1,
        };
    }
}

/// Separa el nombre o valor sin comillas con el que empieza `text` (RFC 9110 §5.6.2).
fn token(text: &[u8]) -> Option<(&[u8], &[u8])> {
    let is_token = |byte: &u8| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(byte);
    let end = text.iter().position(|byte| !is_token(byte));
    let (token, rest) = text.split_at_checked(end.unwrap_or(text.len()))?;
    (!token.is_empty()).then_some((token, rest))
}

/// Lo que sigue a las comillas que cierran. `None` si faltan.
fn after_quotes(mut text: &[u8]) -> Option<&[u8]> {
    loop {
        text = match text {
            [b'"', rest @ ..] => return Some(rest),
            [b'\\', _, rest @ ..] | [_, rest @ ..] => rest,
            [] => return None,
        };
    }
}

/// Cuerpo entero de un webhook que se va a entregar.
#[derive(Debug, Default)]
struct Held {
    bytes: Bytes,
    /// Lo que ocupa. Falta si está vacío.
    room: Option<OwnedSemaphorePermit>,
}

/// Lee el cuerpo entero, que se captura al pasar. Solo lo devuelve si hay `memory`, de donde sale lo que
/// ocupa mientras espera a entregarse.
///
/// Entregarlo según llega ahorraría esa memoria, pero el destino recibiría a medias lo que luego se rechace
/// y, con el destino caído, la captura no tendría nada que repetir.
async fn read(
    mut body: Tap,
    max_size: u64,
    memory: Option<&Arc<Semaphore>>,
) -> Result<Held, Rejection> {
    // Es lo que dice `Content-Length`, o cero.
    if body.size_hint().lower() > max_size {
        return Err(Rejection::TooLarge);
    }
    let mut room = max_size;
    let mut whole = Vec::new();
    let mut held: Option<OwnedSemaphorePermit> = None;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| Rejection::Broken(error_chain(&*error)))?;
        // Si no son datos, son los trailers.
        let Ok(data) = frame.into_data() else {
            continue;
        };
        room = room
            .checked_sub(data.len() as u64)
            .ok_or(Rejection::TooLarge)?;
        if let Some(memory) = memory {
            let size = u32::try_from(data.len()).map_err(|_| Rejection::Full)?;
            let more = Arc::clone(memory)
                .try_acquire_many_owned(size)
                .map_err(|_| Rejection::Full)?;
            match &mut held {
                Some(held) => held.merge(more),
                None => held = Some(more),
            }
            whole.extend_from_slice(&data);
        }
    }
    Ok(Held {
        bytes: whole.into(),
        room: held,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Si se escuchara antes de saber si el puerto es de otro programa, las conexiones que llegaran
    /// entretanto se perderían en vez de llegarle.
    #[tokio::test]
    async fn a_reserved_port_does_not_take_connections() {
        let sockets = reserve(0).unwrap();
        for socket in &sockets {
            let addr = socket.local_addr().unwrap().as_socket().unwrap();
            let connected = std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200));
            assert!(connected.is_err(), "{addr}");
        }
        let port = sockets[0].local_addr().unwrap().as_socket().unwrap().port();
        drop(sockets);
        for listener in listen(port).unwrap() {
            let addr = listener.local_addr().unwrap();
            std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
        }
    }

    #[test]
    fn content_types() {
        let is_webhook = |request: request::Builder| {
            webhook_format(&request.body(()).unwrap().into_parts().0).is_ok()
        };
        for (expected, values) in [
            (
                true,
                &[
                    "application/json",
                    "APPLICATION/Json ; Charset=\"utf-8\"",
                    "application/json;",
                    "application/json;; charset=utf-8 ;",
                    "text/json",
                    "application/vnd.github.v3+json",
                    "application/x-www-form-urlencoded; charset=UTF-8",
                    r#"application/json; note="a, text/plain; \" b""#,
                ][..],
            ),
            (
                false,
                &[
                    "",
                    "json",
                    "/json",
                    "application/",
                    "application/notjson",
                    "application/+json",
                    "application/json+xml",
                    "application/x-www-form-urlencoded2",
                    "text/x-www-form-urlencoded",
                    "text/plain",
                    r#"text/plain; note="a, application/json, b""#,
                    r#"text/plain; note="application/json"#,
                    "application/json, text/plain",
                    "application/json, application/json",
                    "application/json charset=utf-8",
                    "application/json; charset",
                    "application/json; charset=",
                    "application/json; charset = utf-8",
                    r#"application/json; note="a"#,
                    r#"application/json; note="a\""#,
                    r#"application/json; note="a"b"#,
                    "application /json",
                ][..],
            ),
        ] {
            for value in values {
                let request = Request::post("/").header(CONTENT_TYPE, *value);
                let twice = Request::post("/")
                    .header(CONTENT_TYPE, *value)
                    .header(CONTENT_TYPE, *value);
                assert_eq!(is_webhook(request), expected, "{value}");
                assert!(!is_webhook(twice), "{value} dos veces");
            }
        }
        assert!(!is_webhook(Request::post("/")));
    }

    #[test]
    fn a_reserved_port_is_explained() {
        let denied = io::Error::from(io::ErrorKind::PermissionDenied);
        assert!(is_taken(&denied));
        let error = explain(8080, &denied);
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        let message = error.to_string();
        assert!(message.contains("8080") && message.contains("elige otro puerto"));
    }

    #[test]
    fn only_a_missing_ipv6_is_tolerated() {
        assert!(lacks_ipv6(&io::Error::from_raw_os_error(NO_IPV6)));
        assert!(lacks_ipv6(&io::ErrorKind::AddrNotAvailable.into()));
        assert!(!lacks_ipv6(&io::ErrorKind::AddrInUse.into()));
        assert!(!lacks_ipv6(&io::ErrorKind::PermissionDenied.into()));
    }
}
