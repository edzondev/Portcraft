//! Receptor local de webhooks: los captura como el proxy y responde 200, sin reenviarlos.

use std::{
    convert::Infallible,
    future::poll_fn,
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    task::Poll,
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
use socket2::{Domain, Socket, Type};
use tokio::{
    net::{TcpListener, TcpStream},
    select,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

use crate::{
    ACCEPT_RETRY, SHUTDOWN_GRACE,
    capture::{CaptureStore, Scheme, Side, Tap, is_json_or_form},
    close, error_chain,
    forward::ResponseBody,
    replay::Chunks,
    serve_http1,
};

/// Puertos que se prueban si se pide uno libre: el que elige Windows para `127.0.0.1` puede estar
/// ocupado en `::1`.
const FREE_PORT_ATTEMPTS: u32 = 10;
/// `WSAEAFNOSUPPORT`: Windows tiene IPv6 desactivado.
const NO_IPV6: i32 = 10047;

/// Puerto y límites del receptor de webhooks.
#[derive(Clone, Debug)]
pub struct WebhookConfig {
    /// Puerto en `127.0.0.1` y en `::1`. Con 0 elige uno libre.
    pub port: u16,
    /// Bytes que puede ocupar un cuerpo, este tamaño incluido. Uno mayor recibe un 413.
    ///
    /// Si es mayor que [`CaptureConfig::max_body_size`](crate::CaptureConfig::max_body_size), lo que
    /// pase de ahí se acepta sin guardarse.
    pub max_body_size: u64,
    /// Conexiones atendidas a la vez (al menos una). Las demás esperan su turno.
    pub max_connections: usize,
    /// Plazo para recibir las cabeceras de una petición y otro igual para su cuerpo. Una conexión sin
    /// peticiones se cierra también al agotarse.
    pub read_timeout: Duration,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            // El siguiente al del proxy en la aplicación.
            port: 9091,
            max_body_size: 10 * 1024 * 1024,
            max_connections: 512,
            read_timeout: Duration::from_secs(30),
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
/// captura lo que no llega a ser una petición HTTP.
///
/// Como en el proxy, un 200 no garantiza que la copia del cuerpo esté entera. De uno comprimido se
/// guarda solo el tamaño, porque no se pueden tapar sus secretos, y si SQLite no da abasto con muchos
/// grandes a la vez se guarda el principio. [`CapturedBody::is_truncated`](crate::CapturedBody::is_truncated)
/// lo indica.
#[derive(Debug)]
pub struct WebhookReceiver {
    port: u16,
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
    /// usuario. Necesita un runtime de Tokio activo.
    pub async fn start(config: WebhookConfig, captures: CaptureStore) -> io::Result<Self> {
        let (port, listeners) = listen(config.port).await?;
        let local_addrs = listeners
            .iter()
            .map(TcpListener::local_addr)
            .collect::<io::Result<_>>()?;
        let (stop, stopping) = watch::channel(());
        Ok(Self {
            port,
            local_addrs,
            stop,
            accept_loop: tokio::spawn(accept_loop(listeners, config, captures, stopping)),
        })
    }

    /// Puerto real en el que escucha.
    pub fn port(&self) -> u16 {
        self.port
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
async fn listen(port: u16) -> io::Result<(u16, Vec<TcpListener>)> {
    if port != 0 {
        return listen_on(port).await.map_err(|error| explain(port, &error));
    }
    let mut attempts = 1;
    loop {
        match listen_on(0).await {
            Err(error) if is_taken(&error) && attempts < FREE_PORT_ATTEMPTS => attempts += 1,
            result => return result,
        }
    }
}

async fn listen_on(port: u16) -> io::Result<(u16, Vec<TcpListener>)> {
    let v4 = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let port = v4.local_addr()?.port();
    check_other_programs(port)?;
    let mut listeners = vec![v4];
    match TcpListener::bind((Ipv6Addr::LOCALHOST, port)).await {
        Ok(v6) => listeners.push(v6),
        Err(error) if lacks_ipv6(&error) => {}
        Err(error) => return Err(error),
    }
    Ok((port, listeners))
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
        let claim = || {
            let socket = Socket::new(Domain::for_address(addr), Type::STREAM, None)?;
            if let Some(only_v6) = only_v6 {
                socket.set_only_v6(only_v6)?;
            }
            socket.bind(&addr.into())
        };
        match claim() {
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
    config: WebhookConfig,
    captures: CaptureStore,
    mut stopping: watch::Receiver<()>,
) {
    let slots = Arc::new(Semaphore::new(
        config.max_connections.clamp(1, Semaphore::MAX_PERMITS),
    ));
    let config = Arc::new(config);
    let mut connections = JoinSet::new();

    loop {
        select! {
            _ = stopping.changed() => break,
            Some(_) = connections.join_next() => {}
            accepted = accept(&listeners, &slots) => match accepted {
                Ok((stream, slot)) => {
                    connections.spawn(serve(
                        stream,
                        slot,
                        Arc::clone(&config),
                        captures.clone(),
                        stopping.clone(),
                    ));
                }
                Err(_) => sleep(ACCEPT_RETRY).await,
            },
        }
    }

    drop(listeners);
    let all_closed = async { while connections.join_next().await.is_some() {} };
    if timeout(SHUTDOWN_GRACE, all_closed).await.is_err() {
        connections.shutdown().await;
    }
}

/// Espera primero un hueco, que sirve para cualquiera de las direcciones: con uno para cada una, la
/// que no recibe nada podría quedarse con el último.
async fn accept(
    listeners: &[TcpListener],
    slots: &Arc<Semaphore>,
) -> io::Result<(TcpStream, OwnedSemaphorePermit)> {
    let slot = Arc::clone(slots)
        .acquire_owned()
        .await
        .map_err(io::Error::other)?;
    let (stream, _) = poll_fn(|cx| {
        for listener in listeners {
            if let Poll::Ready(accepted) = listener.poll_accept(cx) {
                return Poll::Ready(accepted);
            }
        }
        Poll::Pending
    })
    .await?;
    Ok((stream, slot))
}

async fn serve(
    stream: TcpStream,
    _slot: OwnedSemaphorePermit,
    config: Arc<WebhookConfig>,
    captures: CaptureStore,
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
    let service = service_fn(|request| Box::pin(receive(request, &host, &config, &captures)));
    let served = serve_http1(stream, service, Some(config.read_timeout), &mut stopping).await;
    if let Some((stream, _)) = served {
        close(stream, &mut stopping).await;
    }
}

/// Captura una petición y la responde. `host` es la dirección en la que se recibió y no el `Host` que
/// lleva, que elige quien la envía: una repetición va a donde diga la captura.
async fn receive(
    request: Request<Incoming>,
    host: &HeaderValue,
    config: &WebhookConfig,
    captures: &CaptureStore,
) -> Result<Response<ResponseBody>, Infallible> {
    let exchange = captures.begin(&request, Scheme::Http, host, None);
    let (parts, body) = request.into_parts();
    let body = Tap::new(
        Either::Left(body),
        Side::Request,
        &parts.headers,
        Arc::clone(&exchange),
    );
    // Al volver ya se ha soltado el cuerpo: está en la captura antes de responder.
    let received = accept_body(&parts, body, config).await;

    let mut response = Response::new(Bytes::new());
    if let Err(rejection) = received {
        let (status, message) = rejection.describe(config.max_body_size);
        if matches!(rejection, Rejection::TooSlow(_) | Rejection::Broken(_)) {
            exchange.finish(Err(message.clone()));
        }
        *response.status_mut() = status;
        let headers = response.headers_mut();
        // Puede quedar cuerpo sin leer, y detrás no se encontraría la siguiente petición.
        headers.insert(CONNECTION, HeaderValue::from_static("close"));
        if status == StatusCode::METHOD_NOT_ALLOWED {
            headers.insert(ALLOW, HeaderValue::from_static("POST"));
        }
        // La respuesta a un HEAD no lleva cuerpo.
        if parts.method != Method::HEAD {
            headers.insert(
                CONTENT_TYPE,
                HeaderValue::from_static("text/plain; charset=utf-8"),
            );
            *response.body_mut() = format!("{message}\n").into();
        }
    }
    exchange.respond(response.status(), response.headers());
    let (parts, body) = response.into_parts();
    let body = Tap::new(
        Either::Right(Chunks(body)),
        Side::Response,
        &parts.headers,
        exchange,
    );
    Ok(Response::from_parts(parts, Either::Left(body)))
}

/// Por qué no se acepta una petición.
#[derive(Debug)]
enum Rejection {
    Method,
    ContentType,
    TooLarge,
    TooSlow(Duration),
    /// La conexión se cortó o el cuerpo no es HTTP válido. Contiene el motivo.
    Broken(String),
}

impl Rejection {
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
            Self::TooSlow(limit) => (
                StatusCode::REQUEST_TIMEOUT,
                format!("El cuerpo del webhook no llegó entero en {limit:?}"),
            ),
            Self::Broken(reason) => (
                StatusCode::BAD_REQUEST,
                format!("No se pudo leer el cuerpo del webhook: {reason}"),
            ),
        }
    }
}

/// Lee el cuerpo si la petición es un webhook.
async fn accept_body(
    request: &request::Parts,
    body: Tap,
    config: &WebhookConfig,
) -> Result<(), Rejection> {
    if request.method != Method::POST {
        return Err(Rejection::Method);
    }
    if !is_json_or_form(&request.headers) {
        return Err(Rejection::ContentType);
    }
    timeout(config.read_timeout, read(body, config.max_body_size))
        .await
        .unwrap_or(Err(Rejection::TooSlow(config.read_timeout)))
}

/// Lee el cuerpo entero, que se captura al pasar, sin acumularlo aquí.
async fn read(mut body: Tap, max_size: u64) -> Result<(), Rejection> {
    // Es lo que dice `Content-Length`, o cero.
    if body.size_hint().lower() > max_size {
        return Err(Rejection::TooLarge);
    }
    let mut room = max_size;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| Rejection::Broken(error_chain(&*error)))?;
        // Si no son datos, son los trailers.
        let size = frame.data_ref().map_or(0, Bytes::len) as u64;
        room = room.checked_sub(size).ok_or(Rejection::TooLarge)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
