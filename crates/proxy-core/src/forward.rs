//! Reenvío de una petición a su servidor de origen y apertura de túneles `CONNECT`.

use std::{
    convert::Infallible,
    error::Error,
    future::poll_fn,
    io, iter,
    pin::{Pin, pin},
    sync::{Arc, Mutex, OnceLock, PoisonError},
    task::{Context, Poll},
    time::Duration,
};

use base64::prelude::{BASE64_STANDARD, Engine};
use http_body_util::{Either, Full};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Version,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
    header::{
        CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HOST, HeaderName, HeaderValue,
        PROXY_AUTHENTICATE, PROXY_AUTHORIZATION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_EXTENSIONS,
        SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_PROTOCOL, TE, TRANSFER_ENCODING, UPGRADE,
    },
    http::{
        Extensions,
        uri::{self, Authority, PathAndQuery, Uri},
    },
    upgrade,
};
use hyper_util::{
    client::legacy::{Client, connect::capture_connection},
    rt::{TokioExecutor, TokioTimer},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use rustls::{ClientConfig, ServerConfig};
use tokio::{
    select,
    time::{Instant, sleep},
};

use crate::{
    ProxyConfig,
    capture::{BodyFormat, CaptureStore, Exchange, Link, Scheme, Side, Source, Tap},
    error_chain,
    origin::{Dialed, OriginConnector, Purpose, ToReceiver},
    tls::{Interceptor, normalize_host},
    websocket::WebSocket,
};

pub(crate) type ResponseBody = Either<Tap, Full<Bytes>>;

/// Lo que hay que hacer con la conexión cuando deja de hablar HTTP: después de responder 200 a un
/// `CONNECT` o 101 al handshake de un WebSocket.
#[derive(Debug)]
pub(crate) enum Tunnel {
    /// Leer lo que vaya por el túnel. Si es TLS, el cliente confía en este certificado.
    Intercept(Authority, Arc<ServerConfig>),
    /// Igual que `Bypass`, salvo que el cliente abra un WebSocket sin cifrar: un navegador usa un
    /// túnel también para `ws://`.
    Detect(Authority, Dialed),
    /// Copiar los bytes hacia este origen y desde él.
    Bypass(Dialed),
    WebSocket(WebSocket),
}

/// Destino de un túnel cuyas peticiones se pueden leer, o de una repetición.
#[derive(Debug)]
pub(crate) struct Target {
    pub(crate) scheme: Scheme,
    pub(crate) authority: Authority,
}

impl Target {
    /// Puerto que no hace falta poner en la URL.
    pub(crate) fn usual_port(&self) -> u16 {
        match self.scheme {
            Scheme::Http => 80,
            Scheme::Https => 443,
        }
    }

    /// Como aparece en una URL: sin el puerto si es el habitual del esquema.
    fn host(&self) -> Option<HeaderValue> {
        let host = if self.authority.port_u16() == Some(self.usual_port()) {
            self.authority.host()
        } else {
            self.authority.as_str()
        };
        HeaderValue::from_str(host).ok()
    }

    pub(crate) fn uri(&self, path: Option<PathAndQuery>) -> Result<Uri, uri::InvalidUriParts> {
        let mut parts = uri::Parts::default();
        parts.scheme = Some(match self.scheme {
            Scheme::Http => uri::Scheme::HTTP,
            Scheme::Https => uri::Scheme::HTTPS,
        });
        parts.authority = Some(self.authority.clone());
        parts.path_and_query = Some(path.unwrap_or_else(|| PathAndQuery::from_static("/")));
        Uri::from_parts(parts)
    }
}

/// Cabeceras que solo valen para la conexión entre el cliente y el proxy (RFC 9110 §7.6.1).
/// Falta `Transfer-Encoding` a propósito: hyper la necesita para volver a codificar el cuerpo.
const HOP_BY_HOP: [HeaderName; 7] = [
    CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    PROXY_AUTHENTICATE,
    PROXY_AUTHORIZATION,
    TE,
    UPGRADE,
];

/// Lo que comparten todas las conexiones. Clonarlo reutiliza las conexiones con los orígenes.
#[derive(Clone)]
pub(crate) struct Forwarder {
    client: Client<OriginConnector, Upload>,
    connector: OriginConnector,
    /// Falta si no se intercepta HTTPS.
    interceptor: Option<Arc<Interceptor>>,
    captures: CaptureStore,
    response_timeout: Duration,
}

impl Forwarder {
    /// `origin_tls` verifica a los orígenes y solo hace falta si hay peticiones a `https://`.
    pub(crate) fn new(
        config: &ProxyConfig,
        origin_tls: Option<Arc<ClientConfig>>,
        captures: CaptureStore,
        purpose: Purpose,
    ) -> Self {
        let connector = OriginConnector::new(
            config.connect_timeout,
            config.response_timeout,
            origin_tls,
            captures.clone(),
            purpose,
        );
        Self {
            client: client(connector.clone()),
            connector,
            interceptor: config
                .https
                .as_ref()
                .map(|https| Arc::new(Interceptor::new(https))),
            captures,
            response_timeout: config.response_timeout,
        }
    }

    /// Un reenviador para las peticiones de un solo túnel, que aprovecha la conexión que ya tiene
    /// con su origen.
    pub(crate) fn starting_with(&self, origin: Dialed) -> Self {
        let connector = self.connector.starting_with(origin);
        Self {
            client: client(connector.clone()),
            connector,
            ..self.clone()
        }
    }

    /// Atiende una petición dirigida al proxy. Si la conexión deja de hablar HTTP, deja en `tunnel`
    /// lo que hay que hacer con ella.
    ///
    /// Los fallos se devuelven al cliente como respuesta: su conexión sigue siendo válida.
    pub(crate) async fn forward(
        &self,
        mut request: Request<Incoming>,
        tunnel: &OnceLock<Tunnel>,
    ) -> Result<Response<ResponseBody>, Infallible> {
        if request.method() == Method::CONNECT {
            return Ok(match self.open_tunnel(request.uri()).await {
                Ok(opened) => {
                    // hyper no lee más peticiones después de un `CONNECT` aceptado: no hay otro.
                    let _ = tunnel.set(opened);
                    Response::new(Either::Right(Full::default()))
                }
                Err((status, reason)) => error_response(status, &reason),
            });
        }
        let host = (request.uri().scheme() == Some(&uri::Scheme::HTTP))
            .then(|| request.uri().authority().and_then(host_header))
            .flatten();
        let Some(host) = host else {
            return Ok(error_response(
                StatusCode::BAD_REQUEST,
                "Portcraft es un proxy: la petición debe llevar una URL http:// completa",
            ));
        };

        // La URL manda sobre el `Host` que envíe el cliente (RFC 9112 §3.2.2). Se cambia antes de
        // capturarlo para que se vea el que recibe el origen.
        request.headers_mut().insert(HOST, host.clone());
        let exchange = self.captures.begin(&request, Scheme::Http, &host, None);
        let format = BodyFormat::of(request.headers());
        let mut request = tap(request.map(Either::Left), format, &exchange);
        prepare(&mut request);
        // Un `Connection: host` lo habría quitado.
        request.headers_mut().entry(HOST).or_insert(host);
        let (response, websocket) = self.answer(request, exchange).await;
        if let Some(websocket) = websocket {
            // Igual que con `CONNECT`: hyper no atiende otra petición después de un 101.
            let _ = tunnel.set(Tunnel::WebSocket(websocket));
        }
        Ok(response)
    }

    async fn open_tunnel(&self, uri: &Uri) -> Result<Tunnel, (StatusCode, String)> {
        let authority = uri
            .authority()
            .filter(|authority| authority.port_u16().is_some())
            .filter(|authority| !authority.as_str().contains('@'))
            .ok_or_else(|| {
                (
                    StatusCode::BAD_REQUEST,
                    "CONNECT debe indicar el destino como host:puerto".to_owned(),
                )
            })?;
        // `example.com.` es el mismo host, pero un certificado no puede llevar el punto final.
        let host = normalize_host(authority.host());
        if let Some(interceptor) = &self.interceptor
            && interceptor.intercepts(&host)
        {
            let config = interceptor.server_config(&host).map_err(|error| {
                (
                    StatusCode::BAD_REQUEST,
                    format!(
                        "Portcraft no pudo crear un certificado para {host}: {}",
                        error_chain(&error)
                    ),
                )
            })?;
            return Ok(Tunnel::Intercept(authority.clone(), config));
        }

        let target = Target {
            scheme: Scheme::Http,
            authority: authority.clone(),
        };
        let uri = target
            .uri(None)
            .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
        // Se conecta antes de responder para poder decirle al cliente si falla.
        let origin = self.connector.dial(uri).await.map_err(|error| {
            let (status, reason) = failure(&*error);
            (status, unreachable(&reason))
        })?;
        Ok(if self.interceptor.is_some() {
            // Es un host que se pidió no interceptar.
            Tunnel::Bypass(origin)
        } else {
            Tunnel::Detect(target.authority, origin)
        })
    }

    /// Reenvía una petición que llegó dentro de un túnel. Si abre un WebSocket, lo deja en
    /// `websocket`.
    pub(crate) async fn forward_tunneled(
        &self,
        mut request: Request<Incoming>,
        target: &Target,
        websocket: &OnceLock<WebSocket>,
    ) -> Result<Response<ResponseBody>, Infallible> {
        if request.method() == Method::CONNECT {
            return Ok(error_response(
                StatusCode::NOT_IMPLEMENTED,
                "Portcraft no admite un túnel CONNECT dentro de otro",
            ));
        }
        let path = request.uri().path_and_query().cloned();
        let (Ok(uri), Some(host)) = (target.uri(path), target.host()) else {
            return Ok(error_response(
                StatusCode::BAD_REQUEST,
                "La petición no forma una URL válida con el destino del túnel",
            ));
        };

        // La conexión va siempre al destino del túnel, pero el `Host` es el que pida el cliente: así
        // se prueba un host virtual con `curl -H "Host: …" https://127.0.0.1/`. HTTP/2 no lleva esa
        // cabecera, sino un `:authority` que también tiene que verse en la captura.
        if let Some(requested) = request.uri().authority().and_then(host_header) {
            request.headers_mut().insert(HOST, requested);
        }
        let exchange = self.captures.begin(&request, target.scheme, &host, None);
        let format = BodyFormat::of(request.headers());
        let mut request = tap(request.map(Either::Left), format, &exchange);
        prepare(&mut request);
        if request.version() == Version::HTTP_2 {
            adapt_to_http1(&mut request);
        }
        request.headers_mut().entry(HOST).or_insert(host);
        *request.uri_mut() = uri;
        let (response, opened) = self.answer(request, exchange).await;
        if let Some(opened) = opened {
            // hyper no atiende otra petición después de un 101: no hay otro.
            let _ = websocket.set(opened);
        }
        Ok(response)
    }

    /// Obtiene la respuesta para un cliente. Devuelve además el WebSocket si la petición lo pedía y el
    /// origen lo aceptó.
    async fn answer(
        &self,
        request: Request<Tap>,
        exchange: Arc<Exchange>,
    ) -> (Response<ResponseBody>, Option<WebSocket>) {
        match self.send(request, &exchange).await {
            Ok((mut response, websocket)) => {
                if websocket.is_some() {
                    keep_upgrade(response.headers_mut());
                }
                (response, websocket)
            }
            Err((status, reason)) => {
                let response = error_response(status, &unreachable(&reason));
                let headers = response.headers();
                exchange.respond(status, headers, BodyFormat::of(headers));
                exchange.finish(Err(reason));
                (response, None)
            }
        }
    }

    /// Envía una petición a su origen. Si no hay respuesta, devuelve el status que debe ver un cliente
    /// y el motivo, y no anota el fallo en `exchange`. Sí anota si la conexión es con un receptor de
    /// webhooks, conteste o no.
    ///
    /// Con un WebSocket, las cabeceras de la respuesta son las que envió el origen, sin comprobar.
    pub(crate) async fn send(
        &self,
        mut request: Request<Tap>,
        exchange: &Arc<Exchange>,
    ) -> Result<(Response<ResponseBody>, Option<WebSocket>), (StatusCode, String)> {
        *request.version_mut() = Version::HTTP_11;
        // Solo la conserva el handshake de un WebSocket: ver `prepare`.
        let upgradable = request.headers().contains_key(UPGRADE);
        let wait = OriginWait::default();
        let mut request = request.map(|inner| Upload {
            inner,
            wait: wait.clone(),
        });
        let connection = capture_connection(&mut request);
        let mut sending = pin!(self.client.request(request));
        // La conexión se conoce antes de enviar nada por ella, y la respuesta puede no llegar.
        let sent = poll_fn(|cx| {
            let sent = sending.as_mut().poll(cx);
            let mut extras = Extensions::new();
            if let Some(connected) = connection.connection_metadata().as_ref() {
                connected.get_extras(&mut extras);
            }
            if extras.get::<ToReceiver>().is_some() {
                exchange.mark_to_receiver();
            }
            sent
        });
        let mut response = select! {
            response = sent => response.map_err(|error| failure(&error))?,
            () = wait.exceeds(self.response_timeout) => return Err((
                StatusCode::GATEWAY_TIMEOUT,
                format!("sin respuesta en {:?}", self.response_timeout),
            )),
        };
        if switches_protocol(&response) && !upgradable {
            return Err((
                StatusCode::BAD_GATEWAY,
                "el origen cambió de protocolo sin que nadie se lo pidiera".to_owned(),
            ));
        }
        let headers = response.headers();
        // Con las que envió el origen, igual que en `tap`. Un receptor de webhooks ya ha quitado las que
        // nombra `Connection`, y dice el formato por `link`.
        let to_receiver = response.extensions().get::<ToReceiver>();
        let link = to_receiver.and_then(|to_receiver| to_receiver.0.as_deref());
        let format = Link::answered(link, headers);
        exchange.respond(response.status(), headers, format);
        *response.version_mut() = Version::HTTP_11;
        let exchange = Arc::clone(exchange);
        if switches_protocol(&response) {
            let origin = upgrade::on(&mut response);
            let response = response.map(|_| Either::Right(Full::default()));
            return Ok((response, Some(WebSocket { origin, exchange })));
        }
        let (mut parts, body) = response.into_parts();
        let body = Tap::new(Either::Left(body), Side::Response, format, exchange);
        remove_hop_by_hop(&mut parts.headers);
        Ok((Response::from_parts(parts, Either::Left(body)), None))
    }
}

fn client(connector: OriginConnector) -> Client<OriginConnector, Upload> {
    Client::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .http1_preserve_header_case(true)
        .build(connector)
}

/// Prepara la copia del cuerpo de una petición. `format` es el que dicen sus cabeceras antes de
/// [`prepare`]: `Connection` puede nombrar la que dice qué hay que tapar.
pub(crate) fn tap(
    request: Request<Source>,
    format: BodyFormat,
    exchange: &Arc<Exchange>,
) -> Request<Tap> {
    request.map(|body| Tap::new(body, Side::Request, format, Arc::clone(exchange)))
}

fn unreachable(reason: &str) -> String {
    format!("Portcraft no pudo obtener la respuesta del origen: {reason}")
}

/// Status y motivo de un fallo al hablar con el origen.
fn failure(error: &(dyn Error + 'static)) -> (StatusCode, String) {
    let status = if timed_out(error) {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::BAD_GATEWAY
    };
    (status, error_chain(error))
}

/// Expresa en HTTP/1.1 lo que HTTP/2 representa de otra forma.
fn adapt_to_http1(request: &mut Request<Tap>) {
    // HTTP/2 puede repartir las cookies en varias cabeceras; HTTP/1.1 no (RFC 9113 §8.2.3).
    let cookies: Vec<_> = request
        .headers()
        .get_all(COOKIE)
        .iter()
        .map(HeaderValue::as_bytes)
        .collect();
    if cookies.len() > 1
        && let Ok(joined) = HeaderValue::from_bytes(&cookies.join(&b"; "[..]))
    {
        request.headers_mut().insert(COOKIE, joined);
    }
    // Sin una cabecera que lo anuncie, hyper descartaría el cuerpo de un GET.
    if !request.body().is_end_stream() && !request.headers().contains_key(CONTENT_LENGTH) {
        request
            .headers_mut()
            .insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
    }
}

/// Momento desde el que el proxy espera al origen, o `None` si espera a que el cliente siga
/// enviando el cuerpo. Sin esta distinción, el plazo cortaría las subidas largas.
#[derive(Clone, Debug)]
struct OriginWait(Arc<Mutex<Option<Instant>>>);

impl Default for OriginWait {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Some(Instant::now()))))
    }
}

impl OriginWait {
    fn set(&self, since: Option<Instant>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = since;
    }

    /// Termina cuando el origen lleva `limit` sin leer la petición ni responder.
    async fn exceeds(&self, limit: Duration) {
        loop {
            let since = *self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let waited = since.map_or(Duration::ZERO, |since| since.elapsed());
            if waited >= limit {
                return;
            }
            sleep(limit.saturating_sub(waited)).await;
        }
    }
}

/// Cuerpo de la petición que anota en [`OriginWait`] a quién se está esperando.
#[derive(Debug)]
struct Upload {
    inner: Tap,
    wait: OriginWait,
}

impl Body for Upload {
    type Data = Bytes;
    type Error = <Tap as Body>::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(cx);
        self.wait.set(frame.is_ready().then(Instant::now));
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

fn timed_out(error: &(dyn Error + 'static)) -> bool {
    iter::successors(Some(error), |error| (*error).source())
        .filter_map(|error| error.downcast_ref::<io::Error>())
        .any(|error| error.kind() == io::ErrorKind::TimedOut)
}

/// `Host` que corresponde a una URL: sin las credenciales que pueda llevar.
pub(crate) fn host_header(authority: &Authority) -> Option<HeaderValue> {
    let authority = authority.as_str();
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    HeaderValue::from_str(host).ok()
}

pub(crate) fn remove_hop_by_hop(headers: &mut HeaderMap) {
    let named_by_connection: Vec<HeaderName> = items(headers, CONNECTION)
        .filter_map(|name| name.parse().ok())
        .collect();
    for name in named_by_connection.iter().chain(&HOP_BY_HOP) {
        headers.remove(name);
    }
}

/// Elementos de una cabecera cuyo valor es una lista separada por comas.
fn items(headers: &HeaderMap, name: HeaderName) -> impl Iterator<Item = &str> {
    headers
        .get_all(name)
        .into_iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
}

/// Si el cuerpo lleva para la transferencia algo más que el `chunked` que quita hyper: los bytes que
/// pasan por aquí no son su contenido, sino lo que tiene que deshacer quien lo reciba (RFC 9112 §6.1).
pub(crate) fn has_transfer_coding(headers: &HeaderMap) -> bool {
    // `items` se salta los valores que no son texto, y ahí puede haber una codificación.
    let mut values = headers.get_all(TRANSFER_ENCODING).iter();
    if values.any(|value| value.to_str().is_err()) {
        return true;
    }
    let mut codings = items(headers, TRANSFER_ENCODING)
        // `identity` es no codificarlo. Ya no existe, pero hay servidores que lo envían.
        .filter(|coding| !coding.is_empty() && !coding.eq_ignore_ascii_case("identity"));
    let is_chunked = |coding: &str| coding.eq_ignore_ascii_case("chunked");
    !codings.next().is_none_or(is_chunked) || codings.next().is_some()
}

/// Deja en la petición solo lo que tiene que llegar al origen.
pub(crate) fn prepare(request: &mut Request<impl Body>) {
    if opens_websocket(request) {
        keep_upgrade(request.headers_mut());
    } else {
        remove_hop_by_hop(request.headers_mut());
    }
}

/// Handshake de un WebSocket (RFC 6455 §4.1). Si lleva cuerpo se reenvía como una petición normal:
/// no se podría distinguir lo que quede de él de los primeros mensajes.
pub(crate) fn opens_websocket(request: &Request<impl Body>) -> bool {
    let asks_for = |header, value: &str| {
        items(request.headers(), header).any(|item| item.eq_ignore_ascii_case(value))
    };
    request.method() == Method::GET
        && request.version() == Version::HTTP_11
        && request.body().is_end_stream()
        && asks_for(CONNECTION, "upgrade")
        && asks_for(UPGRADE, "websocket")
}

/// Comprueba que un 101 acepta el WebSocket que se pidió, como tiene que hacer quien lo abre
/// (RFC 6455 §4.1). El motivo del fallo no contiene los valores de las cabeceras.
pub(crate) fn check_handshake(request: &HeaderMap, response: &HeaderMap) -> Result<(), String> {
    const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    let is_websocket = |value: &str| value.eq_ignore_ascii_case("websocket");
    let is_upgrade = |item: &str| item.eq_ignore_ascii_case("upgrade");
    // Demuestra que el origen leyó la petición y que no contesta otra cosa.
    let has_proof = single(request, SEC_WEBSOCKET_KEY).is_some_and(|key| {
        let key = format!("{key}{GUID}");
        let proof = BASE64_STANDARD.encode(digest(&SHA1_FOR_LEGACY_USE_ONLY, key.as_bytes()));
        single(response, SEC_WEBSOCKET_ACCEPT) == Some(&proof)
    });
    let offered =
        |protocol: &str| items(request, SEC_WEBSOCKET_PROTOCOL).any(|offered| offered == protocol);
    let problem = if !single(response, UPGRADE).is_some_and(is_websocket) {
        "no lleva «upgrade: websocket»"
    } else if !items(response, CONNECTION).any(is_upgrade) {
        "no lleva «connection: upgrade»"
    } else if !response.contains_key(SEC_WEBSOCKET_ACCEPT) {
        "no lleva sec-websocket-accept"
    } else if !has_proof {
        "lleva un sec-websocket-accept que no corresponde a la sec-websocket-key enviada"
    } else if response.contains_key(SEC_WEBSOCKET_EXTENSIONS) {
        "activa una extensión que no se pidió"
    } else if response.contains_key(SEC_WEBSOCKET_PROTOCOL)
        && !single(response, SEC_WEBSOCKET_PROTOCOL).is_some_and(offered)
    {
        "elige un subprotocolo que no se ofreció"
    } else {
        return Ok(());
    };
    Err(format!(
        "el origen no aceptó bien el WebSocket: su respuesta {problem}"
    ))
}

/// Valor de una cabecera que solo puede aparecer una vez.
fn single(headers: &HeaderMap, name: HeaderName) -> Option<&str> {
    let mut values = headers.get_all(name).into_iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then(|| value.trim())
}

fn switches_protocol<B>(response: &Response<B>) -> bool {
    response.status() == StatusCode::SWITCHING_PROTOCOLS
}

/// Como [`remove_hop_by_hop`], pero conserva el cambio de protocolo de un WebSocket.
///
/// Quita además las extensiones, en los dos sentidos para que nadie crea que se han negociado: el
/// proxy tendría que saber descomprimir los mensajes para leerlos.
fn keep_upgrade(headers: &mut HeaderMap) {
    let connection = items(headers, CONNECTION).any(|item| item.eq_ignore_ascii_case("upgrade"));
    let upgrade = headers.remove(UPGRADE);
    remove_hop_by_hop(headers);
    headers.remove(SEC_WEBSOCKET_EXTENSIONS);
    if connection {
        headers.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
    }
    if let Some(upgrade) = upgrade {
        headers.insert(UPGRADE, upgrade);
    }
}

fn error_response(status: StatusCode, message: &str) -> Response<ResponseBody> {
    let mut response = Response::new(Either::Right(Full::new(Bytes::from(format!(
        "{message}\n"
    )))));
    *response.status_mut() = status;
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(lines: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for line in lines.lines() {
            let (name, value) = line.split_once(':').unwrap();
            let name: HeaderName = name.parse().unwrap();
            headers.append(
                name,
                HeaderValue::from_bytes(value.trim().as_bytes()).unwrap(),
            );
        }
        headers
    }

    #[test]
    fn only_one_chunked_is_not_a_transfer_coding() {
        for (lines, expected) in [
            ("content-encoding: gzip", false),
            ("transfer-encoding: chunked", false),
            ("transfer-encoding: , Chunked", false),
            ("transfer-encoding: identity", false),
            (
                "transfer-encoding: identity\ntransfer-encoding: chunked",
                false,
            ),
            ("transfer-encoding: gzip", true),
            ("transfer-encoding: gzip, chunked", true),
            (
                "transfer-encoding: deflate\ntransfer-encoding: chunked",
                true,
            ),
            // hyper solo quita uno.
            ("transfer-encoding: chunked, chunked", true),
            // Lo que no se entiende también puede ser una codificación.
            (
                "transfer-encoding: gzip; note=\"ñ\"\ntransfer-encoding: chunked",
                true,
            ),
            ("transfer-encoding: ñ", true),
        ] {
            assert_eq!(has_transfer_coding(&headers(lines)), expected, "{lines}");
        }
    }

    /// Con la clave y la respuesta del ejemplo de la RFC 6455 (§1.3).
    #[test]
    fn handshakes_are_checked_like_a_client_does() {
        const KEY: &str = "sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==";
        const ACCEPT: &str = "sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=";
        const UPGRADE: &str = "upgrade: websocket\nconnection: upgrade";
        let accepted = format!("{UPGRADE}\n{ACCEPT}");
        let with = |more: &str| format!("{accepted}\n{more}");
        let offer = format!("{KEY}\nsec-websocket-protocol: a, b\nsec-websocket-protocol: c");
        let check =
            |request: &str, response: &str| check_handshake(&headers(request), &headers(response));

        for (request, response) in [
            (KEY, accepted.clone()),
            (
                KEY,
                format!("Upgrade: WebSocket\nConnection: keep-alive, Upgrade\n{ACCEPT} "),
            ),
            (KEY, with("connection: keep-alive")),
            // Elegir un subprotocolo no es obligatorio.
            (&offer, accepted.clone()),
            (&offer, with("sec-websocket-protocol: b")),
            (&offer, with("sec-websocket-protocol: c")),
        ] {
            assert_eq!(check(request, &response), Ok(()), "{response}");
        }

        for (problem, request, responses) in [
            (
                "«upgrade: websocket»",
                KEY,
                vec![
                    String::new(),
                    format!("connection: upgrade\n{ACCEPT}"),
                    format!("connection: upgrade\nupgrade: h2c\n{ACCEPT}"),
                    with("upgrade: websocket"),
                ],
            ),
            (
                "«connection: upgrade»",
                KEY,
                vec![
                    format!("upgrade: websocket\n{ACCEPT}"),
                    format!("upgrade: websocket\nconnection: keep-alive\n{ACCEPT}"),
                ],
            ),
            (
                "no lleva sec-websocket-accept",
                KEY,
                vec![UPGRADE.to_owned()],
            ),
            (
                "no corresponde",
                KEY,
                vec![
                    format!("{UPGRADE}\nsec-websocket-accept:"),
                    // Las mayúsculas cuentan.
                    accepted.to_lowercase(),
                    with(ACCEPT),
                ],
            ),
            // Sin una clave no hay respuesta que valga.
            (
                "no corresponde",
                "accept: */*",
                vec![accepted.clone(), with(ACCEPT)],
            ),
            (
                "no corresponde",
                &format!("{KEY}\n{KEY}"),
                vec![accepted.clone()],
            ),
            (
                "una extensión",
                KEY,
                vec![with("sec-websocket-extensions: permessage-deflate")],
            ),
            (
                "un subprotocolo",
                KEY,
                vec![with("sec-websocket-protocol: a")],
            ),
            (
                "un subprotocolo",
                &offer,
                vec![
                    with("sec-websocket-protocol: A"),
                    with("sec-websocket-protocol: a, b"),
                    with("sec-websocket-protocol: a\nsec-websocket-protocol: b"),
                ],
            ),
        ] {
            for response in responses {
                let reason = check(request, &response).unwrap_err();
                assert!(reason.contains(problem), "{response}: {reason}");
            }
        }
    }
}
