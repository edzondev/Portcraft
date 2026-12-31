//! Repetición de una petición capturada, tal cual o con los cambios que haga el usuario.
//!
//! La captura no guarda los secretos. Donde había uno, la petición lleva [`REDACTED`] y no sale hasta
//! que alguien lo completa o lo quita. Lo que se complete no se escribe en disco.

use std::{
    convert::Infallible,
    error::Error,
    fmt, mem,
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use base64::prelude::{BASE64_STANDARD, Engine};
use http_body_util::{BodyExt, Either};
use hyper::{
    HeaderMap, Method, Request, StatusCode, Uri, Version,
    body::{Body, Bytes, Frame, SizeHint},
    header::{
        CONNECTION, CONTENT_ENCODING, CONTENT_LENGTH, COOKIE, HOST, HeaderName, HeaderValue,
        LOCATION, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, TRAILER, TRANSFER_ENCODING, UPGRADE,
    },
    http::{response, uri::PathAndQuery},
};
use ring::rand::{SecureRandom, SystemRandom};
use tokio::{select, sync::watch, time::timeout};
use url::Url;

use crate::{
    CaptureStore, CapturedBody, ExchangeId, Header, Protocol, ProxyConfig, REDACTED, Scheme,
    capture::{BodyFormat, Exchange, Source, Tap, remove_credentials, to_usize},
    forward::{
        Forwarder, Target, check_handshake, has_transfer_coding, host_header, opens_websocket,
        prepare, tap,
    },
    origin::{Purpose, ToReceiver},
    tls::origin_config,
};

/// Las que siguen los navegadores son 20; quien depura una petición quiere saberlo antes.
const MAX_REDIRECTS: usize = 10;
/// Muchas más de las que suele admitir un servidor, y muchas menos de las que llenan un `HeaderMap`:
/// lleno, hace panic al añadirle otra, y hyper añade las suyas después de todo lo que se compruebe aquí.
const MAX_HEADERS: usize = 1000;
/// Parte del cuerpo que se entrega de una vez.
const CHUNK_SIZE: usize = 64 * 1024;
/// Margen para soltar la petición cuando ya no hace falta. Es de sobra, salvo que el origen conteste
/// sin leerla entera y deje la conexión abierta.
const RELEASE_MARGIN: Duration = Duration::from_secs(1);
const STOPPED: &str = "la repetición se detuvo antes de terminar";

/// Límites de una repetición.
#[derive(Clone, Debug)]
pub struct ReplayConfig {
    /// Plazo para conectar con el origen, y otro igual para el handshake si es HTTPS.
    pub connect_timeout: Duration,
    /// Tiempo que puede pasar el origen sin leer la petición, sin contestar o, una vez empezada la
    /// respuesta, sin enviar nada más. Un stream SSE y un WebSocket pueden callar cuanto quieran.
    pub response_timeout: Duration,
    /// Certificados raíz en DER que se aceptan del origen, además de los de Windows y los de
    /// Mozilla. El certificado del origen se verifica siempre.
    pub extra_origin_roots: Vec<Vec<u8>>,
}

impl Default for ReplayConfig {
    /// Los plazos del proxy: el servidor es el mismo.
    fn default() -> Self {
        let proxy = ProxyConfig::default();
        Self {
            connect_timeout: proxy.connect_timeout,
            response_timeout: proxy.response_timeout,
            extra_origin_roots: Vec::new(),
        }
    }
}

/// Petición que se va a repetir. Se puede cambiar antes de enviarla con [`replay`].
#[derive(Clone)]
pub struct ReplayRequest {
    /// URL completa. Con `ws` o `wss` abre un WebSocket. Si acaba en el host, un `OPTIONS` pregunta por
    /// el servidor entero, y no por su `/`. Con otro método solo lo hace si también lo hacía la captura.
    pub url: String,
    /// Las que se calculan al enviar (`content-length`, `connection`, `sec-websocket-key`…) se
    /// ignoran. Sin `host` se usa el de la URL.
    pub headers: Vec<Header>,
    pub body: ReplayBody,
    /// Permite enviarla a [`ReplayRequest::other_origin`]. Solo debe activarlo una decisión del
    /// usuario.
    pub any_host: bool,
    method: Method,
    original: ExchangeId,
    /// El destino de la captura es un `*`: el servidor entero, y no una ruta suya.
    whole_server: bool,
    /// El que ya recibió lo que lleva: el de la captura o, si sigue una redirección, el que la envió.
    /// Falta si la captura no tiene una URL válida, y entonces cualquier destino es otro.
    origin: Option<Origin>,
    /// El receptor de webhooks para el que era, si es un webhook.
    receiver: Option<Origin>,
    /// El del cuerpo de la captura. Puede que `headers` no lo diga, y hay que tapar lo que se complete.
    format: BodyFormat,
}

/// Cuerpo de una petición que se va a repetir.
#[derive(Clone)]
pub enum ReplayBody {
    /// Donde la captura tapó algo hay un [`REDACTED`], que no se envía.
    Text(String),
    Binary(Bytes),
    /// La captura no lo tiene entero, no se sabe qué tapó o está comprimido para la transferencia, que
    /// aquí no se repite. Hay que sustituirlo por otro cuerpo, que puede estar vacío.
    Unavailable {
        /// Bytes que tenía. Es 0 si todavía se está enviando.
        size: u64,
    },
}

/// Por qué no se envió una petición. Ningún mensaje contiene los valores de la petición, que pueden
/// ser secretos.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayError {
    /// Falta un valor que la captura no guarda. Contiene cuál.
    Incomplete(String),
    /// Iría a este origen sin permiso: ver [`ReplayRequest::any_host`].
    OtherHost(String),
    /// Es un webhook, y su receptor ya no escucha en este puerto, que puede ser ahora de otro
    /// programa.
    ReceiverOff(u16),
    /// No es una petición válida. Contiene el motivo.
    Invalid(String),
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomplete(part) => write!(f, "falta completar o quitar {part}"),
            Self::OtherHost(origin) => {
                write!(f, "la petición iría a otro origen sin permiso: {origin}")
            }
            Self::ReceiverOff(port) => write!(
                f,
                "el receptor de webhooks no está activo en el puerto {port}: actívalo ahí para \
                 repetirla"
            ),
            Self::Invalid(reason) => f.write_str(reason),
        }
    }
}

impl Error for ReplayError {}

/// Cómo acabó una repetición.
#[derive(Debug)]
pub struct Replayed {
    /// El intercambio que se puede comparar con el original. Las redirecciones que se siguieron están
    /// en otros posteriores, también enlazados al original. Si se vació la captura, no está en ella.
    pub exchange: ExchangeId,
    /// Redirección que falta por seguir, porque sale de su origen o porque ya van demasiadas. Se
    /// puede enviar con [`replay`] cuando alguien la confirme.
    ///
    /// Si sale de su origen, aunque sea para volver al de la captura, [`ReplayRequest::other_origin`]
    /// dice a cuál va. No lleva las cabeceras con credenciales, pero sí el cuerpo entero si la
    /// respuesta fue un 307 o 308.
    pub redirect: Option<ReplayRequest>,
}

/// Envía una petición y captura la respuesta en un intercambio nuevo, enlazado al original.
///
/// Termina con la respuesta, aunque sea un stream. Si avisan por `stopping`, o sueltan su otro
/// extremo, deja de recibirla: es el final normal de un stream y un fallo en los demás casos. Que el
/// origen falle no es un error de esta función: el motivo queda en el intercambio.
///
/// Sigue como mucho diez redirecciones, y solo dentro del mismo origen. No guarda cookies entre una y
/// otra. Necesita un runtime de Tokio.
///
/// Un webhook vuelve a su receptor, que tiene que guardar lo que recibe en `captures` y seguir en
/// marcha en el mismo puerto. No lo captura otra vez: consta solo este intercambio. Si se detiene antes
/// de conectar con él, no se envía nada y el intercambio queda como fallido, aunque otro receptor ocupe
/// su puerto. De un receptor no se sigue ninguna redirección: manda todas las rutas al mismo destino,
/// que recibiría otra vez lo mismo.
///
/// Si no es un webhook y va a un receptor de `captures`, tampoco se envía si este empieza o se detiene
/// mientras se conecta con él.
///
/// [`CaptureStore::clear`] no la detiene, pero desde entonces ya no captura nada.
pub async fn replay(
    captures: &CaptureStore,
    config: &ReplayConfig,
    mut request: ReplayRequest,
    mut stopping: watch::Receiver<()>,
) -> Result<Replayed, ReplayError> {
    let (mut destination, mut format, mut message) = request.build()?;
    let receiver = match request.receiver() {
        None => None,
        Some(port) => {
            let mut receivers = captures.receivers().into_iter();
            let receiver = receivers.find(|receiver| receiver.port() == port);
            Some(receiver.ok_or(ReplayError::ReceiverOff(port))?)
        }
    };
    // El esquema no cambia: una redirección que lo haga sale del origen.
    let origin_tls = match destination.target.scheme {
        Scheme::Http => None,
        Scheme::Https => Some(origin_config(&config.extra_origin_roots).await.map_err(
            |error| ReplayError::Invalid(format!("no se pudo preparar el TLS: {error}")),
        )?),
    };
    let limits = ProxyConfig {
        connect_timeout: config.connect_timeout,
        response_timeout: config.response_timeout,
        ..ProxyConfig::default()
    };
    let is_webhook = receiver.is_some();
    let purpose = Purpose::Replay(receiver);
    let forwarder = Forwarder::new(&limits, origin_tls, captures.clone(), purpose);

    let mut first = None;
    let mut redirects = 0;
    let (exchange, redirect) = loop {
        let exchange = captures.begin(
            &message,
            destination.target.scheme,
            &destination.host,
            Some(request.original),
        );
        let first = *first.get_or_insert(exchange.id());
        if is_webhook {
            // Aunque no llegue a conectar.
            exchange.mark_to_receiver();
        }
        let ended = exchange.ended();
        let response = receive(
            &forwarder,
            tap(message, format, &exchange),
            exchange,
            config.response_timeout,
            &mut stopping,
        )
        .await;
        // La petición la suelta la tarea de su conexión. Hasta entonces, el intercambio sigue en curso.
        let _ = timeout(RELEASE_MARGIN, ended).await;
        let Some(response) = response else {
            break (first, None);
        };
        let Some(next) = request.redirected(&response) else {
            break (first, None);
        };
        let from_receiver = response.extensions.get::<ToReceiver>().is_some();
        if from_receiver && next.other_origin().is_none() {
            break (first, None);
        }
        // No tiene permiso para salir de su origen, aunque la primera sí lo tuviera.
        match next.build() {
            Ok(built) if redirects < MAX_REDIRECTS => {
                (destination, format, message) = built;
                request = next;
                redirects = redirects.saturating_add(1);
            }
            _ => break (first, Some(next)),
        }
    };
    Ok(Replayed { exchange, redirect })
}

/// Envía la petición y recibe la respuesta, que se captura al leerla. `None` si no llegó entera o si
/// era un stream.
async fn receive(
    forwarder: &Forwarder,
    message: Request<Tap>,
    exchange: Arc<Exchange>,
    idle_timeout: Duration,
    stopping: &mut watch::Receiver<()>,
) -> Option<response::Parts> {
    let requested = message.headers().clone();
    let sent = select! {
        sent = forwarder.send(message, &exchange) => sent.map_err(|(_, reason)| reason),
        _ = stopping.changed() => Err(STOPPED.to_owned()),
    };
    let (response, websocket) = match sent {
        Ok(sent) => sent,
        Err(reason) => {
            exchange.finish(Err(reason));
            return None;
        }
    };
    if let Some(websocket) = websocket {
        // En el proxy lo comprueba el cliente; aquí no hay otro. Al soltar el WebSocket se cierra.
        if let Err(problem) = check_handshake(&requested, response.headers()) {
            exchange.finish(Err(problem));
            return None;
        }
        // El intercambio acaba con la conversación, sin esperar a que se cierre la conexión.
        drop(exchange);
        websocket.listen(stopping).await;
        return None;
    }
    let (parts, mut body) = response.into_parts();
    let is_stream = exchange.is_stream();
    loop {
        let frame = async {
            if is_stream {
                Ok(body.frame().await)
            } else {
                timeout(idle_timeout, body.frame()).await
            }
        };
        let failure = select! {
            frame = frame => match frame {
                Ok(Some(Ok(_))) => continue,
                Ok(None) => return Some(parts),
                // El motivo ya está en el intercambio.
                Ok(Some(Err(_))) => return None,
                Err(_) => format!("el origen dejó de enviar la respuesta durante {idle_timeout:?}"),
            },
            // Dejar de escuchar es el final normal de los eventos: ver `Exchange::drop`.
            _ = stopping.changed() => if is_stream {
                return None;
            } else {
                STOPPED.to_owned()
            },
        };
        exchange.finish(Err(failure));
        return None;
    }
}

impl ReplayRequest {
    /// Prepara la repetición de un intercambio, para revisarla antes de enviarla. `None` si ya no
    /// está en la captura.
    ///
    /// Es la petición que recibió el origen, con [`REDACTED`] donde la captura tapó algo.
    pub async fn new(captures: &CaptureStore, id: ExchangeId) -> Option<Self> {
        let detail = captures.load_detail(id).await?;
        let to_receiver = captures.went_to_receiver(id)?;
        let format = captures.request_format(id)?;
        let summary = detail.summary;
        let mut request = Request::new(Chunks::default());
        *request.method_mut() = summary.method.parse().ok()?;
        *request.version_mut() = match summary.protocol {
            Protocol::Http10 => Version::HTTP_10,
            Protocol::Http11 => Version::HTTP_11,
            Protocol::Http2 => Version::HTTP_2,
        };
        for Header { name, value } in &detail.request_headers {
            if let (Ok(name), Ok(value)) = (
                name.parse::<HeaderName>(),
                HeaderValue::from_bytes(value.as_bytes()),
            ) {
                // Vienen de un `HeaderMap`: caben en otro.
                let _ = request.headers_mut().try_append(name, value);
            }
        }
        let websocket = detail.request_body.size() == 0 && opens_websocket(&request);
        let encoded = has_transfer_coding(request.headers());
        prepare(&mut request);
        let sent = request.headers_mut();
        // El cambio de protocolo lo dice la URL, y la longitud, el cuerpo. Los trailers no se capturan.
        for name in [
            CONNECTION,
            UPGRADE,
            CONTENT_LENGTH,
            TRANSFER_ENCODING,
            TRAILER,
        ] {
            sent.remove(name);
        }
        if websocket {
            sent.remove(SEC_WEBSOCKET_KEY);
        }
        if sent.get(HOST).is_some_and(|host| host == &summary.host) {
            sent.remove(HOST);
        }
        // Se filtran las capturadas porque al quitar una del mapa las demás cambian de orden.
        let mut headers = detail.request_headers;
        headers.retain(|header| sent.contains_key(&header.name));
        if summary.protocol == Protocol::Http2 {
            join_cookies(&mut headers);
        }
        let body = ReplayBody::captured(&detail.request_body, encoded).await;
        if matches!(body, ReplayBody::Unavailable { .. }) {
            // El que lo sustituya no estará comprimido.
            headers.retain(|header| header.name != CONTENT_ENCODING.as_str());
        }

        let scheme = match (summary.scheme, websocket) {
            (Scheme::Http, false) => "http",
            (Scheme::Https, false) => "https",
            (Scheme::Http, true) => "ws",
            (Scheme::Https, true) => "wss",
        };
        let whole_server = summary.path == "*";
        let path = if whole_server { "" } else { &summary.path };
        let url = format!("{scheme}://{}{path}", summary.host);
        let origin = Destination::parse(&url).ok().map(|url| url.origin());
        Some(Self {
            receiver: origin.clone().filter(|_| to_receiver),
            origin,
            url,
            headers,
            body,
            any_host: false,
            method: request.method().clone(),
            original: id,
            whole_server,
            format,
        })
    }

    pub fn method(&self) -> &str {
        self.method.as_str()
    }

    /// El intercambio que repite.
    pub fn original(&self) -> ExchangeId {
        self.original
    }

    /// Origen (esquema, host y puerto) al que iría, si no es el que ya recibió lo que lleva: el de la
    /// captura o, en una redirección, el que la envió. También falta si la URL no es válida.
    pub fn other_origin(&self) -> Option<String> {
        let destination = Destination::parse(&self.url).ok()?;
        (self.origin.as_ref() != Some(&destination.origin())).then(|| destination.to_string())
    }

    /// Si es un webhook y vuelve a su receptor, el puerto en el que tiene que estar activo. Falta si va
    /// a otro origen.
    pub fn receiver(&self) -> Option<u16> {
        let receiver = self.receiver.as_ref()?;
        let destination = Destination::parse(&self.url).ok()?;
        (destination.origin() == *receiver).then_some(receiver.2)
    }

    /// Si se puede enviar tal como está. Es lo que comprueba [`replay`] antes de conectar, además de
    /// que [`ReplayRequest::receiver`] siga activo.
    pub fn check(&self) -> Result<(), ReplayError> {
        self.build().map(drop)
    }

    /// Comprueba la petición y la deja como la va a recibir el origen. El formato es el de su cuerpo, que
    /// puede no llegar al origen: el usuario también puede poner un `Connection` que nombre su tipo.
    fn build(&self) -> Result<(Destination, BodyFormat, Request<Source>), ReplayError> {
        if self.url.contains(REDACTED) {
            return Err(ReplayError::Incomplete(
                "el valor oculto de la URL".to_owned(),
            ));
        }
        if let Some(header) = self
            .headers
            .iter()
            .find(|header| header.value.contains(REDACTED))
        {
            return Err(ReplayError::Incomplete(format!(
                "el valor oculto de la cabecera {}",
                header.name
            )));
        }
        if self.headers.len() > MAX_HEADERS {
            return Err(ReplayError::Invalid(format!(
                "tiene {} cabeceras y no puede llevar más de {MAX_HEADERS}",
                self.headers.len()
            )));
        }
        let body = self.body.bytes()?;
        let destination = Destination::parse(&self.url)?;
        if !self.any_host && self.origin.as_ref() != Some(&destination.origin()) {
            return Err(ReplayError::OtherHost(destination.to_string()));
        }

        let length = body.len();
        let mut request = Request::new(Either::Right(Chunks(body)));
        *request.method_mut() = self.method.clone();
        let path = match &destination.path {
            // Así se escribe en una URL (RFC 9112 §3.2.4).
            None if self.whole_server || self.method == Method::OPTIONS => {
                Some(PathAndQuery::from_static("*"))
            }
            path => path.clone(),
        };
        *request.uri_mut() = destination
            .target
            .uri(path)
            .map_err(|_| Destination::invalid("no se puede enviar"))?;
        let headers = request.headers_mut();
        for header in &self.headers {
            append(headers, header)?;
        }
        headers.remove(TRANSFER_ENCODING);
        headers.remove(CONTENT_LENGTH);
        if destination.websocket {
            headers.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
            headers.insert(UPGRADE, HeaderValue::from_static("websocket"));
            headers.insert(SEC_WEBSOCKET_KEY, websocket_key()?);
            // La única que hay. Falta si la petición capturada no abría un WebSocket.
            headers
                .entry(SEC_WEBSOCKET_VERSION)
                .or_insert(HeaderValue::from_static("13"));
            if !opens_websocket(&request) {
                return Err(ReplayError::Invalid(
                    "un WebSocket se abre con un GET sin cuerpo".to_owned(),
                ));
            }
        }
        let format = self.format.replaced_with(request.headers());
        prepare(&mut request);
        let headers = request.headers_mut();
        headers
            .entry(HOST)
            .or_insert_with(|| destination.host.clone());
        // En estos métodos se espera un cuerpo: hay que decir que está vacío (RFC 9110 §8.6).
        if length > 0 || [Method::POST, Method::PUT, Method::PATCH].contains(&self.method) {
            headers.insert(CONTENT_LENGTH, HeaderValue::from(length));
        }
        Ok((destination, format, request))
    }

    /// Petición con la que seguir una redirección. `None` si la respuesta no lo es o si no dice a qué
    /// URL ir.
    fn redirected(&self, response: &response::Parts) -> Option<Self> {
        let becomes_get = match response.status {
            // Lo hacen todos los clientes, aunque ya no haga falta (RFC 9110 §15.4).
            StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND => self.method == Method::POST,
            StatusCode::SEE_OTHER => self.method != Method::HEAD,
            StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT => false,
            _ => return None,
        };
        // `HeaderValue::to_str` solo admite ASCII, y hay servidores que no codifican el resto.
        let location = str::from_utf8(response.headers.get(LOCATION)?.as_bytes()).ok()?;
        let mut url = Url::parse(&self.url).ok()?.join(location).ok()?;
        url.set_fragment(None);
        let from = Destination::parse(&self.url).ok()?;
        let to = Destination::parse(url.as_str()).ok()?;
        if from.websocket || to.websocket {
            return None;
        }

        let mut next = Self {
            url: url.into(),
            any_host: false,
            whole_server: false,
            origin: Some(from.origin()),
            ..self.clone()
        };
        if becomes_get {
            next.method = Method::GET;
            next.body = ReplayBody::Text(String::new());
            next.headers
                .retain(|header| !header.name.to_ascii_lowercase().starts_with("content-"));
        }
        if from.origin() != to.origin() {
            next.headers
                .retain(|header| !header.name.eq_ignore_ascii_case(HOST.as_str()));
            remove_credentials(&mut next.headers);
        }
        Some(next)
    }
}

/// Sin los valores: el usuario puede haber completado secretos.
impl fmt::Debug for ReplayRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplayRequest")
            .field("method", &self.method)
            .field("original", &self.original)
            .field("any_host", &self.any_host)
            .finish_non_exhaustive()
    }
}

/// HTTP/2 puede repartir las cookies en varias cabeceras; HTTP/1.1 no (RFC 9113 §8.2.3).
fn join_cookies(headers: &mut Vec<Header>) {
    let mut joined: Option<Header> = None;
    headers.retain(|header| {
        if header.name != COOKIE.as_str() {
            return true;
        }
        match &mut joined {
            None => joined = Some(header.clone()),
            // Si se taparon, falta el valor de todas.
            Some(first) if first.value == REDACTED => {}
            Some(first) => {
                first.value.push_str("; ");
                first.value.push_str(&header.value);
            }
        }
        false
    });
    headers.extend(joined);
}

/// Una clave nueva para abrir un WebSocket. Con la de otra conexión, su 101 también valdría para esta
/// (RFC 6455 §4.1).
fn websocket_key() -> Result<HeaderValue, ReplayError> {
    let mut nonce = [0; 16];
    let filled = SystemRandom::new().fill(&mut nonce);
    filled
        .ok()
        .and_then(|()| HeaderValue::try_from(BASE64_STANDARD.encode(nonce)).ok())
        .ok_or_else(|| ReplayError::Invalid("no se pudo generar la sec-websocket-key".to_owned()))
}

fn append(headers: &mut HeaderMap, header: &Header) -> Result<(), ReplayError> {
    let Header { name, value } = header;
    let invalid = |reason| ReplayError::Invalid(format!("la cabecera {name:?} {reason}"));
    if value.contains(char::REPLACEMENT_CHARACTER) {
        return Err(invalid("tiene bytes que la captura no conserva"));
    }
    let (Ok(parsed), Ok(value)) = (
        name.parse::<HeaderName>(),
        HeaderValue::from_bytes(value.as_bytes()),
    ) else {
        return Err(invalid("no es válida"));
    };
    headers
        .try_append(parsed, value)
        .map_err(|_| invalid("no cabe: hay demasiadas"))?;
    Ok(())
}

impl ReplayBody {
    /// `encoded` indica que los bytes capturados no son los del contenido: ver
    /// [`has_transfer_coding`].
    async fn captured(body: &CapturedBody, encoded: bool) -> Self {
        let unavailable = Self::Unavailable { size: body.size() };
        if encoded || body.is_pending() || body.is_truncated() {
            return unavailable;
        }
        let (Ok(bytes), Some(hidden)) = (body.read(0, usize::MAX).await, body.hidden()) else {
            return unavailable;
        };
        if !hidden.is_empty() {
            return mark_hidden(&bytes, hidden).map_or(unavailable, Self::Text);
        }
        String::from_utf8(bytes)
            .map_or_else(|error| Self::Binary(error.into_bytes().into()), Self::Text)
    }

    fn bytes(&self) -> Result<Bytes, ReplayError> {
        match self {
            Self::Text(text) if text.contains(REDACTED) => Err(ReplayError::Incomplete(
                "los valores ocultos del cuerpo".to_owned(),
            )),
            Self::Text(text) => Ok(Bytes::copy_from_slice(text.as_bytes())),
            Self::Binary(bytes) => Ok(bytes.clone()),
            Self::Unavailable { .. } => Err(ReplayError::Incomplete(
                "el cuerpo, que no se puede repetir desde la captura".to_owned(),
            )),
        }
    }
}

/// Sin el contenido, igual que [`ReplayRequest`].
impl fmt::Debug for ReplayBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (kind, size) = match self {
            Self::Text(text) => ("Text", text.len() as u64),
            Self::Binary(bytes) => ("Binary", bytes.len() as u64),
            Self::Unavailable { size } => ("Unavailable", *size),
        };
        write!(f, "{kind}({size} bytes)")
    }
}

/// Cambia los `*` de la captura por marcas. `None` si no es texto: no habría dónde completarlas.
fn mark_hidden(body: &[u8], hidden: &[Range<u64>]) -> Option<String> {
    let mut marked = Vec::with_capacity(body.len());
    let mut start = 0;
    for range in hidden {
        let end = mem::replace(&mut start, to_usize(range.end));
        marked.extend_from_slice(body.get(end..to_usize(range.start))?);
        marked.extend_from_slice(REDACTED.as_bytes());
    }
    marked.extend_from_slice(body.get(start..)?);
    String::from_utf8(marked).ok()
}

/// Esquema, host y puerto: lo que distingue a un origen de otro (RFC 6454 §4).
type Origin = (Scheme, String, u16);

/// A dónde lleva una URL.
struct Destination {
    /// `ws` y `wss` son HTTP y HTTPS con otro nombre.
    target: Target,
    websocket: bool,
    /// Falta si la URL acaba en el host.
    path: Option<PathAndQuery>,
    host: HeaderValue,
}

impl Destination {
    fn parse(url: &str) -> Result<Self, ReplayError> {
        let url = url.trim();
        let uri: Uri = url.parse().map_err(|_| Self::invalid("está mal escrita"))?;
        let parts = uri.into_parts();
        let scheme = parts.scheme.map(|scheme| scheme.as_str().to_lowercase());
        let (scheme, websocket) = match scheme.as_deref() {
            Some("http") => (Scheme::Http, false),
            Some("https") => (Scheme::Https, false),
            Some("ws") => (Scheme::Http, true),
            Some("wss") => (Scheme::Https, true),
            _ => {
                return Err(Self::invalid(
                    "tiene que empezar por http://, https://, ws:// o wss://",
                ));
            }
        };
        let authority = parts
            .authority
            .filter(|authority| !authority.host().is_empty())
            .ok_or_else(|| Self::invalid("falta el host"))?;
        if authority.as_str().contains('@') {
            return Err(Self::invalid(
                "lleva un usuario, que tiene que ir en la cabecera authorization",
            ));
        }
        // Un puerto que no se entiende se tomaría por el habitual, y la petición iría a otro servidor.
        if authority.port().is_none() && authority.as_str() != authority.host() {
            return Err(Self::invalid("el puerto no es un número de 0 a 65535"));
        }
        // `Uri` pone una barra a la que acaba en el host.
        let rest = url.split_once("://").map(|(_, rest)| rest);
        let has_path = rest != Some(authority.as_str());
        Ok(Self {
            host: host_header(&authority).ok_or_else(|| Self::invalid("el host no es válido"))?,
            target: Target { scheme, authority },
            websocket,
            path: parts.path_and_query.filter(|_| has_path),
        })
    }

    fn invalid(reason: &str) -> ReplayError {
        ReplayError::Invalid(format!("la URL no es válida: {reason}"))
    }

    /// Conserva el punto final del host: el servidor lo recibe en `Host` y puede llevar ese nombre a
    /// otra aplicación.
    fn origin(&self) -> Origin {
        let Target { scheme, authority } = &self.target;
        let port = authority
            .port_u16()
            .unwrap_or_else(|| self.target.usual_port());
        (*scheme, authority.host().to_ascii_lowercase(), port)
    }
}

/// El origen como se ve en una URL.
impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Target { scheme, authority } = &self.target;
        write!(f, "{scheme}://{authority}")
    }
}

/// Cuerpo que ya está en memoria. Se entrega por partes para que el plazo del origen cuente desde la
/// última que aceptó, y no desde el principio.
#[derive(Debug, Default)]
pub(crate) struct Chunks(pub(crate) Bytes);

impl Body for Chunks {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let size = self.0.len().min(CHUNK_SIZE);
        Poll::Ready((size > 0).then(|| Ok(Frame::data(self.0.split_to(size)))))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.0.len() as u64)
    }
}
