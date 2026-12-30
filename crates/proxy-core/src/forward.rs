//! Reenvío de una petición a su servidor de origen y apertura de túneles `CONNECT`.

use std::{
    convert::Infallible,
    error::Error,
    io, iter,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock, PoisonError},
    task::{Context, Poll},
    time::Duration,
};

use http_body_util::{Either, Full};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Version,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
    header::{
        CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HOST, HeaderName, HeaderValue,
        PROXY_AUTHENTICATE, PROXY_AUTHORIZATION, TE, TRANSFER_ENCODING, UPGRADE,
    },
    http::uri::{self, Authority, PathAndQuery, Uri},
};
use hyper_util::{
    client::legacy::Client,
    rt::{TokioExecutor, TokioTimer},
};
use rustls::{ClientConfig, ServerConfig};
use tokio::{
    net::TcpStream,
    select,
    time::{Instant, sleep},
};

use crate::{
    ProxyConfig,
    capture::{CaptureStore, Exchange, Scheme, Side, Tap},
    error_chain,
    origin::OriginConnector,
    tls::Interceptor,
};

pub(crate) type ResponseBody = Either<Tap, Full<Bytes>>;

/// Lo que hay que hacer con la conexión después de responder 200 a un `CONNECT`.
#[derive(Debug)]
pub(crate) enum Tunnel {
    Intercept(Arc<Target>, Arc<ServerConfig>),
    /// Copiar los bytes hacia este origen y desde él.
    Bypass(TcpStream),
}

/// Destino de un túnel interceptado.
#[derive(Debug)]
pub(crate) struct Target {
    authority: Authority,
    /// Como aparece en una URL `https://`: sin el puerto si es el 443.
    host: HeaderValue,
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
    /// `origin_tls` verifica a los orígenes y solo hace falta si se intercepta HTTPS.
    pub(crate) fn new(
        config: &ProxyConfig,
        origin_tls: Option<Arc<ClientConfig>>,
        captures: CaptureStore,
    ) -> Self {
        let connector =
            OriginConnector::new(config.connect_timeout, config.response_timeout, origin_tls);
        Self {
            client: Client::builder(TokioExecutor::new())
                .pool_timer(TokioTimer::new())
                .http1_preserve_header_case(true)
                .build(connector.clone()),
            connector,
            interceptor: config
                .https
                .as_ref()
                .map(|https| Arc::new(Interceptor::new(https))),
            captures,
            response_timeout: config.response_timeout,
        }
    }

    /// Atiende una petición dirigida al proxy. Si abre un túnel, lo deja en `tunnel`.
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

        let exchange = self.captures.begin(&request, Scheme::Http, &host);
        remove_hop_by_hop(request.headers_mut());
        // La URL manda sobre el `Host` que envíe el cliente (RFC 9112 §3.2.2).
        request.headers_mut().insert(HOST, host);
        Ok(self.send(request, exchange).await)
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
        let host = authority
            .host()
            .trim_matches(['[', ']'])
            .trim_end_matches('.')
            .to_ascii_lowercase();
        if let Some(interceptor) = &self.interceptor
            && interceptor.intercepts(&host)
        {
            let invalid = |reason| (StatusCode::BAD_REQUEST, reason);
            let config = interceptor.server_config(&host).map_err(|error| {
                invalid(format!(
                    "Portcraft no pudo crear un certificado para {host}: {}",
                    error_chain(&error)
                ))
            })?;
            let url_host = if authority.port_u16() == Some(443) {
                authority.host()
            } else {
                authority.as_str()
            };
            let target = Target {
                authority: authority.clone(),
                host: HeaderValue::from_str(url_host)
                    .map_err(|error| invalid(error.to_string()))?,
            };
            return Ok(Tunnel::Intercept(Arc::new(target), config));
        }

        let uri = origin_uri(uri::Scheme::HTTP, authority, None)
            .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
        // Se conecta antes de responder para poder decirle al cliente si falla.
        self.connector
            .dial(uri)
            .await
            .map(Tunnel::Bypass)
            .map_err(|error| failure(&*error))
            .map_err(|(status, reason)| (status, unreachable(&reason)))
    }

    /// Reenvía por TLS una petición que llegó dentro de un túnel interceptado.
    pub(crate) async fn forward_tunneled(
        &self,
        mut request: Request<Incoming>,
        target: &Target,
    ) -> Result<Response<ResponseBody>, Infallible> {
        if request.method() == Method::CONNECT {
            return Ok(error_response(
                StatusCode::NOT_IMPLEMENTED,
                "Portcraft no admite un túnel CONNECT dentro de otro",
            ));
        }
        let path = request.uri().path_and_query().cloned();
        let uri = match origin_uri(uri::Scheme::HTTPS, &target.authority, path) {
            Ok(uri) => uri,
            Err(error) => {
                return Ok(error_response(StatusCode::BAD_REQUEST, &error.to_string()));
            }
        };

        let exchange = self.captures.begin(&request, Scheme::Https, &target.host);
        remove_hop_by_hop(request.headers_mut());
        if request.version() == Version::HTTP_2 {
            adapt_to_http1(&mut request);
        }
        // La conexión va siempre al destino del túnel, pero el `Host` es el que pida el cliente: así
        // se prueba un host virtual con `curl -H "Host: …" https://127.0.0.1/`.
        if let Some(host) = request.uri().authority().and_then(host_header) {
            request.headers_mut().insert(HOST, host);
        } else {
            request
                .headers_mut()
                .entry(HOST)
                .or_insert_with(|| target.host.clone());
        }
        *request.uri_mut() = uri;
        Ok(self.send(request, exchange).await)
    }

    async fn send(
        &self,
        mut request: Request<Incoming>,
        exchange: Arc<Exchange>,
    ) -> Response<ResponseBody> {
        *request.version_mut() = Version::HTTP_11;
        let wait = OriginWait::default();
        let (parts, body) = request.into_parts();
        let body = Upload {
            inner: Tap::new(body, Side::Request, &parts.headers, Arc::clone(&exchange)),
            wait: wait.clone(),
        };
        let request = Request::from_parts(parts, body);
        let (status, reason) = select! {
            response = self.client.request(request) => match response {
                Ok(mut response) => {
                    exchange.respond(response.status(), response.headers());
                    remove_hop_by_hop(response.headers_mut());
                    *response.version_mut() = Version::HTTP_11;
                    let (parts, body) = response.into_parts();
                    let body = Tap::new(body, Side::Response, &parts.headers, exchange);
                    return Response::from_parts(parts, Either::Left(body));
                }
                Err(error) => failure(&error),
            },
            () = wait.exceeds(self.response_timeout) => (
                StatusCode::GATEWAY_TIMEOUT,
                format!("sin respuesta en {:?}", self.response_timeout),
            ),
        };
        let response = error_response(status, &unreachable(&reason));
        exchange.respond(status, response.headers());
        exchange.finish(Err(reason));
        response
    }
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

fn origin_uri(
    scheme: uri::Scheme,
    authority: &Authority,
    path: Option<PathAndQuery>,
) -> Result<Uri, uri::InvalidUriParts> {
    let mut parts = uri::Parts::default();
    parts.scheme = Some(scheme);
    parts.authority = Some(authority.clone());
    parts.path_and_query = Some(path.unwrap_or_else(|| PathAndQuery::from_static("/")));
    Uri::from_parts(parts)
}

/// Expresa en HTTP/1.1 lo que HTTP/2 representa de otra forma.
fn adapt_to_http1(request: &mut Request<Incoming>) {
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
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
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
fn host_header(authority: &Authority) -> Option<HeaderValue> {
    let authority = authority.as_str();
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    HeaderValue::from_str(host).ok()
}

fn remove_hop_by_hop(headers: &mut HeaderMap) {
    let named_by_connection: Vec<HeaderName> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();
    for name in named_by_connection.iter().chain(&HOP_BY_HOP) {
        headers.remove(name);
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
