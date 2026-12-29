//! Reenvío de una petición HTTP/1.1 en claro a su servidor de origen.

use std::{
    convert::Infallible,
    error::Error,
    io, iter,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll},
    time::Duration,
};

use http_body_util::{Either, Full};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Version,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
    header::{
        CONNECTION, CONTENT_TYPE, HOST, HeaderName, HeaderValue, PROXY_AUTHENTICATE,
        PROXY_AUTHORIZATION, TE, UPGRADE,
    },
    http::uri::Scheme,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};
use tokio::{
    select,
    time::{Instant, sleep},
};

use crate::{
    ProxyConfig,
    capture::{CaptureStore, Side, Tap},
    error_chain,
};

type ResponseBody = Either<Tap, Full<Bytes>>;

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
    client: Client<HttpConnector, Upload>,
    captures: CaptureStore,
    response_timeout: Duration,
}

impl Forwarder {
    pub(crate) fn new(config: &ProxyConfig, captures: CaptureStore) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(config.connect_timeout));
        Self {
            client: Client::builder(TokioExecutor::new())
                .pool_timer(TokioTimer::new())
                .http1_preserve_header_case(true)
                .build(connector),
            captures,
            response_timeout: config.response_timeout,
        }
    }

    /// Los fallos se devuelven al cliente como respuesta: su conexión sigue siendo válida.
    pub(crate) async fn forward(
        &self,
        mut request: Request<Incoming>,
    ) -> Result<Response<ResponseBody>, Infallible> {
        if request.method() == Method::CONNECT {
            return Ok(error_response(
                StatusCode::NOT_IMPLEMENTED,
                "Portcraft todavía no admite túneles CONNECT (HTTPS)",
            ));
        }
        let Some(host) = origin_host(&request) else {
            return Ok(error_response(
                StatusCode::BAD_REQUEST,
                "Portcraft es un proxy: la petición debe llevar una URL http:// completa",
            ));
        };

        let exchange = self.captures.begin(&request, &host);
        remove_hop_by_hop(request.headers_mut());
        // La URL manda sobre el `Host` que envíe el cliente (RFC 9112 §3.2.2).
        request.headers_mut().insert(HOST, host);
        *request.version_mut() = Version::HTTP_11;

        let wait = OriginWait::default();
        let request = request.map(|body| Upload {
            inner: Tap::new(body, Side::Request, Arc::clone(&exchange)),
            wait: wait.clone(),
        });
        let (status, reason) = select! {
            response = self.client.request(request) => match response {
                Ok(mut response) => {
                    exchange.respond(response.status(), response.headers());
                    remove_hop_by_hop(response.headers_mut());
                    *response.version_mut() = Version::HTTP_11;
                    return Ok(response.map(|body| {
                        Either::Left(Tap::new(body, Side::Response, exchange))
                    }));
                }
                Err(error) if timed_out(&error) => (StatusCode::GATEWAY_TIMEOUT, error_chain(&error)),
                Err(error) => (StatusCode::BAD_GATEWAY, error_chain(&error)),
            },
            () = wait.exceeds(self.response_timeout) => (
                StatusCode::GATEWAY_TIMEOUT,
                format!("sin respuesta en {:?}", self.response_timeout),
            ),
        };
        let response = error_response(
            status,
            &format!("Portcraft no pudo obtener la respuesta del origen: {reason}"),
        );
        exchange.respond(status, response.headers());
        exchange.finish(Err(reason));
        Ok(response)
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

fn origin_host(request: &Request<Incoming>) -> Option<HeaderValue> {
    let uri = request.uri();
    if uri.scheme() != Some(&Scheme::HTTP) {
        return None;
    }
    let authority = uri.authority()?.as_str();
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
