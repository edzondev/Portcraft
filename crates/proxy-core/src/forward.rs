//! Reenvío de una petición HTTP/1.1 en claro a su servidor de origen.

use std::{convert::Infallible, error::Error, iter};

use http_body_util::{Either, Full};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, Version,
    body::{Bytes, Incoming},
    header::{
        CONNECTION, CONTENT_TYPE, HOST, HeaderName, HeaderValue, PROXY_AUTHORIZATION, TE, UPGRADE,
    },
    http::uri::Scheme,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};

pub(crate) type OriginClient = Client<HttpConnector, Incoming>;
type Body = Either<Incoming, Full<Bytes>>;

/// Cabeceras que solo valen para la conexión entre el cliente y el proxy (RFC 9110 §7.6.1).
/// Falta `Transfer-Encoding` a propósito: hyper la necesita para volver a codificar el cuerpo.
const HOP_BY_HOP: [HeaderName; 6] = [
    CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    PROXY_AUTHORIZATION,
    TE,
    UPGRADE,
];

pub(crate) fn origin_client() -> OriginClient {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    Client::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .http1_preserve_header_case(true)
        .build(connector)
}

/// Los fallos se devuelven al cliente como respuesta: su conexión sigue siendo válida.
pub(crate) async fn forward(
    client: OriginClient,
    mut request: Request<Incoming>,
) -> Result<Response<Body>, Infallible> {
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

    remove_hop_by_hop(request.headers_mut());
    // La URL manda sobre el `Host` que envíe el cliente (RFC 9112 §3.2.2).
    request.headers_mut().insert(HOST, host);
    *request.version_mut() = Version::HTTP_11;

    match client.request(request).await {
        Ok(mut response) => {
            remove_hop_by_hop(response.headers_mut());
            *response.version_mut() = Version::HTTP_11;
            Ok(response.map(Either::Left))
        }
        Err(error) => Ok(error_response(
            StatusCode::BAD_GATEWAY,
            &format!(
                "Portcraft no pudo obtener la respuesta del origen: {}",
                error_chain(&error)
            ),
        )),
    }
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

fn error_response(status: StatusCode, message: &str) -> Response<Body> {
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

/// El motivo útil (conexión rechazada, DNS…) está en las causas, no en el error exterior.
fn error_chain(error: &dyn Error) -> String {
    iter::successors(Some(error), |error| (*error).source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}
