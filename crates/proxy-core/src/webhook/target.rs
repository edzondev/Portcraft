//! Destino local al que se reenvían los webhooks.

use std::{
    error::Error,
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::Pin,
    str::FromStr,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::future::select_ok;
use hyper::{
    Request, Response, StatusCode, Version,
    body::{Bytes, Incoming},
    client::conn::http1,
    header::{CONNECTION, CONTENT_LENGTH, EXPECT, HOST, HeaderValue, TRANSFER_ENCODING},
    http::{
        request,
        uri::{Authority, PathAndQuery, Uri},
    },
};
use hyper_util::rt::TokioIo;
use tokio::{
    net::TcpStream,
    select,
    task::JoinSet,
    time::{Sleep, sleep},
};

use crate::{error_chain, forward::remove_hop_by_hop, replay::Chunks};

/// Ventaja que se da a la primera dirección de `localhost`. Si alguien escucha en ella, conectar es
/// inmediato.
const HEAD_START: Duration = Duration::from_millis(50);

/// Servidor de este equipo que recibe los webhooks, por ejemplo `localhost:3000/api/webhooks`.
///
/// Se crea con [`str::parse`], que solo admite `http://` (se puede omitir) y `localhost` o una IP
/// loopback. La dirección se decide ahí, sin DNS: `localhost` es siempre `::1` o `127.0.0.1`, diga lo
/// que diga la configuración del sistema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebhookTarget {
    /// Por orden de preferencia: nunca está vacío y todas son loopback.
    addrs: Vec<SocketAddr>,
    /// Como lo escribió el usuario. Es también el `Host` que recibe el destino.
    authority: Authority,
    path: String,
}

/// Por qué un texto no vale como [`WebhookTarget`]. Se puede mostrar al usuario, y no contiene lo que
/// escribió.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidWebhookTarget(&'static str);

impl fmt::Display for InvalidWebhookTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "el destino de los webhooks no es válido: {}", self.0)
    }
}

impl Error for InvalidWebhookTarget {}

impl FromStr for WebhookTarget {
    type Err = InvalidWebhookTarget;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const MISSPELLED: InvalidWebhookTarget =
            InvalidWebhookTarget("tiene que ser como localhost:3000/api/webhooks");
        let text = text.trim();
        // `Uri` descarta el fragmento sin avisar.
        if text.contains(['?', '#']) {
            return Err(InvalidWebhookTarget(
                "no puede llevar «?» ni «#»; los parámetros son los de cada petición",
            ));
        }
        let url = match text.contains("://") {
            true => text.to_owned(),
            false => format!("http://{text}"),
        };
        let uri: Uri = url.parse().map_err(|_| MISSPELLED)?;
        if uri.scheme_str() != Some("http") {
            return Err(InvalidWebhookTarget("solo puede ser http://"));
        }
        let authority = uri.authority().ok_or(MISSPELLED)?;
        if authority.as_str().contains('@') {
            return Err(InvalidWebhookTarget("no puede llevar usuario"));
        }
        let port = match authority.port_u16() {
            // Un puerto que no se entiende se tomaría por el 80, y los webhooks irían a otro servidor.
            None if authority.as_str() == authority.host() => 80,
            None | Some(0) => {
                return Err(InvalidWebhookTarget(
                    "el puerto no es un número de 1 a 65535",
                ));
            }
            Some(port) => port,
        };
        let host = authority.host();
        let ips = if host.eq_ignore_ascii_case("localhost") {
            // Los navegadores también prueban antes IPv6.
            vec![
                IpAddr::from(Ipv6Addr::LOCALHOST),
                Ipv4Addr::LOCALHOST.into(),
            ]
        } else {
            let ip = host.trim_matches(['[', ']']).parse().ok();
            ip.filter(IpAddr::is_loopback)
                .map(|ip| vec![ip])
                .ok_or(InvalidWebhookTarget(
                    "tiene que ser un servidor de este equipo: localhost, 127.0.0.1 o [::1]",
                ))?
        };
        Ok(Self {
            addrs: ips
                .into_iter()
                .map(|ip| SocketAddr::new(ip, port))
                .collect(),
            authority: authority.clone(),
            path: uri.path().to_owned(),
        })
    }
}

/// La URL completa.
impl fmt::Display for WebhookTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "http://{}{}", self.authority, self.path)
    }
}

/// Por qué no hay respuesta del destino, con el status que recibe el remitente. No contiene la ruta ni
/// nada de la petición: el remitente está fuera de este equipo.
#[derive(Debug)]
pub(super) struct Undelivered {
    pub(super) status: StatusCode,
    pub(super) reason: String,
}

/// Conexión de la que se está recibiendo una respuesta. Al soltarla se cierra.
#[derive(Debug)]
pub(super) struct Delivery {
    /// La tarea que lee y escribe en ella. No basta con soltar la respuesta: hyper seguiría intentando
    /// enviar una petición que el destino no lee.
    _connection: JoinSet<()>,
    deadline: Pin<Box<Sleep>>,
    limit: Duration,
}

impl Delivery {
    /// Termina, con el motivo, si el destino agota el plazo antes de acabar su respuesta.
    pub(super) fn poll_expired(&mut self, cx: &mut Context<'_>) -> Poll<String> {
        let limit = self.limit;
        self.deadline
            .as_mut()
            .poll(cx)
            .map(|()| format!("la respuesta del destino no terminó en {limit:?}"))
    }
}

impl WebhookTarget {
    pub(super) fn includes(&self, addr: &SocketAddr) -> bool {
        self.addrs.contains(addr)
    }

    /// Entrega un webhook y devuelve la respuesta en cuanto llegan sus cabeceras. No sigue
    /// redirecciones: llevarían a donde diga el destino.
    ///
    /// De la petición solo cambia lo que es de cada conexión, `Host` y la ruta. Los parámetros se
    /// conservan. No usa la conexión para otro webhook: el destino podría cerrarla justo al enviarlo, y
    /// no se sabría si lo recibió.
    pub(super) async fn deliver(
        &self,
        parts: request::Parts,
        body: Bytes,
        limit: Duration,
    ) -> Result<(Response<Incoming>, Delivery), Undelivered> {
        let request = self.address(parts, body)?;
        let authority = &self.authority;
        let bad_gateway = |reason| Undelivered {
            status: StatusCode::BAD_GATEWAY,
            reason,
        };
        let mut deadline = Box::pin(sleep(limit));
        let unreachable =
            |why: String| bad_gateway(format!("no se pudo conectar con {authority}{why}"));
        let stream = select! {
            stream = self.connect() => stream.map_err(|error| unreachable(format!(": {error}")))?,
            // No es un 504: el destino no ha recibido nada.
            () = &mut deadline => return Err(unreachable(format!(" en {limit:?}"))),
        };
        let failed = |error: hyper::Error| {
            bad_gateway(format!(
                "{authority} no contestó bien: {}",
                error_chain(&error)
            ))
        };
        let (mut sender, connection) = http1::Builder::new()
            .preserve_header_case(true)
            .handshake(TokioIo::new(stream))
            .await
            .map_err(failed)?;
        let mut task = JoinSet::new();
        // Si falla, lo dice también `sender` o el cuerpo de la respuesta.
        task.spawn(async { drop(connection.await) });
        let response = select! {
            response = sender.send_request(request) => response.map_err(failed)?,
            () = &mut deadline => return Err(Undelivered {
                status: StatusCode::GATEWAY_TIMEOUT,
                reason: format!("{authority} no contestó en {limit:?}"),
            }),
        };
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            return Err(bad_gateway(format!(
                "{authority} cambió de protocolo sin que nadie se lo pidiera"
            )));
        }
        let delivery = Delivery {
            _connection: task,
            deadline,
            limit,
        };
        Ok((response, delivery))
    }

    /// Deja la petición como la va a recibir el destino.
    fn address(
        &self,
        mut parts: request::Parts,
        body: Bytes,
    ) -> Result<Request<Chunks>, Undelivered> {
        let invalid = || Undelivered {
            status: StatusCode::BAD_REQUEST,
            reason: "los parámetros de la URL no son válidos".to_owned(),
        };
        let path = match parts.uri.query() {
            Some(query) => format!("{}?{query}", self.path),
            None => self.path.clone(),
        };
        parts.uri = path.parse::<PathAndQuery>().map_err(|_| invalid())?.into();
        parts.version = Version::HTTP_11;
        let headers = &mut parts.headers;
        remove_hop_by_hop(headers);
        // El cuerpo ya está aquí: no hay que esperar permiso para enviarlo.
        headers.remove(EXPECT);
        headers.insert(CONNECTION, HeaderValue::from_static("close"));
        let host = HeaderValue::from_str(self.authority.as_str()).map_err(|_| invalid())?;
        headers.insert(HOST, host);
        if body.is_empty() {
            // hyper quitaría el `chunked`, y hay servidores que exigen saber que está vacío.
            headers.remove(TRANSFER_ENCODING);
            headers.insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
        }
        Ok(Request::from_parts(parts, Chunks(body)))
    }

    /// Un servidor de desarrollo puede escuchar en una sola de las direcciones de `localhost`, y Windows
    /// tarda 2 segundos en rechazar una conexión con la otra. Por eso no espera a que falle la primera.
    async fn connect(&self) -> io::Result<TcpStream> {
        let mut delay = Duration::ZERO;
        let attempts = self.addrs.iter().map(|&addr| {
            let wait = delay;
            delay = delay.saturating_add(HEAD_START);
            Box::pin(async move {
                sleep(wait).await;
                TcpStream::connect(addr).await
            })
        });
        let (stream, _) = select_ok(attempts).await?;
        // Solo afecta a la latencia: si falla, la conexión sirve igual.
        let _ = stream.set_nodelay(true);
        Ok(stream)
    }
}
