//! Destino local al que se reenvían los webhooks.

use std::{
    error::Error,
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    str::FromStr,
    time::Duration,
};

use futures_util::future::select_ok;
use hyper::http::uri::{Authority, Uri};
use tokio::{net::TcpStream, time::sleep};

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
        let host = authority.host();
        // `Authority` se conforma con que acabe en un puerto: admite `[::1]texto:3000`.
        let port = match authority.as_str().strip_prefix(host) {
            Some("") => Some(80),
            Some(rest) => rest.strip_prefix(':').and_then(port_number),
            None => None,
        };
        let port = port.ok_or(InvalidWebhookTarget(
            "detrás del host solo puede ir un puerto, de 1 a 65535",
        ))?;
        let ips = if host.eq_ignore_ascii_case("localhost") {
            // Los navegadores también prueban antes IPv6.
            vec![
                IpAddr::from(Ipv6Addr::LOCALHOST),
                Ipv4Addr::LOCALHOST.into(),
            ]
        } else {
            // Los corchetes son solo para IPv6.
            let v6 = host
                .strip_prefix('[')
                .and_then(|host| host.strip_suffix(']'));
            let ip = match v6 {
                Some(ip) => ip.parse().ok().map(IpAddr::V6),
                None => host.parse().ok().map(IpAddr::V4),
            };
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

fn port_number(digits: &str) -> Option<u16> {
    // `parse` admite un signo.
    let is_number = digits.bytes().all(|byte| byte.is_ascii_digit());
    digits.parse().ok().filter(|port| is_number && *port != 0)
}

/// La URL completa.
impl fmt::Display for WebhookTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "http://{}{}", self.authority, self.path)
    }
}

impl WebhookTarget {
    pub(super) fn authority(&self) -> &Authority {
        &self.authority
    }

    pub(super) fn path(&self) -> &str {
        &self.path
    }

    pub(super) fn includes(&self, addr: &SocketAddr) -> bool {
        self.addrs.contains(addr)
    }

    /// Un servidor de desarrollo puede escuchar en una sola de las direcciones de `localhost`, y Windows
    /// tarda 2 segundos en rechazar una conexión con la otra. Por eso no espera a que falle la primera.
    pub(super) async fn connect(&self) -> io::Result<TcpStream> {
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
