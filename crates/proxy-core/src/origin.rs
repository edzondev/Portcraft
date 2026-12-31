//! Conexión con un origen que falla si este deja de leer.
//!
//! hyper no cierra una conexión hasta que termina de escribir lo pendiente. Sin este plazo, un
//! origen que no lee una subida la mantendría abierta aunque ya nadie espere la respuesta.

use std::{
    error::Error,
    io,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll, ready},
    time::Duration,
};

use hyper::{Uri, http::uri::Scheme};
use hyper_util::{
    client::legacy::connect::{Connected, Connection, HttpConnector},
    rt::TokioIo,
};
use rustls::{ClientConfig, pki_types::ServerName};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    time::{Sleep, sleep, timeout},
};
use tokio_rustls::TlsConnector;
use tower_service::Service;

use crate::capture::{CaptureStore, Link, Peer, Receiver};

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Clone)]
pub(crate) struct OriginConnector {
    http: HttpConnector,
    /// Falta si no se intercepta HTTPS: entonces ninguna petición llega con `https://`.
    tls: Option<TlsConnector>,
    connect_timeout: Duration,
    write_timeout: Duration,
    /// Conexión ya abierta que se usa la próxima vez, en lugar de abrir otra.
    open: Arc<Mutex<Option<Dialed>>>,
    /// Sabe qué receptores de webhooks están en marcha.
    captures: CaptureStore,
    purpose: Purpose,
}

/// Para quién se conecta.
#[derive(Clone, Debug)]
pub(crate) enum Purpose {
    Proxy,
    /// Una repetición. Si lleva un receptor de webhooks, no se envía nada a nadie más.
    Replay(Option<Receiver>),
}

/// Una conexión TCP recién abierta.
#[derive(Debug)]
pub(crate) struct Dialed {
    pub(crate) stream: TcpStream,
    /// Si es con un receptor de webhooks.
    to_receiver: Option<ToReceiver>,
}

/// Lo llevan las conexiones con un receptor de webhooks, sea cual sea el nombre del host. También si
/// empezó o se paró mientras se conectaba: quien ocupe después su puerto no debe recibir lo mismo.
///
/// Llevan además lo que comparten con él, salvo si no se sabe con quién son. Solo sirve para una petición,
/// así que estas conexiones no se reutilizan.
#[derive(Clone, Debug)]
pub(crate) struct ToReceiver(pub(crate) Option<Arc<Link>>);

impl OriginConnector {
    pub(crate) fn new(
        connect_timeout: Duration,
        write_timeout: Duration,
        tls: Option<Arc<ClientConfig>>,
        captures: CaptureStore,
        purpose: Purpose,
    ) -> Self {
        let mut http = HttpConnector::new();
        http.set_nodelay(true);
        http.set_connect_timeout(Some(connect_timeout));
        http.enforce_http(false);
        Self {
            http,
            tls: tls.map(TlsConnector::from),
            connect_timeout,
            write_timeout,
            open: Arc::default(),
            captures,
            purpose,
        }
    }

    /// Un conector aparte que empieza por usar `origin`. Quien lo reciba solo puede hablar con ese
    /// origen.
    pub(crate) fn starting_with(&self, origin: Dialed) -> Self {
        Self {
            open: Arc::new(Mutex::new(Some(origin))),
            ..self.clone()
        }
    }

    /// Conexión TCP sin más, para los túneles que no se interceptan.
    pub(crate) async fn dial(&self, uri: Uri) -> Result<Dialed, BoxError> {
        let open = self
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(open) = open {
            return Ok(open);
        }
        let before = self.captures.receivers();
        let stream = self.http.clone().call(uri).await?.into_inner();
        let to_receiver = match (&self.purpose, self.captures.peer(&stream, &before)) {
            (Purpose::Proxy | Purpose::Replay(None), Peer::Other) => None,
            (Purpose::Proxy, Peer::Receiver(receiver)) => {
                Some(ToReceiver(Some(receiver.announce(&stream, false)?)))
            }
            (Purpose::Proxy, Peer::Unsure) => Some(ToReceiver(None)),
            (Purpose::Replay(only), Peer::Receiver(receiver))
                if only.as_ref().is_none_or(|only| receiver.is(only)) =>
            {
                Some(ToReceiver(Some(receiver.announce(&stream, true)?)))
            }
            // Sin anunciarla, el receptor la guardaría como un webhook nuevo.
            (Purpose::Replay(None), _) => {
                return Err(
                    "un receptor de webhooks empezó o se detuvo mientras se conectaba, y no se envió"
                        .into(),
                );
            }
            (Purpose::Replay(Some(_)), _) => {
                return Err(
                    "el receptor de webhooks se detuvo antes de recibirla, y no se envió".into(),
                );
            }
        };
        Ok(Dialed {
            stream,
            to_receiver,
        })
    }

    async fn connect(self, uri: Uri) -> Result<OriginConnection, BoxError> {
        let https = uri.scheme() == Some(&Scheme::HTTPS);
        let host = uri.host().unwrap_or_default().trim_matches(['[', ']']);
        let server_name = ServerName::try_from(host.to_owned());
        let Dialed {
            stream,
            to_receiver,
        } = self.dial(uri).await?;
        let connection = |stream| {
            TokioIo::new(Origin {
                stream,
                to_receiver,
            })
        };
        let stream = Guarded {
            inner: stream,
            write_timeout: self.write_timeout,
            stalled: None,
        };
        if !https {
            return Ok(connection(Box::new(stream)));
        }
        let tls = self.tls.ok_or("no está configurada la salida por HTTPS")?;
        let stream = timeout(self.connect_timeout, tls.connect(server_name?, stream))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("el origen no completó el TLS en {:?}", self.connect_timeout),
                )
            })??;
        Ok(connection(Box::new(stream)))
    }
}

impl Service<Uri> for OriginConnector {
    type Response = OriginConnection;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.http.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        Box::pin(self.clone().connect(uri))
    }
}

type OriginConnection = TokioIo<Origin>;

/// Conexión con el origen, con o sin TLS.
pub(crate) struct Origin {
    stream: Box<dyn OriginStream>,
    to_receiver: Option<ToReceiver>,
}

trait OriginStream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> OriginStream for T {}

impl Connection for Origin {
    fn connected(&self) -> Connected {
        match &self.to_receiver {
            Some(to_receiver) => {
                let connected = Connected::new().extra(to_receiver.clone());
                // La siguiente petición encontraría el formato de la respuesta a esta.
                connected.poison();
                connected
            }
            None => Connected::new(),
        }
    }
}

impl AsyncWrite for Origin {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

impl AsyncRead for Origin {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

/// Va debajo del TLS: así el plazo también cubre lo que el TLS tenga pendiente de enviar.
struct Guarded {
    inner: TcpStream,
    write_timeout: Duration,
    /// Corre desde que el sistema no admite más datos hasta que vuelve a admitirlos.
    stalled: Option<Pin<Box<Sleep>>>,
}

impl Guarded {
    fn limit(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if written.is_ready() {
            self.stalled = None;
            return written;
        }
        let limit = self.write_timeout;
        let stalled = self.stalled.get_or_insert_with(|| Box::pin(sleep(limit)));
        ready!(stalled.as_mut().poll(cx));
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("el origen no leyó nada en {limit:?}"),
        )))
    }
}

impl AsyncWrite for Guarded {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.limit(cx, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.limit(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl AsyncRead for Guarded {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

#[cfg(test)]
mod tests {
    use std::{future::poll_fn, net::Ipv4Addr, pin::pin};

    use tokio::net::TcpListener;

    use super::*;
    use crate::CaptureConfig;

    #[tokio::test]
    async fn a_replay_is_not_sent_if_its_receiver_stops_while_connecting() {
        let captures = CaptureStore::open(CaptureConfig::default()).await.unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        for known in [true, false] {
            for stops in [true, false] {
                let receiving = captures.receiving(&[addr]);
                let only = known.then(|| receiving.receiver.clone());
                let limit = Duration::from_secs(5);
                let purpose = Purpose::Replay(only);
                let origin = OriginConnector::new(limit, limit, None, captures.clone(), purpose);
                let uri = format!("http://{addr}/").parse().unwrap();
                let mut dialing = pin!(origin.dial(uri));
                // Ya ha mirado qué receptores hay, pero no ha conectado.
                let waits = poll_fn(|cx| Poll::Ready(dialing.as_mut().poll(cx).is_pending())).await;
                assert!(waits);
                let running = (!stops).then_some(receiving);
                let dialed = dialing.await;
                assert_eq!(dialed.is_err(), stops, "{known}: {dialed:?}");
                if let Ok(dialed) = dialed {
                    let from = dialed.stream.local_addr().unwrap();
                    assert!(running.unwrap().receiver.link(from).is_some());
                }
            }
        }
    }
}
