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

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Clone)]
pub(crate) struct OriginConnector {
    http: HttpConnector,
    /// Falta si no se intercepta HTTPS: entonces ninguna petición llega con `https://`.
    tls: Option<TlsConnector>,
    connect_timeout: Duration,
    write_timeout: Duration,
    /// Conexión ya abierta que se usa la próxima vez, en lugar de abrir otra.
    open: Arc<Mutex<Option<TcpStream>>>,
}

impl OriginConnector {
    pub(crate) fn new(
        connect_timeout: Duration,
        write_timeout: Duration,
        tls: Option<Arc<ClientConfig>>,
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
        }
    }

    /// Un conector aparte que empieza por usar `stream`. Quien lo reciba solo puede hablar con ese
    /// origen.
    pub(crate) fn starting_with(&self, stream: TcpStream) -> Self {
        Self {
            open: Arc::new(Mutex::new(Some(stream))),
            ..self.clone()
        }
    }

    /// Conexión TCP sin más, para los túneles que no se interceptan.
    pub(crate) async fn dial(&self, uri: Uri) -> Result<TcpStream, BoxError> {
        let open = self
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match open {
            Some(stream) => Ok(stream),
            None => Ok(self.http.clone().call(uri).await?.into_inner()),
        }
    }

    async fn connect(self, uri: Uri) -> Result<TokioIo<Box<dyn OriginStream>>, BoxError> {
        let https = uri.scheme() == Some(&Scheme::HTTPS);
        let host = uri.host().unwrap_or_default().trim_matches(['[', ']']);
        let server_name = ServerName::try_from(host.to_owned());
        let stream = Guarded {
            inner: self.dial(uri).await?,
            write_timeout: self.write_timeout,
            stalled: None,
        };
        if !https {
            return Ok(TokioIo::new(Box::new(stream)));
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
        Ok(TokioIo::new(Box::new(stream)))
    }
}

impl Service<Uri> for OriginConnector {
    type Response = TokioIo<Box<dyn OriginStream>>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.http.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        Box::pin(self.clone().connect(uri))
    }
}

/// Conexión con el origen, con o sin TLS.
pub(crate) trait OriginStream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> OriginStream for T {}

impl Connection for Box<dyn OriginStream> {
    fn connected(&self) -> Connected {
        Connected::new()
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
