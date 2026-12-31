//! Contrato de Replay: volver a enviar una petición capturada.
//!
//! 1. La captura no guarda los secretos. Una petición que los llevara no se envía hasta que alguien
//!    los completa o los quita, y lo que complete no llega nunca al disco.
//! 2. Solo se envía al origen de la captura, salvo que se pida otro a propósito. Una redirección a
//!    otro origen no se sigue: se devuelve para que alguien la confirme, y sin credenciales.
//! 3. La respuesta se captura según llega, en un intercambio nuevo enlazado al original que, al
//!    terminar el replay, ya ha terminado también.
//! 4. Nada lo deja colgado: conectar, responder y cada parte del cuerpo tienen un plazo, y se puede
//!    parar en cualquier momento.
//!
//! El resto son casos límite: cuerpos que la captura no tiene, streams, orígenes que fallan y
//! peticiones que llegaron por HTTP/2.

use std::{
    convert::Infallible,
    fmt, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, Instant},
};

use base64::prelude::{BASE64_STANDARD, Engine};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Empty, Full, combinators::BoxBody};
use hyper::{
    Request, Response, Version,
    body::{Bytes, Frame, Incoming},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, CertificateAuthority, Direction, ExchangeId,
    ExchangeState, ExchangeSummary, Header, HttpsConfig, MessageKind, Protocol, Proxy, ProxyConfig,
    REDACTED, ReplayBody, ReplayConfig, ReplayError, ReplayRequest, Replayed, Scheme, StreamKind,
    replay,
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::{CryptoProvider, ring},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    select,
    sync::{mpsc, watch},
    time::{sleep, timeout},
};
use tokio_rustls::{TlsAcceptor, TlsConnector, client::TlsStream};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::derive_accept_key,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);
/// Lo bastante corto para no alargar los tests y lo bastante largo para una máquina cargada.
const SHORT: Duration = Duration::from_millis(400);
const KB: usize = 1024;

#[expect(
    deprecated,
    reason = "Portcraft usa ring a propósito: ver `src/tls.rs`"
)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

/// Certificado para `127.0.0.1` firmado por una CA propia, que se devuelve para confiar en ella.
fn origin_tls() -> (CertificateDer<'static>, TlsAcceptor) {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap().der().clone();
    let issuer = Issuer::new(ca_params, ca_key);
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    let config = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .unwrap();
    (ca, TlsAcceptor::from(Arc::new(config)))
}

type Body = BoxBody<Bytes, Infallible>;

fn full(body: impl Into<Bytes>) -> Body {
    Full::new(body.into()).boxed()
}

fn ok(body: impl Into<Bytes>) -> Response<Body> {
    Response::new(full(body))
}

fn redirect(status: u16, location: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        // `from_str` solo admite ASCII, y por la red puede llegar cualquier byte.
        .header("location", location.as_bytes())
        .body(full("aparta"))
        .unwrap()
}

/// Cuerpo sin longitud conocida que envía lo que llega por el canal, cuando llega.
struct Live(mpsc::UnboundedReceiver<&'static str>);

impl hyper::body::Body for Live {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let chunk = self.0.poll_recv(cx);
        chunk.map(|chunk| Some(Ok(Frame::data(Bytes::from(chunk?)))))
    }
}

/// Origen HTTP/1.1 que anota lo que recibe y contesta lo que diga el test.
struct Origin {
    addr: SocketAddr,
    seen: mpsc::UnboundedReceiver<Request<Bytes>>,
}

impl Origin {
    async fn start(
        answer: impl Fn(&Request<Bytes>) -> Response<Body> + Send + Sync + 'static,
    ) -> Self {
        Self::start_with(None, answer).await
    }

    async fn start_with(
        tls: Option<TlsAcceptor>,
        answer: impl Fn(&Request<Bytes>) -> Response<Body> + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind(LOOPBACK).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (sender, seen) = mpsc::unbounded_channel();
        let answer = Arc::new(answer);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let (tls, sender, answer) = (tls.clone(), sender.clone(), Arc::clone(&answer));
                tokio::spawn(async move {
                    match tls {
                        // Falla cuando el cliente rechaza el certificado, que es lo que se prueba.
                        Some(tls) => {
                            if let Ok(stream) = tls.accept(stream).await {
                                serve(stream, sender, answer).await;
                            }
                        }
                        None => serve(stream, sender, answer).await,
                    }
                });
            }
        });
        Self { addr, seen }
    }

    /// Siguiente petición que recibió.
    async fn next(&mut self) -> Request<Bytes> {
        timeout(LIMIT, self.seen.recv())
            .await
            .expect("la petición no llegó al origen")
            .unwrap()
    }

    fn assert_quiet(&mut self) {
        assert!(self.seen.try_recv().is_err(), "llegó otra petición");
    }
}

async fn serve<S, A>(stream: S, sender: mpsc::UnboundedSender<Request<Bytes>>, answer: Arc<A>)
where
    S: AsyncRead + AsyncWrite + Unpin,
    A: Fn(&Request<Bytes>) -> Response<Body>,
{
    let service = service_fn(|request: Request<Incoming>| {
        let (sender, answer) = (sender.clone(), Arc::clone(&answer));
        async move {
            let (parts, body) = request.into_parts();
            let request = Request::from_parts(parts, body.collect().await?.to_bytes());
            let response = answer(&request);
            let _ = sender.send(request);
            Ok::<_, hyper::Error>(response)
        }
    });
    let _ = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(stream), service)
        .await;
}

/// Un proxy con su captura, de la que salen las peticiones que se repiten.
struct Setup {
    proxy: Proxy,
    store: CaptureStore,
    directory: PathBuf,
    /// CA del proxy, en la que confían los clientes que llegan por HTTPS.
    root: CertificateDer<'static>,
    config: ReplayConfig,
}

impl Setup {
    async fn start(test: &str) -> Self {
        Self::start_with(test, None, |_| {}).await
    }

    async fn start_with(
        test: &str,
        origin_ca: Option<&CertificateDer<'_>>,
        adjust: impl FnOnce(&mut CaptureConfig),
    ) -> Self {
        let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("4b2_{test}"));
        let _ = fs::remove_dir_all(&directory);
        let mut capture = CaptureConfig {
            directory: directory.clone(),
            ..CaptureConfig::default()
        };
        adjust(&mut capture);
        let store = CaptureStore::open(capture).await.unwrap();
        let ca = CertificateAuthority::generate().unwrap();
        let root = CertificateDer::from(ca.certificate_der().to_vec());
        let mut https = HttpsConfig::new(ca);
        https.extra_origin_roots = origin_ca.iter().map(|ca| ca.to_vec()).collect();
        let config = ReplayConfig {
            extra_origin_roots: https.extra_origin_roots.clone(),
            ..ReplayConfig::default()
        };
        let proxy = Proxy::start_with(
            LOOPBACK.parse().unwrap(),
            ProxyConfig {
                https: origin_ca.is_some().then_some(https),
                ..ProxyConfig::default()
            },
            store.clone(),
        )
        .await
        .unwrap();
        Self {
            proxy,
            store,
            directory,
            root,
            config,
        }
    }

    /// Envía por el proxy una petición, con su `\r\n` tras cada cabecera, y la deja capturada.
    async fn capture(&self, head: &str, body: impl AsRef<[u8]>) -> ExchangeId {
        let stream = TcpStream::connect(self.proxy.local_addr()).await.unwrap();
        self.capture_on(stream, head, body.as_ref()).await
    }

    async fn capture_on(
        &self,
        mut client: impl AsyncRead + AsyncWrite + Unpin,
        head: &str,
        body: &[u8],
    ) -> ExchangeId {
        let head = format!(
            "{head}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut response = Vec::new();
        // El proxy no siempre se despide del TLS, así que el resultado da igual.
        let _ = timeout(LIMIT, client.read_to_end(&mut response))
            .await
            .expect("el proxy no cerró la conexión");
        assert!(response.starts_with(b"HTTP/1.1 "), "{response:?}");
        self.finished(self.last()).await.id
    }

    /// Túnel con el TLS que intercepta el proxy.
    async fn tunnel(&self, origin: SocketAddr, alpn: &str) -> TlsStream<TcpStream> {
        let mut stream = TcpStream::connect(self.proxy.local_addr()).await.unwrap();
        let request = format!("CONNECT {origin} HTTP/1.1\r\nHost: {origin}\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut stream).await;
        assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
        let mut roots = RootCertStore::empty();
        roots.add(self.root.clone()).unwrap();
        let mut config = ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![alpn.as_bytes().to_vec()];
        let name = ServerName::try_from("127.0.0.1").unwrap();
        let handshake = TlsConnector::from(Arc::new(config)).connect(name, stream);
        timeout(LIMIT, handshake).await.unwrap().unwrap()
    }

    /// Captura un `GET /` a este origen.
    async fn capture_get(&self, origin: SocketAddr) -> ExchangeId {
        let head = format!("GET http://{origin}/ HTTP/1.1\r\nHost: {origin}\r\n");
        self.capture(&head, "").await
    }

    async fn draft(&self, id: ExchangeId) -> ReplayRequest {
        let draft = ReplayRequest::new(&self.store, id).await;
        draft.expect("el intercambio ya no está")
    }

    /// La repetición de una petición, dirigida a otro origen.
    async fn draft_to(&self, id: ExchangeId, url: String) -> ReplayRequest {
        changed(&self.draft(id).await, |request| {
            request.url = url;
            request.any_host = true;
        })
    }

    /// Envía un replay que nadie para.
    async fn replay(&self, request: ReplayRequest) -> Result<Replayed, ReplayError> {
        let (_running, stopping) = watch::channel(());
        timeout(LIMIT, replay(&self.store, &self.config, request, stopping))
            .await
            .expect("el replay no terminó")
    }

    /// Cómo quedó el intercambio de un replay que ya ha terminado.
    fn outcome(&self, replayed: &Replayed) -> ExchangeSummary {
        let summary = self.store.get_summary(replayed.exchange).unwrap();
        assert_ne!(summary.state, ExchangeState::InProgress);
        summary
    }

    /// Envía un replay que tiene que salir y devuelve cómo quedó su intercambio.
    async fn replayed(&self, request: ReplayRequest) -> ExchangeSummary {
        let replayed = self.replay(request).await.unwrap();
        assert!(replayed.redirect.is_none());
        self.outcome(&replayed)
    }

    fn last(&self) -> ExchangeId {
        self.store
            .list_summaries()
            .pop()
            .expect("no hay capturas")
            .id
    }

    async fn finished(&self, id: ExchangeId) -> ExchangeSummary {
        self.until(id, |summary| summary.state != ExchangeState::InProgress)
            .await
    }

    async fn until(
        &self,
        id: ExchangeId,
        done: impl Fn(&ExchangeSummary) -> bool,
    ) -> ExchangeSummary {
        timeout(LIMIT, async {
            loop {
                let summary = self.store.get_summary(id).unwrap();
                if done(&summary) {
                    return summary;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("el intercambio no cambió")
    }

    /// Espera a que empiece el intercambio número `count`.
    async fn started(&self, count: usize) -> ExchangeId {
        timeout(LIMIT, async {
            while self.store.list_summaries().len() < count {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("el replay no empezó");
        self.last()
    }
}

/// Lee byte a byte para no llevarse nada de lo que venga detrás.
async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> String {
    let mut head = Vec::new();
    timeout(LIMIT, async {
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.expect("se cortó la conexión"));
        }
    })
    .await
    .expect("no llegó la cabecera");
    String::from_utf8(head).unwrap()
}

fn value<'a>(headers: &'a [Header], name: &str) -> Option<&'a str> {
    let header = headers.iter().find(|header| header.name == name)?;
    Some(&header.value)
}

fn changed(request: &ReplayRequest, change: impl FnOnce(&mut ReplayRequest)) -> ReplayRequest {
    let mut request = request.clone();
    change(&mut request);
    request
}

fn set(request: &mut ReplayRequest, name: &str, value: &str) {
    let mut headers = request.headers.iter_mut();
    let header = headers.find(|header| header.name == name).unwrap();
    header.value = value.to_owned();
}

fn text(request: &ReplayRequest) -> &str {
    match &request.body {
        ReplayBody::Text(text) => text,
        ReplayBody::Binary(_) => panic!("es binario"),
        ReplayBody::Unavailable { size } => panic!("no está en la captura: {size} bytes"),
    }
}

fn reason(summary: &ExchangeSummary) -> &str {
    match &summary.state {
        ExchangeState::Failed(reason) => reason,
        state => panic!("{state:?}"),
    }
}

const SECRET_BODY: &str = r#"{"user":"ana","password":"secreto-cuerpo","token":1234567}"#;

/// Captura una petición con un secreto en cada sitio donde los tapa.
async fn capture_with_secrets(setup: &Setup, origin: impl fmt::Display) -> ExchangeId {
    let head = format!(
        "POST http://{origin}/pedidos?page=2&access_token=secreto-url HTTP/1.1\r\n\
         Host: {origin}\r\nAuthorization: Bearer secreto-cabecera\r\nCookie: sid=secreto-cookie\r\n\
         X-Normal: 1\r\nContent-Type: application/json\r\n"
    );
    setup.capture(&head, SECRET_BODY).await
}

/// Completa con sus valores una petición de [`capture_with_secrets`].
fn complete(request: &mut ReplayRequest) {
    request.url = request.url.replace(REDACTED, "secreto-url");
    set(request, "authorization", "Bearer secreto-cabecera");
    set(request, "cookie", "sid=secreto-cookie");
    request.body = ReplayBody::Text(SECRET_BODY.to_owned());
}

#[tokio::test]
async fn hidden_values_are_marked_and_never_sent() {
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("hidden").await;
    let id = capture_with_secrets(&setup, origin.addr).await;
    origin.next().await;

    let draft = setup.draft(id).await;
    assert_eq!(draft.method(), "POST");
    assert_eq!(draft.original(), id);
    let url = format!("http://{}/pedidos?page=2&access_token=", origin.addr);
    assert_eq!(draft.url, format!("{url}{REDACTED}"));
    assert_eq!(value(&draft.headers, "authorization"), Some(REDACTED));
    assert_eq!(value(&draft.headers, "cookie"), Some(REDACTED));
    assert_eq!(value(&draft.headers, "x-normal"), Some("1"));
    // Los asteriscos de la captura tampoco son un valor real.
    assert_eq!(
        text(&draft),
        format!(r#"{{"user":"ana","password":"{REDACTED}","token":{REDACTED}}}"#)
    );
    // Lo que se calcula al enviar o es de cada conexión no se enseña.
    for name in ["host", "connection", "content-length"] {
        assert_eq!(value(&draft.headers, name), None, "{name}");
    }

    for missing in 0..4 {
        let mut request = draft.clone();
        complete(&mut request);
        match missing {
            0 => request.url = draft.url.clone(),
            1 => set(&mut request, "authorization", &format!("Bearer {REDACTED}")),
            2 => set(&mut request, "cookie", REDACTED),
            _ => request.body = ReplayBody::Text(text(&draft).to_owned()),
        }
        // Ni los mensajes ni lo que alguien imprima al depurar enseñan lo que ya se completó.
        assert!(!format!("{request:?}").contains("secreto"), "{request:?}");
        // El formulario lo sabe sin tener que enviarla.
        let known = request.check().unwrap_err().to_string();
        let error = setup.replay(request).await.unwrap_err();
        assert_eq!(known, error.to_string());
        assert!(matches!(error, ReplayError::Incomplete(_)), "{error:?}");
        assert!(!format!("{error} {error:?}").contains("secreto"), "{error}");
    }
    assert_eq!(setup.store.list_summaries().len(), 1);
    origin.assert_quiet();
}

#[tokio::test]
async fn completed_values_reach_the_origin_and_are_hidden_again_in_the_capture() {
    let mut origin = Origin::start(|_| ok("hecho")).await;
    let setup = Setup::start("completed").await;
    let id = capture_with_secrets(&setup, origin.addr).await;
    let sent = origin.next().await;
    let mut request = setup.draft(id).await;
    complete(&mut request);
    let summary = setup.replayed(request).await;

    let seen = origin.next().await;
    assert_eq!(seen.method(), sent.method());
    assert_eq!(seen.uri(), "/pedidos?page=2&access_token=secreto-url");
    assert_eq!(seen.headers(), sent.headers());
    assert_eq!(seen.body(), SECRET_BODY);

    assert_eq!(summary.replay_of, Some(id));
    assert_eq!(setup.store.get_summary(id).unwrap().replay_of, None);
    assert_ne!(summary.id, id);
    assert_eq!(
        (summary.method.as_str(), summary.status, &summary.state),
        ("POST", Some(200), &ExchangeState::Completed)
    );
    assert_eq!(summary.host, origin.addr.to_string());
    assert_eq!(
        summary.path,
        format!("/pedidos?page=2&access_token={REDACTED}")
    );
    let detail = setup.store.get_detail(summary.id).unwrap();
    assert_eq!(
        value(&detail.request_headers, "authorization"),
        Some(REDACTED)
    );
    assert_eq!(value(&detail.request_headers, "cookie"), Some(REDACTED));
    assert_eq!(
        detail.request_body.preview(),
        br#"{"user":"ana","password":"**************","token":*******}"#
    );
    assert_eq!(detail.response_body.preview(), b"hecho");

    // Repetir la repetición los pide otra vez.
    let again = setup.draft(summary.id).await;
    assert_eq!(again.original(), summary.id);
    let error = setup.replay(again).await.unwrap_err();
    assert!(matches!(error, ReplayError::Incomplete(_)), "{error:?}");
    origin.assert_quiet();
}

#[tokio::test]
async fn hidden_values_can_be_removed_instead() {
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("removed").await;
    let id = capture_with_secrets(&setup, origin.addr).await;
    origin.next().await;
    let mut request = setup.draft(id).await;
    request.url = request
        .url
        .replace(&format!("&access_token={REDACTED}"), "");
    request
        .headers
        .retain(|header| !header.value.contains(REDACTED));
    request.body = ReplayBody::Text(r#"{"user":"ana"}"#.to_owned());
    setup.replayed(request).await;

    let seen = origin.next().await;
    assert_eq!(seen.uri(), "/pedidos?page=2");
    assert!(!seen.headers().contains_key("authorization"));
    assert!(!seen.headers().contains_key("cookie"));
    assert_eq!(seen.headers()["content-length"], "14");
    assert_eq!(seen.body(), r#"{"user":"ana"}"#);
}

/// Bytes de todo lo que la captura ha escrito en su carpeta.
fn written(directory: &Path) -> Vec<u8> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        // El tercer archivo de SQLite solo lleva el índice del `-wal`, y está bloqueado.
        .filter(|path| !path.to_string_lossy().ends_with("-shm"))
        .flat_map(|path| fs::read(path).unwrap())
        .collect()
}

fn contains(data: &[u8], text: &str) -> bool {
    data.windows(text.len()).any(|part| part == text.as_bytes())
}

/// El origen puede devolver el secreto donde la captura no lo reconoce, y los cuerpos largos van a
/// una base de datos.
#[tokio::test]
async fn completed_values_never_reach_the_disk() {
    let origin = Origin::start(|request| ok(request.body().clone())).await;
    let setup = Setup::start("disk").await;
    let long = |value: &str| value.repeat(100 * KB / value.len());
    let head = format!(
        "POST http://{0}/ HTTP/1.1\r\nHost: {0}\r\nAuthorization: a\r\n",
        origin.addr
    );
    let id = setup.capture(&head, long("del-original")).await;
    let mut request = setup.draft(id).await;
    set(&mut request, "authorization", "a");
    request.body = ReplayBody::Text(long("lo-que-completa-el-usuario"));
    let summary = setup.replayed(request).await;

    // La captura los tiene enteros: solo cambia dónde.
    let detail = setup.store.get_detail(summary.id).unwrap();
    for body in [&detail.request_body, &detail.response_body] {
        let copy = body.read(0, usize::MAX).await.unwrap();
        assert!(copy == long("lo-que-completa-el-usuario").as_bytes());
    }

    // Leer un cuerpo guardado espera a lo que esté por escribir.
    let original = setup.store.get_detail(id).unwrap().response_body;
    original.read(0, usize::MAX).await.unwrap();
    let written = written(&setup.directory);
    assert!(contains(&written, "del-original"), "no se mira donde toca");
    assert!(!contains(&written, "lo-que-completa-el-usuario"));
}

#[tokio::test]
async fn the_destination_is_limited_to_the_captured_origin() {
    let mut origin = Origin::start(|_| ok("")).await;
    let mut other = Origin::start(|_| ok("otro")).await;
    let setup = Setup::start("host").await;
    let id = setup.capture_get(origin.addr).await;
    origin.next().await;
    let draft = setup.draft(id).await;
    assert!(!draft.any_host);

    let port = origin.addr.port();
    for (url, host) in [
        (format!("http://{}/", other.addr), other.addr.to_string()),
        (
            format!("http://localhost:{port}/"),
            format!("localhost:{port}"),
        ),
        (
            format!("https://{}/", origin.addr),
            format!("https://{}", origin.addr),
        ),
    ] {
        let request = changed(&draft, |request| request.url = url);
        assert!(request.other_origin().unwrap().ends_with(&host));
        let error = setup.replay(request).await.unwrap_err();
        let ReplayError::OtherHost(destination) = &error else {
            panic!("{error:?}");
        };
        assert!(destination.ends_with(&host), "{destination}");
    }
    assert_eq!(setup.store.list_summaries().len(), 1);
    origin.assert_quiet();
    other.assert_quiet();

    // Otra ruta del mismo origen no es otro destino.
    let request = changed(&draft, |request| request.url += "otra?x=1");
    assert_eq!(request.other_origin(), None);
    let summary = setup.replayed(request).await;
    assert_eq!(summary.path, "/otra?x=1");
    assert_eq!(origin.next().await.uri(), "/otra?x=1");

    let request = setup.draft_to(id, format!("http://{}/", other.addr)).await;
    let summary = setup.replayed(request).await;
    assert_eq!(summary.host, other.addr.to_string());
    assert_eq!(summary.replay_of, Some(id));
    assert_eq!(other.next().await.headers()["host"], other.addr.to_string());
}

#[tokio::test]
async fn what_is_not_a_valid_request_is_explained_and_not_sent() {
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("invalid").await;
    let id = setup.capture_get(origin.addr).await;
    origin.next().await;
    let draft = setup.draft(id).await;
    let header = |name: &str, value: &str| Header {
        name: name.to_owned(),
        value: value.to_owned(),
    };
    let urls = [
        String::new(),
        "/solo/la/ruta".to_owned(),
        format!("ftp://{}/", origin.addr),
        format!("http://ana:clave@{}/", origin.addr),
        "http://127.0.0.1:99999/".to_owned(),
        format!("http://{}/con espacios", origin.addr),
    ];
    let headers = [
        header("con espacios", "1"),
        header("x-salto", "1\r\nx-inyectada: 1"),
        // Bytes que la captura no conserva: no se sabe cuáles eran.
        header("x-latin1", "caf\u{fffd}"),
    ];
    let mut invalid = Vec::new();
    for url in urls {
        invalid.push(setup.draft_to(id, url).await);
    }
    for header in headers {
        invalid.push(changed(&draft, |request| request.headers.push(header)));
    }
    for request in invalid {
        let shown = (request.url.clone(), request.headers.clone());
        let error = setup.replay(request).await.unwrap_err();
        assert!(
            matches!(error, ReplayError::Invalid(_)),
            "{shown:?}: {error:?}"
        );
        assert!(!error.to_string().contains("clave"), "{error}");
    }
    assert_eq!(setup.store.list_summaries().len(), 1);
    origin.assert_quiet();
}

/// Un `HeaderMap` lleno hace panic al añadirle otra, y al enviar se añaden varias. El formulario
/// comprueba la petición con cada tecla.
#[tokio::test]
async fn too_many_headers_are_explained_and_not_sent() {
    /// Las que caben en un `HeaderMap`.
    const FULL: usize = 24_576;
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("many_headers").await;
    let get = setup.capture_get(origin.addr).await;
    let head = format!("POST http://{0}/ HTTP/1.1\r\nHost: {0}\r\n", origin.addr);
    let post = setup.capture(&head, "").await;
    for _ in 0..2 {
        origin.next().await;
    }
    let get = setup.draft(get).await;
    let websocket = changed(&get, |request| {
        request.url = format!("ws://{}/", origin.addr)
    });
    let with = |request: &ReplayRequest, count| {
        changed(request, |request| {
            request.headers = (0..count)
                .map(|index| Header {
                    name: format!("x-{index}"),
                    value: "1".to_owned(),
                })
                .collect();
        })
    };
    // Cada una añade unas cuantas: `host`, `content-length` o las de un WebSocket.
    for draft in [get.clone(), setup.draft(post).await, websocket] {
        for count in [FULL + 1, FULL, FULL - 1, FULL - 2, 1001] {
            let request = with(&draft, count);
            let error = request.check().unwrap_err();
            assert!(matches!(error, ReplayError::Invalid(_)), "{error:?}");
            assert_eq!(setup.replay(request).await.unwrap_err(), error);
        }
        assert_eq!(with(&draft, 1000).check(), Ok(()));
    }
    assert_eq!(setup.store.list_summaries().len(), 2);

    // Son más de las que admite el origen, que es quien tiene que decirlo.
    let summary = setup.replayed(with(&get, 1000)).await;
    assert_eq!(summary.status, Some(431));
    origin.assert_quiet();
}

#[tokio::test]
async fn redirects_within_the_origin_are_followed() {
    let mut origin = Origin::start(|request| match request.uri().path() {
        "/entrar" => redirect(302, "/inicio?x=1"),
        "/mover" => redirect(307, "guardar"),
        // Como lo envían muchos servidores, sin codificar.
        "/buscar" => redirect(302, "/año?q=ñ"),
        _ => ok("dentro"),
    })
    .await;
    let setup = Setup::start("redirects").await;
    for (path, next, method, body) in [
        ("/entrar", "/inicio?x=1", "GET", ""),
        ("/mover", "/guardar", "POST", "datos"),
        ("/buscar", "/a%C3%B1o?q=%C3%B1", "GET", ""),
    ] {
        let head = format!(
            "POST http://{0}{path} HTTP/1.1\r\nHost: {0}\r\nAuthorization: a\r\n\
             Content-Type: text/plain\r\n",
            origin.addr
        );
        let id = setup.capture(&head, "datos").await;
        origin.next().await;
        let mut request = setup.draft(id).await;
        set(&mut request, "authorization", "a");
        let before = setup.store.list_summaries().len();
        let first = setup.replayed(request).await;

        assert_eq!(origin.next().await.uri(), path);
        let seen = origin.next().await;
        assert_eq!(
            (seen.uri().to_string().as_str(), seen.method().as_str()),
            (next, method)
        );
        assert_eq!(seen.body(), body);
        assert_eq!(seen.headers()["authorization"], "a");
        assert_eq!(
            seen.headers().contains_key("content-type"),
            !body.is_empty()
        );

        // El que se compara con el original es el que repite su petición.
        assert_eq!((first.path.as_str(), first.replay_of), (path, Some(id)));
        let all = setup.store.list_summaries();
        assert_eq!(all.len(), before + 2);
        let last = setup.finished(all[before + 1].id).await;
        assert_eq!((last.path.as_str(), last.replay_of), (next, Some(id)));
        assert_eq!(last.status, Some(200));
    }
}

#[tokio::test]
async fn a_redirect_to_another_origin_waits_for_confirmation() {
    let mut other = Origin::start(|_| ok("otro")).await;
    let location = format!("http://{}/cobro?x=1", other.addr);
    let target = location.clone();
    let mut origin = Origin::start(move |_| redirect(307, &target)).await;
    let setup = Setup::start("other_redirect").await;
    let id = capture_with_secrets(&setup, origin.addr).await;
    let mut request = setup.draft(id).await;
    complete(&mut request);
    let replayed = setup.replay(request).await.unwrap();
    for _ in 0..2 {
        origin.next().await;
    }
    assert_eq!(setup.outcome(&replayed).status, Some(307));

    let next = replayed.redirect.expect("no avisó de la redirección");
    assert_eq!(
        (next.url.as_str(), next.original()),
        (location.as_str(), id)
    );
    // Las credenciales eran para el otro origen.
    assert_eq!(value(&next.headers, "authorization"), None);
    assert_eq!(value(&next.headers, "cookie"), None);
    assert_eq!(value(&next.headers, "host"), None);
    assert_eq!(value(&next.headers, "x-normal"), Some("1"));
    let error = setup.replay(next.clone()).await.unwrap_err();
    assert!(matches!(error, ReplayError::OtherHost(_)), "{error:?}");
    other.assert_quiet();

    let confirmed = changed(&next, |request| request.any_host = true);
    let summary = setup.replayed(confirmed).await;
    assert_eq!((summary.status, summary.replay_of), (Some(200), Some(id)));
    let seen = other.next().await;
    assert_eq!(seen.headers()["host"], other.addr.to_string());
    assert!(!seen.headers().contains_key("authorization"));
    assert!(!seen.headers().contains_key("cookie"));
    origin.assert_quiet();
}

/// Confirmar un destino no confirma los siguientes, ni siquiera si es el de la captura: lo que se
/// completó para uno puede ser un secreto para el otro.
#[tokio::test]
async fn every_change_of_origin_waits_for_confirmation() {
    let mut origin = Origin::start(|_| ok("")).await;
    let back = format!("http://{}/vuelta", origin.addr);
    let target = back.clone();
    let mut other = Origin::start(move |request| match request.uri().path() {
        "/" => redirect(307, "/dentro"),
        _ => redirect(307, &target),
    })
    .await;
    let setup = Setup::start("back").await;
    let id = capture_with_secrets(&setup, origin.addr).await;
    origin.next().await;
    let mut request = setup.draft(id).await;
    complete(&mut request);
    request.url = format!("http://{}/", other.addr);
    request.any_host = true;
    let replayed = setup.replay(request).await.unwrap();
    assert_eq!(other.next().await.uri(), "/");
    assert_eq!(other.next().await.uri(), "/dentro");

    let next = replayed.redirect.expect("no avisó de la redirección");
    assert_eq!((next.url.as_str(), next.any_host), (back.as_str(), false));
    // Lleva el cuerpo entero a un origen distinto del que lo recibió: hay que decir a cuál.
    assert_eq!(text(&next), SECRET_BODY);
    assert_eq!(value(&next.headers, "authorization"), None);
    let destination = format!("http://{}", origin.addr);
    assert_eq!(next.other_origin(), Some(destination.clone()));
    let error = setup.replay(next.clone()).await.unwrap_err();
    assert_eq!(error, ReplayError::OtherHost(destination));
    origin.assert_quiet();

    let confirmed = changed(&next, |request| request.any_host = true);
    let summary = setup.replayed(confirmed).await;
    assert_eq!(summary.replay_of, Some(id));
    let seen = origin.next().await;
    assert_eq!(
        (seen.uri().path(), &seen.body()[..]),
        ("/vuelta", SECRET_BODY.as_bytes())
    );
}

/// `localhost.` lleva al mismo servidor, pero el nombre le llega tal cual en `Host` y puede ser el de
/// otra aplicación.
#[tokio::test]
async fn a_final_dot_in_the_host_is_another_origin() {
    let mut origin = Origin::start(|request| {
        let host = request.headers()["host"].to_str().unwrap();
        redirect(307, &format!("http://{}/ruta", host.replace(':', ".:")))
    })
    .await;
    let port = origin.addr.port();
    let setup = Setup::start("final_dot").await;
    let id = capture_with_secrets(&setup, format!("localhost:{port}")).await;
    origin.next().await;
    let mut request = setup.draft(id).await;
    complete(&mut request);
    let destination = format!("http://localhost.:{port}");

    let written = changed(&request, |request| request.url = format!("{destination}/"));
    assert_eq!(written.other_origin(), Some(destination.clone()));
    // Las mayúsculas, en cambio, no distinguen nada.
    let shouted = changed(&request, |request| {
        request.url = format!("HTTP://LOCALHOST:{port}/");
    });
    assert_eq!(shouted.other_origin(), None);

    let replayed = setup.replay(request).await.unwrap();
    origin.next().await;
    let next = replayed.redirect.expect("no avisó de la redirección");
    assert_eq!(next.url, format!("{destination}/ruta"));
    assert_eq!(next.other_origin(), Some(destination.clone()));
    assert_eq!(value(&next.headers, "authorization"), None);
    assert_eq!(value(&next.headers, "cookie"), None);
    let error = setup.replay(next).await.unwrap_err();
    assert_eq!(error, ReplayError::OtherHost(destination));
    origin.assert_quiet();
}

#[tokio::test]
async fn endless_redirects_stop() {
    let origin = Origin::start(|_| redirect(302, "/otra-vez")).await;
    let setup = Setup::start("endless").await;
    let id = setup.capture_get(origin.addr).await;
    let replayed = setup.replay(setup.draft(id).await).await.unwrap();
    // El original, el replay y las redirecciones que siguió.
    assert_eq!(setup.store.list_summaries().len(), 1 + 1 + 10);
    let next = replayed.redirect.expect("no dijo dónde se quedó");
    assert_eq!(next.url, format!("http://{}/otra-vez", origin.addr));
    assert_eq!(next.other_origin(), None);

    // Tampoco sale de su origen la que da vueltas en uno que eligió el usuario.
    let other = Origin::start(|_| redirect(302, "/otra-vez")).await;
    let request = setup.draft_to(id, format!("http://{}/", other.addr)).await;
    let next = setup.replay(request).await.unwrap().redirect.unwrap();
    assert_eq!(next.url, format!("http://{}/otra-vez", other.addr));
    assert_eq!(next.other_origin(), None);
}

#[tokio::test]
async fn redirects_that_cannot_be_followed_are_ordinary_responses() {
    let setup = Setup::start("odd_redirects").await;
    for location in [
        "mailto:ana@a.example",
        "http://ana:clave@a.example/",
        "http://[",
    ] {
        let origin = Origin::start(move |_| redirect(302, location)).await;
        let id = setup.capture_get(origin.addr).await;
        let summary = setup.replayed(setup.draft(id).await).await;
        assert_eq!(summary.status, Some(302), "{location}");
        assert_eq!(summary.state, ExchangeState::Completed, "{location}");
    }
}

#[test]
fn default_timeouts_are_the_ones_of_the_proxy() {
    let (replay, proxy) = (ReplayConfig::default(), ProxyConfig::default());
    assert_eq!(replay.connect_timeout, proxy.connect_timeout);
    assert_eq!(replay.response_timeout, proxy.response_timeout);
    assert!(replay.connect_timeout <= Duration::from_secs(30));
}

/// Origen que contesta con estos bytes en cuanto alguien se conecta y después no hace nada más.
async fn stalled(response: &'static str) -> SocketAddr {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((mut stream, _)) = listener.accept().await {
            if !response.is_empty() {
                read_head(&mut stream).await;
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            open.push(stream);
        }
    });
    addr
}

#[tokio::test]
async fn a_stalled_origin_does_not_hold_the_replay() {
    let origin = Origin::start(|_| ok("")).await;
    let mut setup = Setup::start("stalled").await;
    let id = setup.capture_get(origin.addr).await;
    setup.config.connect_timeout = SHORT;
    setup.config.response_timeout = SHORT;

    // Ni una cabecera.
    let silent = stalled("").await;
    let start = Instant::now();
    let request = setup.draft_to(id, format!("http://{silent}/")).await;
    let summary = setup.replayed(request).await;
    assert!(start.elapsed() >= SHORT, "{:?}", start.elapsed());
    assert!(reason(&summary).contains("sin respuesta"), "{summary:?}");
    // Nadie contestó: un 504 inventado parecería la respuesta del origen.
    assert_eq!((summary.status, summary.replay_of), (None, Some(id)));

    // El principio del cuerpo.
    let half = stalled("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhola").await;
    let request = setup.draft_to(id, format!("http://{half}/")).await;
    let summary = setup.replayed(request).await;
    assert!(reason(&summary).contains("dejó de enviar"), "{summary:?}");
    assert_eq!((summary.status, summary.response_size), (Some(200), 4));
    let detail = setup.store.get_detail(summary.id).unwrap();
    assert!(detail.response_body.is_truncated());

    // La conexión, pero no el TLS.
    setup.config.response_timeout = LIMIT;
    let request = setup.draft_to(id, format!("https://{silent}/")).await;
    let summary = setup.replayed(request).await;
    assert!(reason(&summary).contains("TLS"), "{summary:?}");
    assert_eq!(summary.scheme, Scheme::Https);
}

/// El plazo es para cada parte, no para el total: una respuesta larga que avanza no se corta.
#[tokio::test]
async fn a_slow_but_steady_origin_is_not_cut() {
    const STEPS: usize = 8;
    /// Cada parte llega de sobra a tiempo, y todas juntas tardan bastante más que el plazo.
    const STEP: Duration = Duration::from_millis(150);
    const PATIENCE: Duration = Duration::from_millis(800);
    const UPLOAD: usize = 8 * KB * KB;
    let origin = Origin::start(|_| ok("")).await;
    let mut setup = Setup::start("slow").await;
    let head = format!("PUT http://{0}/ HTTP/1.1\r\nHost: {0}\r\n", origin.addr);
    let id = setup.capture(&head, vec![7; UPLOAD]).await;
    setup.config.response_timeout = PATIENCE;

    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let slow = listener.local_addr().unwrap();
    let serving = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_head(&mut stream).await;
        let mut body = vec![0; UPLOAD / STEPS];
        for _ in 0..STEPS {
            stream.read_exact(&mut body).await.unwrap();
            sleep(STEP).await;
        }
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {STEPS}\r\n\r\n");
        stream.write_all(head.as_bytes()).await.unwrap();
        for _ in 0..STEPS {
            sleep(STEP).await;
            stream.write_all(b"x").await.unwrap();
        }
        stream
    });
    let request = setup.draft_to(id, format!("http://{slow}/")).await;
    let summary = setup.replayed(request).await;
    assert_eq!(summary.state, ExchangeState::Completed);
    assert_eq!(summary.request_size, UPLOAD as u64);
    assert_eq!(summary.response_size, STEPS as u64);
    assert!(summary.duration_ms.unwrap() > PATIENCE.as_millis() as u64 * 2);
    serving.await.unwrap();
}

#[tokio::test]
async fn an_origin_that_is_down_is_reported() {
    let origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("down").await;
    let head = format!("POST http://{0}/ HTTP/1.1\r\nHost: {0}\r\n", origin.addr);
    let id = setup.capture(&head, "datos").await;
    // Reservado y sin nadie que escuche: ningún otro proceso puede quedarse con el puerto.
    let down = TcpSocket::new_v4().unwrap();
    down.bind(LOOPBACK.parse().unwrap()).unwrap();
    let url = format!("http://{}/", down.local_addr().unwrap());
    let summary = setup.replayed(setup.draft_to(id, url).await).await;
    assert!(!reason(&summary).is_empty());
    assert_eq!((summary.status, summary.replay_of), (None, Some(id)));
}

#[tokio::test]
async fn the_origin_certificate_is_always_verified() {
    let (ca, acceptor) = origin_tls();
    let mut origin = Origin::start_with(Some(acceptor), |_| ok("cifrado")).await;
    let mut setup = Setup::start_with("certificate", Some(&ca), |_| {}).await;
    let tunnel = setup.tunnel(origin.addr, "http/1.1").await;
    let head = format!("GET /pedidos HTTP/1.1\r\nHost: {}\r\n", origin.addr);
    let id = setup.capture_on(tunnel, &head, b"").await;
    origin.next().await;
    let draft = setup.draft(id).await;
    assert_eq!(draft.url, format!("https://{}/pedidos", origin.addr));

    let summary = setup.replayed(draft.clone()).await;
    assert_eq!((summary.scheme, summary.status), (Scheme::Https, Some(200)));
    assert_eq!(origin.next().await.uri(), "/pedidos");

    // Ahora nadie responde por la CA del origen.
    setup.config.extra_origin_roots.clear();
    let summary = setup.replayed(draft).await;
    assert!(reason(&summary).contains("certificate"), "{summary:?}");
    assert_eq!(summary.status, None);
    origin.assert_quiet();
}

#[tokio::test]
async fn binary_bodies_are_repeated_byte_by_byte() {
    let mut origin = Origin::start(|request| ok(request.body().clone())).await;
    let setup = Setup::start("binary").await;
    let body: Vec<u8> = (0..200 * KB).map(|i| (i % 256) as u8).collect();
    let head = format!(
        "PUT http://{0}/foto HTTP/1.1\r\nHost: {0}\r\nContent-Type: image/png\r\n\
         Content-Encoding: br\r\n",
        origin.addr
    );
    let id = setup.capture(&head, &body).await;
    origin.next().await;
    let draft = setup.draft(id).await;
    assert!(matches!(&draft.body, ReplayBody::Binary(bytes) if *bytes == body));
    let summary = setup.replayed(draft).await;

    let seen = origin.next().await;
    assert!(*seen.body() == body);
    assert_eq!(seen.headers()["content-encoding"], "br");
    assert_eq!(seen.headers()["content-length"], body.len().to_string());
    assert_eq!(summary.response_size, body.len() as u64);
}

/// Repetirla con un cuerpo vacío o a medias sería enviar otra petición.
#[tokio::test]
async fn a_body_that_was_not_captured_has_to_be_written_or_left_out() {
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start_with("unavailable", None, |config| {
        config.max_body_size = 100 * KB as u64;
    })
    .await;
    let long = "x".repeat(101 * KB);
    let many = format!("[{}]", vec![r#"{"token":"a"}"#; 1000].join(","));
    for (headers, body) in [
        // Podía llevar secretos y no se pudo revisar.
        (
            "Content-Type: application/json\r\nContent-Encoding: gzip\r\n",
            &b"\x1f\x8b\x08comprimido"[..],
        ),
        ("Content-Type: text/plain\r\n", long.as_bytes()),
        // Secretos que no se pueden completar: no son texto, o son demasiados.
        (
            "Content-Type: application/json\r\n",
            b"{\"token\":\"a\",\"b\":\"\xff\"}",
        ),
        ("Content-Type: application/json\r\n", many.as_bytes()),
    ] {
        let head = format!(
            "POST http://{0}/ HTTP/1.1\r\nHost: {0}\r\n{headers}",
            origin.addr
        );
        let id = setup.capture(&head, body).await;
        origin.next().await;
        let draft = setup.draft(id).await;
        let ReplayBody::Unavailable { size } = draft.body else {
            panic!("{headers}");
        };
        assert_eq!(size, body.len() as u64, "{headers}");
        let error = setup.replay(draft.clone()).await.unwrap_err();
        assert!(matches!(error, ReplayError::Incomplete(_)), "{error:?}");
        origin.assert_quiet();

        for body in ["{}", ""] {
            let request = changed(&draft, |request| {
                request.body = ReplayBody::Text(body.to_owned());
            });
            let summary = setup.replayed(request).await;
            assert_eq!(summary.status, Some(200));
            let seen = origin.next().await;
            assert_eq!(seen.body(), body);
            // El que se escribe no está comprimido, y un POST sin cuerpo lo dice (RFC 9110 §8.6).
            assert!(!seen.headers().contains_key("content-encoding"));
            assert_eq!(seen.headers()["content-length"], body.len().to_string());
        }
    }
}

/// Mientras se envía, la captura todavía no tiene el cuerpo, y no es lo mismo que no tenerlo.
#[tokio::test]
async fn an_unfinished_upload_is_not_an_empty_body() {
    let origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("unfinished").await;
    let mut client = TcpStream::connect(setup.proxy.local_addr()).await.unwrap();
    let head = format!(
        "POST http://{0}/ HTTP/1.1\r\nHost: {0}\r\nContent-Length: 10\r\n\r\nhola",
        origin.addr
    );
    client.write_all(head.as_bytes()).await.unwrap();
    let id = setup.started(1).await;
    let draft = setup.draft(id).await;
    assert!(matches!(draft.body, ReplayBody::Unavailable { .. }));

    setup.store.clear();
    assert!(ReplayRequest::new(&setup.store, id).await.is_none());
}

/// Los trailers no se capturan, así que tampoco se anuncian: el origen los echaría en falta.
#[tokio::test]
async fn a_chunked_upload_is_repeated_with_its_length() {
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("chunked").await;
    let mut client = TcpStream::connect(setup.proxy.local_addr()).await.unwrap();
    let request = format!(
        "POST http://{0}/ HTTP/1.1\r\nHost: {0}\r\nTransfer-Encoding: chunked\r\n\
         Trailer: x-suma\r\nConnection: close\r\n\r\n\
         4\r\nhola\r\n3\r\n, a\r\n0\r\nx-suma: 1\r\n\r\n",
        origin.addr
    );
    client.write_all(request.as_bytes()).await.unwrap();
    client.read_to_end(&mut Vec::new()).await.unwrap();
    let id = setup.finished(setup.last()).await.id;
    let seen = origin.next().await;
    assert_eq!(seen.body(), "hola, a");
    assert_eq!(seen.headers()["trailer"], "x-suma");
    setup.replayed(setup.draft(id).await).await;
    let seen = origin.next().await;
    assert_eq!(seen.body(), "hola, a");
    assert_eq!(seen.headers()["content-length"], "7");
    for name in ["transfer-encoding", "trailer"] {
        assert!(!seen.headers().contains_key(name), "{name}");
    }
}

/// Lo que va dentro del `chunked` sigue comprimido, y es el origen quien lo deshace. Repetido con su
/// longitud y sin decir nada, lo tomaría por el contenido.
#[tokio::test]
async fn a_body_encoded_for_its_transfer_has_to_be_replaced() {
    const GZIP: &[u8] = b"\x1f\x8b\x08\x00secreto-comprimido";
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("transfer_encoding").await;
    for (content_type, encoding) in [
        ("application/octet-stream", "gzip, chunked"),
        ("text/plain", "GZIP\r\nTransfer-Encoding: Chunked"),
        ("application/json", "gzip,chunked"),
    ] {
        let mut client = TcpStream::connect(setup.proxy.local_addr()).await.unwrap();
        let head = format!(
            "POST http://{0}/ HTTP/1.1\r\nHost: {0}\r\nContent-Type: {content_type}\r\n\
             Transfer-Encoding: {encoding}\r\nConnection: close\r\n\r\n{1:x}\r\n",
            origin.addr,
            GZIP.len()
        );
        let request = [head.as_bytes(), GZIP, b"\r\n0\r\n\r\n"].concat();
        client.write_all(&request).await.unwrap();
        client.read_to_end(&mut Vec::new()).await.unwrap();
        let id = setup.finished(setup.last()).await.id;
        let seen = origin.next().await;
        assert_eq!(seen.body(), GZIP);
        assert!(seen.headers().get_all("transfer-encoding").iter().count() > 0);
        // Un JSON puede llevar secretos, y así no se pueden buscar.
        let captured = setup.store.get_detail(id).unwrap().request_body;
        let kept = content_type != "application/json";
        assert_eq!(captured.preview() == GZIP, kept, "{content_type}");
        assert_eq!(captured.is_truncated(), !kept, "{content_type}");

        let draft = setup.draft(id).await;
        let ReplayBody::Unavailable { size } = draft.body else {
            panic!("{content_type}: {:?}", draft.body);
        };
        assert_eq!(size, GZIP.len() as u64);
        let error = setup.replay(draft.clone()).await.unwrap_err();
        assert!(matches!(error, ReplayError::Incomplete(_)), "{error:?}");
        origin.assert_quiet();

        let request = changed(&draft, |request| {
            request.body = ReplayBody::Text("hola".to_owned());
        });
        setup.replayed(request).await;
        let seen = origin.next().await;
        assert_eq!(seen.body(), "hola");
        assert_eq!(seen.headers()["content-length"], "4");
        assert!(!seen.headers().contains_key("transfer-encoding"));
    }
}

/// Un `*` pregunta por el servidor entero y no es una ruta. En una URL es no tener ninguna: pegado al
/// host sería otro host, y pegado al puerto, uno que no existe (RFC 9112 §3.2.4).
#[tokio::test]
async fn requests_for_the_whole_server_are_repeated_as_they_were() {
    let (ca, acceptor) = origin_tls();
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = origin.local_addr().unwrap();
    let setup = Setup::start_with("asterisk", Some(&ca), |_| {}).await;
    let (sender, mut heads) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = origin.accept().await {
            let mut stream = acceptor.accept(stream).await.unwrap();
            sender.send(read_head(&mut stream).await).unwrap();
            let response = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
            stream.write_all(response).await.unwrap();
        }
    });
    let mut received = async |method: &str, target: &str| {
        let head = timeout(LIMIT, heads.recv()).await;
        let head = head.expect("no llegó al origen").unwrap();
        let line = format!("{method} {target} HTTP/1.1\r\n");
        assert!(head.starts_with(&line), "{head}");
        let host = format!("\r\nhost: {addr}\r\n");
        assert!(head.to_ascii_lowercase().contains(&host), "{head}");
    };

    // Solo está definido para `OPTIONS`, pero hay protocolos que lo usan con otros.
    for method in ["OPTIONS", "M-SEARCH"] {
        let tunnel = setup.tunnel(addr, "http/1.1").await;
        let head = format!("{method} * HTTP/1.1\r\nHost: {addr}\r\n");
        let id = setup.capture_on(tunnel, &head, b"").await;
        received(method, "*").await;
        let draft = setup.draft(id).await;
        assert_eq!(draft.url, format!("https://{addr}"));
        assert_eq!(draft.other_origin(), None);
        let summary = setup.replayed(draft.clone()).await;
        received(method, "*").await;
        let original = setup.store.get_summary(id).unwrap();
        assert_eq!(
            (&summary.host, &summary.path),
            (&original.host, &original.path)
        );

        // Una barra, en cambio, es una ruta como otra cualquiera.
        for path in ["/", "/*", "/?a=1", &format!("/?url={}", draft.url)] {
            let request = changed(&draft, |request| request.url.push_str(path));
            assert_eq!(setup.replayed(request).await.path, path);
            received(method, path).await;
        }
    }

    // Si se borra la ruta, solo `OPTIONS` pasa a preguntar por el servidor entero.
    for (method, target) in [("OPTIONS", "*"), ("GET", "/")] {
        let tunnel = setup.tunnel(addr, "http/1.1").await;
        let head = format!("{method} /ruta HTTP/1.1\r\nHost: {addr}\r\n");
        let id = setup.capture_on(tunnel, &head, b"").await;
        received(method, "/ruta").await;
        let request = changed(&setup.draft(id).await, |request| {
            request.url = format!("https://{addr}");
        });
        assert_eq!(setup.replayed(request).await.path, target);
        received(method, target).await;
    }
}

#[tokio::test]
async fn events_are_captured_while_the_replay_is_open() {
    let (events, live) = mpsc::unbounded_channel();
    let live = Arc::new(std::sync::Mutex::new(Some(Live(live))));
    // El primero es el original; el segundo se queda abierto.
    let mut answers = vec![Some(full("data: del original\n\n")), None].into_iter();
    let answers = Arc::new(std::sync::Mutex::new(move || answers.next().flatten()));
    let origin = Origin::start(move |_| {
        let body = (answers.lock().unwrap())()
            .or_else(|| Some(live.lock().unwrap().take()?.boxed()))
            .unwrap_or_else(|| full(""));
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(body)
            .unwrap()
    })
    .await;
    let mut setup = Setup::start("events").await;
    let id = setup.capture_get(origin.addr).await;
    setup.config.response_timeout = SHORT;
    let request = setup.draft(id).await;
    let (running, stopping) = watch::channel(());
    let (store, config) = (setup.store.clone(), setup.config.clone());
    let replaying =
        tokio::spawn(async move { replay(&store, &config, request, stopping).await.unwrap() });

    let replayed = setup.started(2).await;
    for (index, event) in ["data: uno\n\n", "data: dos\n\n"].into_iter().enumerate() {
        events.send(event).unwrap();
        // Llega antes de que el origen envíe el siguiente.
        timeout(LIMIT, async {
            while setup
                .store
                .get_messages(replayed, 0)
                .unwrap()
                .messages
                .len()
                <= index
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("el evento no llegó en vivo");
        // Un stream puede estar callado: el plazo de respuesta no va con él.
        sleep(SHORT * 2).await;
    }
    let summary = setup.store.get_summary(replayed).unwrap();
    assert_eq!(summary.state, ExchangeState::InProgress);
    assert_eq!(summary.stream, Some(StreamKind::ServerSentEvents));

    drop(running);
    let outcome = timeout(LIMIT, replaying)
        .await
        .expect("no se paró")
        .unwrap();
    assert_eq!(outcome.exchange, replayed);
    let summary = setup.finished(replayed).await;
    // Dejar de escuchar es la forma normal de acabar.
    assert_eq!(summary.state, ExchangeState::Completed);
    assert_eq!(summary.replay_of, Some(id));
    let body = setup.store.get_detail(replayed).unwrap().response_body;
    assert_eq!(body.preview(), b"data: uno\n\ndata: dos\n\n");
}

/// La del RFC 6455 §1.3.
const CAPTURED_KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";

/// Handshake de un WebSocket.
fn handshake(origin: SocketAddr) -> String {
    format!(
        "GET http://{origin}/socket HTTP/1.1\r\nHost: {origin}\r\n\
         Connection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: {CAPTURED_KEY}\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\
         Authorization: a\r\n\r\n"
    )
}

#[tokio::test]
async fn a_websocket_is_opened_again_and_closed_cleanly() {
    let setup = Setup::start("websocket").await;
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = origin.local_addr().unwrap();
    let mut client = TcpStream::connect(setup.proxy.local_addr()).await.unwrap();
    client.write_all(handshake(addr).as_bytes()).await.unwrap();
    let (stream, _) = origin.accept().await.unwrap();
    let server = accept_hdr_async(stream, |_: &Request<()>, response| Ok(response)).await;
    let id = setup.last();
    drop((server, client));
    setup.finished(id).await;

    let mut request = setup.draft(id).await;
    assert_eq!(request.url, format!("ws://{addr}/socket"));
    set(&mut request, "authorization", "a");
    let (running, stopping) = watch::channel(());
    let replaying = replay(&setup.store, &setup.config, request, stopping);
    let serving = async {
        let (stream, _) = origin.accept().await.unwrap();
        let mut received = None;
        let save = |request: &Request<()>, response| {
            received = Some(request.clone());
            Ok(response)
        };
        let mut server = accept_hdr_async(stream, save).await.unwrap();
        let received = received.unwrap();
        assert_eq!(received.uri(), "/socket");
        assert_eq!(received.headers()["authorization"], "a");
        assert!(!received.headers().contains_key("sec-websocket-extensions"));

        server.send(Message::text("hola")).await.unwrap();
        server.send(Message::Ping("late".into())).await.unwrap();
        // Sin nadie que conteste, muchos servidores darían la conexión por perdida.
        assert_eq!(
            server.next().await.unwrap().unwrap(),
            Message::Pong("late".into())
        );
        let replayed = setup.started(2).await;
        let summary = setup.store.get_summary(replayed).unwrap();
        assert_eq!(summary.state, ExchangeState::InProgress);
        assert_eq!(summary.stream, Some(StreamKind::WebSocket));

        drop(running);
        let close = server.next().await.unwrap().unwrap();
        assert!(matches!(&close, Message::Close(Some(frame)) if frame.code == CloseCode::Normal));
        // Al leer el cierre queda lista la respuesta, que sale con la siguiente lectura.
        assert!(server.next().await.is_none());
    };
    let (replayed, ()) = timeout(LIMIT, async { tokio::join!(replaying, serving) })
        .await
        .expect("no se cerró");
    let summary = setup.finished(replayed.unwrap().exchange).await;
    assert_eq!(summary.state, ExchangeState::Completed);
    assert_eq!((summary.status, summary.replay_of), (Some(101), Some(id)));
    let messages = setup.store.get_messages(summary.id, 0).unwrap().messages;
    let seen: Vec<_> = messages
        .into_iter()
        .map(|message| (message.direction, message.kind, message.data))
        .collect();
    use Direction::{Received, Sent};
    assert_eq!(
        seen,
        [
            (Received, MessageKind::Text, "hola".into()),
            (Received, MessageKind::Ping, "late".into()),
            (Sent, MessageKind::Pong, "late".into()),
            (Sent, MessageKind::Close(Some(1000)), "".into()),
            (Received, MessageKind::Close(Some(1000)), "".into()),
        ]
    );
}

/// Captura un handshake que el origen rechaza, y lo deja listo para repetirlo: la petición sigue
/// siendo la de un WebSocket.
async fn rejected_handshake(setup: &Setup, origin: &TcpListener) -> ReplayRequest {
    let addr = origin.local_addr().unwrap();
    let mut client = TcpStream::connect(setup.proxy.local_addr()).await.unwrap();
    client.write_all(handshake(addr).as_bytes()).await.unwrap();
    let (mut stream, _) = origin.accept().await.unwrap();
    read_head(&mut stream).await;
    stream
        .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    drop(stream);
    read_head(&mut client).await;
    drop(client);
    let id = setup.last();
    setup.finished(id).await;
    let mut request = setup.draft(id).await;
    set(&mut request, "authorization", "b");
    request
}

async fn accept_websocket(origin: &TcpListener) -> WebSocketStream<TcpStream> {
    let (stream, _) = origin.accept().await.unwrap();
    let accept = |_: &Request<()>, response| Ok(response);
    accept_hdr_async(stream, accept).await.unwrap()
}

#[tokio::test]
async fn an_origin_that_ignores_the_close_does_not_hold_a_stopped_replay() {
    let setup = Setup::start("websocket_deaf").await;
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let request = rejected_handshake(&setup, &origin).await;
    let (running, stopping) = watch::channel(());
    let replaying = replay(&setup.store, &setup.config, request, stopping);
    let serving = async {
        let server = accept_websocket(&origin).await;
        let opened = |summary: &ExchangeSummary| summary.status.is_some();
        setup.until(setup.last(), opened).await;
        drop(running);
        // Ni lee el cierre ni suelta la conexión.
        server
    };
    let (replayed, _server) = timeout(LIMIT, async { tokio::join!(replaying, serving) })
        .await
        .expect("no se paró");
    let summary = setup.outcome(&replayed.unwrap());
    assert_eq!(summary.state, ExchangeState::Completed);
}

#[tokio::test]
async fn a_websocket_closed_by_the_origin_ends_the_replay() {
    let setup = Setup::start("websocket_end").await;
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let request = rejected_handshake(&setup, &origin).await;
    let serving = async {
        let mut server = accept_websocket(&origin).await;
        let bye = CloseFrame {
            code: CloseCode::Away,
            reason: "adiós".into(),
        };
        server.close(Some(bye)).await.unwrap();
        while let Some(Ok(_)) = server.next().await {}
    };
    let (summary, ()) = tokio::join!(setup.replayed(request), serving);
    assert_eq!(summary.state, ExchangeState::Completed);
    assert_eq!(summary.stream, Some(StreamKind::WebSocket));
}

/// Cuando hay un cliente lo comprueba él. En un replay no hay nadie más.
#[tokio::test]
async fn a_websocket_that_a_client_would_reject_is_not_listened_to() {
    const UPGRADE: &str = "Connection: Upgrade\r\nUpgrade: websocket\r\n";
    let setup = Setup::start("websocket_handshake").await;
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let request = rejected_handshake(&setup, &origin).await;
    for (headers, problem) in [
        (UPGRADE.to_owned(), "no lleva sec-websocket-accept"),
        (
            format!("{UPGRADE}Sec-WebSocket-Accept: AAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n"),
            "sec-websocket-accept que no corresponde",
        ),
        (
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n".to_owned(),
            "no lleva «upgrade: websocket»",
        ),
    ] {
        let serving = async {
            let (mut stream, _) = origin.accept().await.unwrap();
            read_head(&mut stream).await;
            // Lo que viene detrás es una conversación de lo más normal: «hola» y un cierre.
            let response = [
                format!("HTTP/1.1 101 Switching Protocols\r\n{headers}\r\n").as_bytes(),
                b"\x81\x04hola\x88\x02\x03\xe8",
            ]
            .concat();
            stream.write_all(&response).await.unwrap();
            // La conexión se cierra sin decir nada. Con datos por leer, Windows la corta.
            let mut received = Vec::new();
            let _ = stream.read_to_end(&mut received).await;
            assert_eq!(received, b"", "{headers}");
        };
        let (summary, ()) = timeout(LIMIT, async {
            tokio::join!(setup.replayed(request.clone()), serving)
        })
        .await
        .expect("no se cerró");
        assert!(reason(&summary).contains(problem), "{summary:?}");
        assert_eq!(summary.status, Some(101));
        let messages = setup.store.get_messages(summary.id, 0).unwrap();
        assert!(messages.messages.is_empty(), "{messages:?}");
    }
}

/// Si se repitiera, un 101 de otra conexión también demostraría que el origen leyó esta petición
/// (RFC 6455 §4.1).
#[tokio::test]
async fn every_websocket_is_opened_with_a_new_key() {
    let setup = Setup::start("websocket_key").await;
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let mut request = rejected_handshake(&setup, &origin).await;
    assert_eq!(value(&request.headers, "sec-websocket-key"), None);
    // Tampoco sale la que se escriba a mano: se calcula, como el resto de lo que es de la conexión.
    request.headers.push(Header {
        name: "Sec-WebSocket-Key".to_owned(),
        value: CAPTURED_KEY.to_owned(),
    });

    let mut keys = vec![CAPTURED_KEY.to_owned()];
    let mut response = String::new();
    for stale in [false, true] {
        let serving = async {
            let (mut stream, _) = origin.accept().await.unwrap();
            let head = read_head(&mut stream).await;
            let sent: Vec<_> = head
                .lines()
                .filter_map(|line| line.split_once(": "))
                .filter(|(name, _)| name.eq_ignore_ascii_case("sec-websocket-key"))
                .map(|(_, key)| key.to_owned())
                .collect();
            let [key] = &sent[..] else { panic!("{head}") };
            assert_eq!(BASE64_STANDARD.decode(key).unwrap().len(), 16, "{key}");
            assert!(!keys.contains(key), "{key}");
            if !stale {
                response = format!(
                    "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\
                     Upgrade: websocket\r\nSec-WebSocket-Accept: {}\r\n\r\n",
                    derive_accept_key(key.as_bytes())
                );
            }
            keys.extend(sent);
            // El 101 y un cierre.
            let response = [response.as_bytes(), b"\x88\x02\x03\xe8"].concat();
            stream.write_all(&response).await.unwrap();
            // Con datos por leer, Windows corta la conexión.
            let _ = stream.read_to_end(&mut Vec::new()).await;
        };
        let (summary, ()) = timeout(LIMIT, async {
            tokio::join!(setup.replayed(request.clone()), serving)
        })
        .await
        .expect("no se cerró");
        assert_eq!(summary.status, Some(101));
        if stale {
            let expected = "no corresponde a la sec-websocket-key enviada";
            assert!(reason(&summary).contains(expected), "{summary:?}");
        } else {
            assert_eq!(summary.state, ExchangeState::Completed);
        }
    }
}

/// Basta con cambiar el esquema: lo que falta del handshake se calcula.
#[tokio::test]
async fn any_get_can_be_repeated_as_a_websocket() {
    let origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("to_websocket").await;
    let id = setup.capture_get(origin.addr).await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let url = format!("ws://{}/", listener.local_addr().unwrap());
    let request = setup.draft_to(id, url).await;
    let serving = async {
        let mut server = accept_websocket(&listener).await;
        server.close(None).await.unwrap();
        while let Some(Ok(_)) = server.next().await {}
    };
    let (summary, ()) = timeout(LIMIT, async {
        tokio::join!(setup.replayed(request), serving)
    })
    .await
    .expect("no se cerró");
    assert_eq!(summary.state, ExchangeState::Completed);
    assert_eq!(summary.stream, Some(StreamKind::WebSocket));
}

#[tokio::test]
async fn an_http2_request_is_repeated_over_http1() {
    let (ca, acceptor) = origin_tls();
    let mut origin = Origin::start_with(Some(acceptor), |_| ok("")).await;
    for redacts in [true, false] {
        let test = format!("http2_{redacts}");
        let setup = Setup::start_with(&test, Some(&ca), |config| {
            config.redact_secrets = redacts;
        })
        .await;
        let tunnel = setup.tunnel(origin.addr, "h2").await;
        let (mut sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tunnel))
                .await
                .unwrap();
        tokio::spawn(connection);
        // HTTP/2 reparte las cookies y no lleva `Host`, sino un `:authority` que puede ser otro.
        let host = match redacts {
            true => origin.addr.to_string(),
            false => "virtual.example".to_owned(),
        };
        let request = Request::get(format!("https://{host}/pedidos"))
            .version(Version::HTTP_2)
            .header("cookie", "a=1")
            .header("x-normal", "1")
            .header("cookie", "b=2")
            .body(Empty::<Bytes>::new())
            .unwrap();
        let response = timeout(LIMIT, sender.send_request(request)).await;
        response.unwrap().unwrap().collect().await.unwrap();
        let sent = origin.next().await;
        let id = setup.finished(setup.last()).await.id;
        assert_eq!(
            setup.store.get_summary(id).unwrap().protocol,
            Protocol::Http2
        );

        let mut draft = setup.draft(id).await;
        let cookies: Vec<_> = draft
            .headers
            .iter()
            .filter(|header| header.name == "cookie")
            .map(|header| header.value.clone())
            .collect();
        assert_eq!(cookies, [if redacts { REDACTED } else { "a=1; b=2" }]);
        assert_eq!(draft.url, format!("https://{}/pedidos", origin.addr));
        let virtual_host = (!redacts).then_some("virtual.example");
        assert_eq!(value(&draft.headers, "host"), virtual_host);
        set(&mut draft, "cookie", "a=1; b=2");
        let summary = setup.replayed(draft).await;
        assert_eq!(summary.protocol, Protocol::Http11);
        let seen = origin.next().await;
        assert_eq!(seen.version(), Version::HTTP_11);
        assert_eq!(seen.uri(), sent.uri());
        assert_eq!(seen.headers(), sent.headers());
        assert_eq!(seen.headers()["host"], host);
    }
}

/// Por HTTP, el proxy cambia el `Host` por el de la URL. La captura lo dice y la repetición también.
#[tokio::test]
async fn the_repeated_host_is_the_one_the_origin_received() {
    let mut origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("captured_host").await;
    let head = format!(
        "GET http://{}/ HTTP/1.1\r\nHost: otro.example\r\n",
        origin.addr
    );
    let id = setup.capture(&head, "").await;
    assert_eq!(
        origin.next().await.headers()["host"],
        origin.addr.to_string()
    );
    let addr = origin.addr.to_string();
    let captured = setup.store.get_detail(id).unwrap().request_headers;
    assert_eq!(value(&captured, "host"), Some(addr.as_str()));

    let draft = setup.draft(id).await;
    assert_eq!(value(&draft.headers, "host"), None);
    setup.replayed(draft).await;
    assert_eq!(origin.next().await.headers()["host"], addr);
}

#[tokio::test]
async fn a_replay_can_be_stopped_or_abandoned_at_any_time() {
    let origin = Origin::start(|_| ok("")).await;
    let setup = Setup::start("stopped").await;
    let id = setup.capture_get(origin.addr).await;
    for response in ["", "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhola"] {
        for abandon in [false, true] {
            let addr = stalled(response).await;
            let request = setup.draft_to(id, format!("http://{addr}/")).await;
            let (running, stopping) = watch::channel(());
            let before = setup.store.list_summaries().len();
            let replaying = replay(&setup.store, &setup.config, request, stopping);
            let waiting = async {
                let replayed = setup.started(before + 1).await;
                if !response.is_empty() {
                    setup
                        .until(replayed, |summary| summary.status.is_some())
                        .await;
                }
                replayed
            };
            let replayed = if abandon {
                select! {
                    _ = replaying => panic!("terminó sin que nadie lo parara"),
                    replayed = waiting => replayed,
                }
            } else {
                // En la misma tarea: entre que termina y se mira la captura no se ejecuta nada más.
                let stopping = async {
                    let replayed = waiting.await;
                    drop(running);
                    replayed
                };
                let (stopped, replayed) =
                    timeout(LIMIT, async { tokio::join!(replaying, stopping) })
                        .await
                        .expect("no se paró");
                assert_eq!(setup.outcome(&stopped.unwrap()).id, replayed);
                replayed
            };
            // Lo que se cortó no puede parecer una respuesta completa.
            let summary = setup.finished(replayed).await;
            assert!(!reason(&summary).is_empty());
            assert_eq!(summary.replay_of, Some(id));
        }
    }
}

/// Lee una petición de [`capture_with_secrets`] sin llevarse nada más.
async fn read_with_secrets(stream: &mut TcpStream) -> String {
    let head = read_head(stream).await;
    let mut body = [0; SECRET_BODY.len()];
    stream.read_exact(&mut body).await.unwrap();
    assert_eq!(body, SECRET_BODY.as_bytes());
    head
}

/// Vaciar la captura no detiene un replay, pero nada de lo que haga después puede volver a ella, y
/// menos lo que se completó para enviarlo.
#[tokio::test]
async fn a_replay_leaves_no_trace_in_a_capture_that_was_cleared() {
    const STREAM: &str = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: a\n\n";
    let origin = Origin::start(|_| ok("")).await;
    let mut setup = Setup::start("cleared").await;
    setup.config.response_timeout = SHORT;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let draft = async || {
        let id = capture_with_secrets(&setup, origin.addr).await;
        changed(&setup.draft(id).await, |request| {
            complete(request);
            request.url = format!("http://{addr}/");
            request.any_host = true;
        })
    };
    let accept = async || {
        let (mut stream, _) = listener.accept().await.unwrap();
        let head = read_with_secrets(&mut stream).await;
        (head, stream)
    };
    let redirect = b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /otra\r\nContent-Length: 0\r\n\
        Connection: close\r\n\r\n";

    // Se vacía a medias, o entre que se pide y se envía.
    for late in [true, false] {
        // El segundo salto responde, falla o se queda abierto hasta que lo paran.
        for (response, stopped) in [
            ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", false),
            ("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nok", false),
            (STREAM, true),
        ] {
            let request = draft().await;
            let mut events = setup.store.subscribe();
            let (running, stopping) = watch::channel(());
            let replaying = replay(&setup.store, &setup.config, request, stopping);
            if !late {
                setup.store.clear();
            }
            let serving = async {
                let (head, mut stream) = accept().await;
                assert!(head.starts_with("POST / "), "{head}");
                if late {
                    setup.store.clear();
                }
                stream.write_all(redirect).await.unwrap();
                let (head, mut stream) = accept().await;
                assert!(head.starts_with("POST /otra "), "{head}");
                assert_eq!(setup.store.list_summaries(), []);
                stream.write_all(response.as_bytes()).await.unwrap();
                if stopped {
                    // Aunque nadie los vea, siguen siendo eventos: pueden callar cuanto quieran.
                    sleep(SHORT * 2).await;
                    drop(running);
                    assert_eq!(stream.read(&mut [0; 1]).await.unwrap_or(0), 0);
                } else {
                    // La conexión sigue abierta: el replay acaba por su cuenta.
                    running.closed().await;
                }
            };
            let (replayed, ()) = timeout(LIMIT, async { tokio::join!(replaying, serving) })
                .await
                .expect("no terminó");
            let replayed = replayed.unwrap();
            assert!(replayed.redirect.is_none());
            assert_eq!(setup.store.get_summary(replayed.exchange), None);
            assert_eq!(setup.store.list_summaries(), []);

            // Del primero ya se había avisado. Del resto no se dice ni que empieza ni que acaba.
            let mut seen = Vec::new();
            while let Ok(event) = events.try_recv() {
                let (CaptureEvent::Started(summary)
                | CaptureEvent::Completed(summary)
                | CaptureEvent::Failed(summary)) = event
                else {
                    panic!("{event:?}");
                };
                // El aviso de que acabó el original puede llegar aquí.
                if summary.replay_of.is_some() {
                    seen.push(summary.id);
                }
            }
            let expected = if late { 2 } else { 0 };
            assert_eq!(seen, vec![replayed.exchange; expected]);
        }
    }

    // Lo que se repite de la captura nueva sí queda en ella.
    let id = setup.capture_get(origin.addr).await;
    let summary = setup.replayed(setup.draft(id).await).await;
    assert_eq!(setup.store.list_summaries().len(), 2);
    assert_eq!(summary.state, ExchangeState::Completed);
}

/// Un cliente HTTP/2 puede decir que ha acabado en un frame aparte, que llega cuando el origen ya
/// tiene el cuerpo y hasta ha contestado. A ese cuerpo no le falta nada.
#[tokio::test]
async fn an_http2_upload_is_whole_once_it_has_its_length() {
    let (ca, acceptor) = origin_tls();
    let mut origin = Origin::start_with(Some(acceptor), |_| ok("")).await;
    let setup = Setup::start_with("http2_upload", Some(&ca), |_| {}).await;
    let tunnel = setup.tunnel(origin.addr, "h2").await;
    let (mut sender, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tunnel))
            .await
            .unwrap();
    tokio::spawn(connection);
    let (unfinished, chunks) = mpsc::unbounded_channel();
    unfinished.send("hola").unwrap();
    let request = Request::post(format!("https://{}/", origin.addr))
        .version(Version::HTTP_2)
        .header("content-length", 4)
        .body(Live(chunks))
        .unwrap();
    let response = timeout(LIMIT, sender.send_request(request)).await;
    response.unwrap().unwrap().collect().await.unwrap();
    assert_eq!(&origin.next().await.body()[..], b"hola");

    let id = setup.finished(setup.last()).await.id;
    let body = setup.store.get_detail(id).unwrap().request_body;
    assert_eq!((body.preview(), body.is_truncated()), (&b"hola"[..], false));
    assert_eq!(text(&setup.draft(id).await), "hola");
    drop(unfinished);
}
