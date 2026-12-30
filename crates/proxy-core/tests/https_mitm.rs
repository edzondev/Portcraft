//! Contrato de la interceptación HTTPS.
//!
//! 1. Un cliente que confía en la CA de Portcraft pide por `CONNECT` una URL `https://`: la
//!    respuesta llega intacta y en streaming, y el intercambio se captura con `scheme = "https"`.
//! 2. Dos conexiones al mismo host reciben el mismo certificado hoja.
//! 3. Un host excluido atraviesa el túnel sin interceptarse ni capturarse.
//! 4. El certificado del origen se verifica siempre.
//!
//! El resto son casos límite: HTTP/2, plazos, cierre y persistencia de la CA. Ningún test toca el
//! almacén de certificados de Windows.

use std::{
    convert::Infallible,
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::{
    Request, Response, Version,
    body::{Body, Bytes, Frame, Incoming},
    header::{COOKIE, HOST, TRANSFER_ENCODING},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, CertificateAuthority, ExchangeState,
    ExchangeSummary, HttpsConfig, Protocol, Proxy, ProxyConfig, Scheme,
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::{CryptoProvider, ring},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::{broadcast, mpsc},
    time::{sleep, timeout},
};
use tokio_rustls::{TlsAcceptor, TlsConnector, client::TlsStream};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

/// Carpeta vacía y propia de cada test.
fn directory(test: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    let _ = fs::remove_dir_all(&directory);
    directory
}

#[expect(
    deprecated,
    reason = "Portcraft usa ring a propósito: ver `src/tls.rs`"
)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

/// Petición tal y como llegó al origen, con el cuerpo completo.
struct Seen {
    request: Request<()>,
    body: Bytes,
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

/// Origen que completa el TLS y después ni lee ni responde. Conserva las conexiones abiertas.
async fn silent_origin() -> (SocketAddr, CertificateDer<'static>) {
    let (ca, acceptor) = origin_tls();
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(acceptor.accept(stream).await.unwrap());
        }
    });
    (addr, ca)
}

/// Origen HTTPS con una CA propia. Responde trozo a trozo con lo que se envíe por `chunks`.
struct Origin {
    addr: SocketAddr,
    ca: CertificateDer<'static>,
    seen: mpsc::UnboundedReceiver<Seen>,
    chunks: mpsc::UnboundedSender<&'static str>,
}

impl Origin {
    async fn start() -> Self {
        let (ca, acceptor) = origin_tls();
        let listener = TcpListener::bind(LOOPBACK).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (seen_tx, seen) = mpsc::unbounded_channel();
        let (chunks, chunks_rx) = mpsc::unbounded_channel();
        let chunks_rx = Arc::new(tokio::sync::Mutex::new(Some(chunks_rx)));
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let (acceptor, seen_tx, chunks_rx) =
                    (acceptor.clone(), seen_tx.clone(), Arc::clone(&chunks_rx));
                tokio::spawn(async move {
                    // Falla cuando el cliente rechaza el certificado, que es lo que prueba un test.
                    let Ok(stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let service = service_fn(move |request: Request<Incoming>| {
                        let (seen_tx, chunks_rx) = (seen_tx.clone(), Arc::clone(&chunks_rx));
                        async move {
                            let (parts, body) = request.into_parts();
                            let body = body.collect().await.unwrap().to_bytes();
                            let request = Request::from_parts(parts, ());
                            let _ = seen_tx.send(Seen { request, body });
                            let body = match chunks_rx.lock().await.take() {
                                Some(chunks) => streamed(chunks),
                                None => Full::new(Bytes::from("otra")).boxed(),
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(201)
                                    .header("x-origen", "1")
                                    .body(body)
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            addr,
            ca,
            seen,
            chunks,
        }
    }
}

fn streamed(mut chunks: mpsc::UnboundedReceiver<&'static str>) -> BoxBody<Bytes, Infallible> {
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        while let Some(chunk) = chunks.recv().await {
            let frame = Ok::<_, Infallible>(Frame::data(Bytes::from(chunk)));
            if tx.send(frame).await.is_err() {
                break;
            }
        }
    });
    Receiver(rx).boxed()
}

/// Cuerpo sin longitud conocida que envía lo que llega por el canal.
struct Receiver(mpsc::Receiver<Result<Frame<Bytes>, Infallible>>);

impl Body for Receiver {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.0.poll_recv(cx)
    }
}

/// Proxy que intercepta HTTPS con una CA de prueba y confía en la del origen.
async fn start(
    test: &str,
    origin_ca: Option<&CertificateDer<'_>>,
) -> (Proxy, CertificateDer<'static>) {
    start_with(test, origin_ca, |_| {}).await
}

async fn start_with(
    test: &str,
    origin_ca: Option<&CertificateDer<'_>>,
    adjust: impl FnOnce(&mut ProxyConfig),
) -> (Proxy, CertificateDer<'static>) {
    let ca = CertificateAuthority::generate().unwrap();
    let root = CertificateDer::from(ca.certificate_der().to_vec());
    let mut https = HttpsConfig::new(ca);
    https.extra_origin_roots = origin_ca.iter().map(|ca| ca.to_vec()).collect();
    let mut config = ProxyConfig {
        https: Some(https),
        ..ProxyConfig::default()
    };
    adjust(&mut config);
    let store = CaptureStore::open(CaptureConfig {
        directory: directory(test),
        ..CaptureConfig::default()
    })
    .await
    .unwrap();
    let proxy = Proxy::start_with(LOOPBACK.parse().unwrap(), config, store)
        .await
        .unwrap();
    (proxy, root)
}

/// Envía `CONNECT` y devuelve la cabecera de la respuesta con el socket listo para el TLS.
async fn connect(proxy: &Proxy, target: &str) -> (String, TcpStream) {
    let mut stream = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    timeout(LIMIT, async {
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
    })
    .await
    .expect("el proxy no respondió al CONNECT");
    (String::from_utf8(head).unwrap(), stream)
}

/// Handshake TLS de un cliente que solo confía en `root`.
async fn handshake(
    stream: TcpStream,
    host: &str,
    root: &CertificateDer<'static>,
    alpn: &[&str],
) -> io::Result<TlsStream<TcpStream>> {
    let mut roots = RootCertStore::empty();
    roots.add(root.clone()).unwrap();
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|name| name.as_bytes().to_vec()).collect();
    let name = ServerName::try_from(host.to_owned()).unwrap();
    timeout(
        LIMIT,
        TlsConnector::from(Arc::new(config)).connect(name, stream),
    )
    .await
    .expect("el handshake no terminó")
}

async fn open(
    proxy: &Proxy,
    target: &str,
    root: &CertificateDer<'static>,
    alpn: &[&str],
) -> TlsStream<TcpStream> {
    let (head, stream) = connect(proxy, target).await;
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    let host = target.rsplit_once(':').unwrap().0;
    handshake(stream, host, root, alpn).await.unwrap()
}

fn leaf(stream: &TlsStream<TcpStream>) -> CertificateDer<'static> {
    stream.get_ref().1.peer_certificates().unwrap()[0]
        .clone()
        .into_owned()
}

/// Envía una petición con `Connection: close` y lee la respuesta entera.
async fn exchange(mut stream: TlsStream<TcpStream>, target: &str, host: &str) -> String {
    let request = format!("GET {target} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(LIMIT, stream.read_to_string(&mut response))
        .await
        .expect("el proxy no cerró la conexión")
        .unwrap();
    response
}

async fn next(events: &mut broadcast::Receiver<CaptureEvent>) -> CaptureEvent {
    timeout(LIMIT, events.recv())
        .await
        .expect("no llegó el evento")
        .unwrap()
}

async fn finished(store: &CaptureStore) -> ExchangeSummary {
    timeout(LIMIT, async {
        loop {
            if let [summary] = store.list_summaries().as_slice()
                && summary.state != ExchangeState::InProgress
            {
                return summary.clone();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("el intercambio no terminó")
}

#[tokio::test]
async fn https_exchange_is_streamed_and_captured() {
    let mut origin = Origin::start().await;
    let (proxy, root) = start("https_exchange", Some(&origin.ca)).await;
    let host = origin.addr.to_string();
    let stream = open(&proxy, &host, &root, &["http/1.1"]).await;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake::<_, Full<Bytes>>(TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(connection);

    let request = Request::post("/login?access_token=secreto&page=2")
        .header(HOST, &host)
        .header("authorization", "Bearer s3creto")
        .body(Full::new(Bytes::from("hola")))
        .unwrap();
    origin.chunks.send("uno,").unwrap();
    let response = timeout(LIMIT, sender.send_request(request))
        .await
        .expect("no llegó la respuesta")
        .unwrap();
    assert_eq!(response.status(), 201);
    assert_eq!(response.headers()["x-origen"], "1");
    let mut body = response.into_body();
    // El segundo trozo no existe todavía: si el proxy esperase al final, esto no llegaría nunca.
    let first = timeout(LIMIT, body.frame())
        .await
        .expect("la respuesta no llega en streaming")
        .unwrap()
        .unwrap();
    assert_eq!(first.into_data().unwrap(), "uno,");
    origin.chunks.send("dos").unwrap();
    drop(origin.chunks);
    assert_eq!(body.collect().await.unwrap().to_bytes(), "dos");

    let seen = origin.seen.recv().await.unwrap();
    assert_eq!(
        seen.request.uri(),
        "/login?access_token=secreto&page=2",
        "la redacción no puede alterar el tráfico"
    );
    assert_eq!(seen.request.headers()[HOST], host);
    assert_eq!(seen.request.headers()["authorization"], "Bearer s3creto");
    assert_eq!(seen.body, "hola");

    let summary = finished(proxy.captures()).await;
    assert_eq!(summary.scheme, Scheme::Https);
    assert_eq!(summary.scheme.to_string(), "https");
    assert_eq!(summary.protocol, Protocol::Http11);
    assert_eq!(summary.method, "POST");
    assert_eq!(summary.host, host);
    assert_eq!(summary.path, "/login?access_token=[REDACTADO]&page=2");
    assert_eq!(summary.status, Some(201));
    assert_eq!(summary.state, ExchangeState::Completed);
    let detail = proxy.captures().get_detail(summary.id).unwrap();
    assert_eq!(detail.request_body.preview(), b"hola");
    assert_eq!(detail.response_body.preview(), b"uno,dos");
    assert!(!format!("{detail:?}").contains("s3creto"), "{detail:?}");
}

#[tokio::test]
async fn leaf_certificate_is_reused_per_host() {
    let (proxy, root) = start("leaf_reuse", None).await;

    let first = leaf(&open(&proxy, "example.com:443", &root, &[]).await);
    let again = leaf(&open(&proxy, "EXAMPLE.com.:8443", &root, &[]).await);
    let other = leaf(&open(&proxy, "otro.example.com:443", &root, &[]).await);

    assert_eq!(first, again);
    assert_ne!(first, other);
}

#[tokio::test]
async fn bypassed_host_is_not_intercepted() {
    let origin = Origin::start().await;
    drop(origin.chunks);
    let (proxy, root) = start_with("bypass", Some(&origin.ca), |config| {
        config.https.as_mut().unwrap().bypass_hosts = vec!["127.0.0.1".to_owned()];
    })
    .await;
    let host = origin.addr.to_string();

    // El cliente confía en la CA del origen y no en la de Portcraft.
    let stream = open(&proxy, &host, &origin.ca, &[]).await;
    assert!(
        exchange(stream, "/", &host)
            .await
            .starts_with("HTTP/1.1 201 ")
    );
    assert!(proxy.captures().list_summaries().is_empty());

    let (_, stream) = connect(&proxy, &host).await;
    assert!(handshake(stream, "127.0.0.1", &root, &[]).await.is_err());
}

/// Un host excluido se puede escribir como en una URL, con mayúsculas o con el punto final.
#[tokio::test]
async fn bypass_hosts_match_however_they_are_written() {
    // Atado y sin escuchar: si solo se cerrara, el puerto podría acabar en el origen de otro test.
    let reserved = TcpSocket::new_v4().unwrap();
    reserved.bind(LOOPBACK.parse().unwrap()).unwrap();
    let closed = reserved.local_addr().unwrap().port();
    let (proxy, _) = start_with("bypass_spelling", None, |config| {
        config.connect_timeout = Duration::from_millis(200);
        config.https.as_mut().unwrap().bypass_hosts =
            vec!["[::1]".to_owned(), "LocalHost.".to_owned()];
    })
    .await;

    for host in ["[::1]", "localhost"] {
        let (head, _) = connect(&proxy, &format!("{host}:{closed}")).await;
        // Un host excluido se conecta antes de responder y aquí falla. Uno interceptado, no.
        assert!(head.starts_with("HTTP/1.1 50"), "{host}: {head}");
    }
}

/// Sin una CA que el cliente conozca, interceptar solo rompería las conexiones.
#[tokio::test]
async fn without_https_config_connect_is_a_plain_tunnel() {
    let origin = Origin::start().await;
    drop(origin.chunks);
    let proxy = Proxy::start(LOOPBACK.parse().unwrap()).await.unwrap();
    let host = origin.addr.to_string();

    let stream = open(&proxy, &host, &origin.ca, &[]).await;
    assert!(
        exchange(stream, "/", &host)
            .await
            .starts_with("HTTP/1.1 201 ")
    );
    assert!(proxy.captures().list_summaries().is_empty());
}

/// Un cliente puede enviar el principio de lo que va por el túnel sin esperar al 200.
#[tokio::test]
async fn bytes_sent_along_with_the_connect_reach_the_origin() {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let proxy = Proxy::start(LOOPBACK.parse().unwrap()).await.unwrap();
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!("CONNECT {addr} HTTP/1.1\r\nHost: {addr}\r\n\r\nhola");
    client.write_all(request.as_bytes()).await.unwrap();

    let (mut origin, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    let mut received = [0; 4];
    timeout(LIMIT, origin.read_exact(&mut received))
        .await
        .expect("se perdió lo que llegó con el CONNECT")
        .unwrap();
    assert_eq!(&received, b"hola");
}

/// Portcraft oculta el certificado del origen al cliente, así que tiene que verificarlo él.
#[tokio::test]
async fn untrusted_origin_gets_502() {
    let mut origin = Origin::start().await;
    let (proxy, root) = start("untrusted", None).await;
    let host = origin.addr.to_string();

    let response = exchange(open(&proxy, &host, &root, &[]).await, "/", &host).await;
    assert!(response.starts_with("HTTP/1.1 502 "), "{response}");
    assert!(response.contains("certificate"), "{response}");
    assert!(
        origin.seen.try_recv().is_err(),
        "la petición llegó al origen"
    );
    let summary = finished(proxy.captures()).await;
    assert_eq!(summary.status, Some(502));
    assert!(matches!(summary.state, ExchangeState::Failed(_)));
}

/// El cliente habla HTTP/2 y el origen HTTP/1.1: la traducción no puede perder nada.
#[tokio::test]
async fn http2_client_is_translated_to_http1() {
    let mut origin = Origin::start().await;
    let (proxy, root) = start("http2", Some(&origin.ca)).await;
    let host = origin.addr.to_string();
    let stream = open(&proxy, &host, &root, &["h2", "http/1.1"]).await;
    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    let (mut sender, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(connection);

    // HTTP/1.1 deja pasar cabeceras así de grandes; con HTTP/2 no pueden dar un 431.
    let large_cookie = format!("a={}", "x".repeat(100 * 1024));
    // Sin longitud conocida, el cuerpo de un GET se perdería al pasar a HTTP/1.1.
    let (body, chunks) = mpsc::channel(1);
    body.send(Ok(Frame::data(Bytes::from("cuerpo"))))
        .await
        .unwrap();
    drop(body);
    let request = Request::get(format!("https://{host}/h2?x=1"))
        .version(Version::HTTP_2)
        .header(COOKIE, &large_cookie)
        .header(COOKIE, "b=2")
        .body(Receiver(chunks))
        .unwrap();
    origin.chunks.send("ok").unwrap();
    drop(origin.chunks);
    let response = timeout(LIMIT, sender.send_request(request))
        .await
        .expect("no llegó la respuesta")
        .unwrap();
    assert_eq!(response.status(), 201);
    assert_eq!(response.version(), Version::HTTP_2);
    assert!(!response.headers().contains_key(TRANSFER_ENCODING));
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "ok"
    );

    let seen = origin.seen.recv().await.unwrap();
    assert_eq!(seen.request.version(), Version::HTTP_11);
    assert_eq!(seen.request.uri(), "/h2?x=1");
    assert_eq!(seen.request.headers()[HOST], host);
    // En HTTP/1.1 solo puede haber una cabecera Cookie (RFC 9113 §8.2.3).
    let cookies: Vec<_> = seen.request.headers().get_all(COOKIE).iter().collect();
    assert_eq!(cookies, [&*format!("{large_cookie}; b=2")]);
    assert_eq!(seen.body, "cuerpo");

    let summary = finished(proxy.captures()).await;
    assert_eq!(summary.scheme, Scheme::Https);
    assert_eq!(summary.protocol, Protocol::Http2);
    assert_eq!(summary.protocol.to_string(), "HTTP/2");
    assert_eq!(summary.path, "/h2?x=1");
}

/// Como `curl -H "Host: tienda.example" https://127.0.0.1/` para probar un host virtual.
#[tokio::test]
async fn client_can_choose_the_host_header() {
    let mut origin = Origin::start().await;
    drop(origin.chunks);
    let (proxy, root) = start("virtual_host", Some(&origin.ca)).await;
    let host = origin.addr.to_string();

    let stream = open(&proxy, &host, &root, &[]).await;
    let response = exchange(stream, "/", "tienda.example").await;
    assert!(response.starts_with("HTTP/1.1 201 "), "{response}");
    let seen = origin.seen.recv().await.unwrap();
    assert_eq!(seen.request.headers()[HOST], "tienda.example");
    assert_eq!(finished(proxy.captures()).await.host, host);
}

#[tokio::test]
async fn invalid_tunnels_get_an_error_response() {
    // Atado y sin escuchar: si solo se cerrara, el puerto podría acabar en el origen de otro test.
    let reserved = TcpSocket::new_v4().unwrap();
    reserved.bind(LOOPBACK.parse().unwrap()).unwrap();
    let closed = reserved.local_addr().unwrap();
    let (proxy, _) = start_with("invalid_tunnels", None, |config| {
        config.https.as_mut().unwrap().bypass_hosts = vec!["127.0.0.1".to_owned()];
    })
    .await;

    for (target, status) in [
        ("example.com", 400),
        ("user@example.com:443", 400),
        (&closed.to_string(), 502),
    ] {
        let (head, _) = connect(&proxy, target).await;
        assert!(
            head.starts_with(&format!("HTTP/1.1 {status} ")),
            "{target}: {head}"
        );
    }
}

/// `connect_timeout` incluye el handshake: un origen que acepta y calla no retiene la petición.
#[tokio::test]
async fn origin_that_never_finishes_the_handshake_gets_504() {
    let silent = TcpListener::bind(LOOPBACK).await.unwrap();
    let host = silent.local_addr().unwrap().to_string();
    let (proxy, root) = start_with("silent_handshake", None, |config| {
        config.connect_timeout = Duration::from_millis(500);
    })
    .await;

    let response = exchange(open(&proxy, &host, &root, &[]).await, "/", &host).await;
    assert!(response.starts_with("HTTP/1.1 504 "), "{response}");
}

/// Un cliente que abre el túnel y no empieza el TLS ocuparía su plaza para siempre.
#[tokio::test]
async fn client_that_never_starts_the_handshake_is_disconnected() {
    let (proxy, _) = start_with("silent_client", None, |config| {
        config.connect_timeout = Duration::from_millis(300);
    })
    .await;
    let (head, mut stream) = connect(&proxy, "example.com:443").await;
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");

    let closed = timeout(LIMIT, stream.read(&mut [0; 1]))
        .await
        .expect("el proxy no cerró la conexión");
    assert!(!matches!(closed, Ok(1..)), "{closed:?}");
}

/// Cancelar un stream HTTP/2 o cerrar la conexión tiene que soltar la petición al origen, que si no
/// seguiría en curso hasta agotar los dos minutos de `response_timeout`.
#[tokio::test]
async fn http2_client_that_leaves_ends_its_exchanges() {
    let (addr, ca) = silent_origin().await;
    let (proxy, root) = start("http2_leaves", Some(&ca)).await;
    let mut events = proxy.captures().subscribe();
    let stream = open(&proxy, &addr.to_string(), &root, &["h2"]).await;
    let (sender, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
            .await
            .unwrap();
    let connection = tokio::spawn(connection);
    let send = || {
        let request = Request::get(format!("https://{addr}/"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let mut sender = sender.clone();
        tokio::spawn(async move { sender.send_request(request).await })
    };

    let cancelled = send();
    assert!(matches!(next(&mut events).await, CaptureEvent::Started(_)));
    cancelled.abort();
    assert!(matches!(next(&mut events).await, CaptureEvent::Failed(_)));

    let _abandoned = send();
    assert!(matches!(next(&mut events).await, CaptureEvent::Started(_)));
    connection.abort();
    assert!(matches!(next(&mut events).await, CaptureEvent::Failed(_)));
}

/// Cada petición puede abrir su propia conexión con el origen. El límite tiene que valer también para
/// un cliente que no haga caso del que anuncia el proxy, y por eso este escribe los frames a mano.
#[tokio::test]
async fn http2_streams_per_connection_are_limited() {
    const MAX_STREAMS: u32 = 128;
    const RST_STREAM: u8 = 3;
    const REFUSED_STREAM: u32 = 7;
    // Nadie acepta sus conexiones: las peticiones siguen en curso durante todo el test.
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let host = origin.local_addr().unwrap().to_string();
    let (proxy, root) = start("http2_streams", None).await;
    let mut events = proxy.captures().subscribe();
    let mut stream = open(&proxy, &host, &root, &["h2"]).await;

    // El saludo de HTTP/2 con un SETTINGS vacío y, por cada petición, un HEADERS que la termina.
    let mut sent = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0".to_vec();
    let length = u8::try_from(host.len()).unwrap();
    // GET, https y `/` por su índice en la tabla de HPACK, y `:authority` sin comprimir.
    let headers = [&[0x82, 0x87, 0x84, 0x01, length], host.as_bytes()].concat();
    for n in 0..=MAX_STREAMS {
        sent.extend([0, 0, length + 5, 0x01, 0x05]);
        sent.extend((2 * n + 1).to_be_bytes());
        sent.extend(&headers);
    }
    stream.write_all(&sent).await.unwrap();

    let refused = timeout(LIMIT, async {
        loop {
            // Longitud (3 bytes), tipo, flags y número de stream (4 bytes).
            let mut head = [0; 9];
            stream.read_exact(&mut head).await.unwrap();
            let [_, high, low, kind, _, id @ ..] = head;
            let mut payload = vec![0; usize::from(u16::from_be_bytes([high, low]))];
            stream.read_exact(&mut payload).await.unwrap();
            if kind == RST_STREAM {
                return (u32::from_be_bytes(id), payload);
            }
        }
    })
    .await
    .expect("el proxy aceptó todas las peticiones");
    // Solo se rechaza la última.
    assert_eq!(
        refused,
        (2 * MAX_STREAMS + 1, REFUSED_STREAM.to_be_bytes().to_vec())
    );
    for _ in 0..MAX_STREAMS {
        assert!(matches!(next(&mut events).await, CaptureEvent::Started(_)));
    }
    assert!(events.try_recv().is_err());
}

/// El TLS guarda datos pendientes de enviar: el plazo de escritura tiene que contar también esos.
#[tokio::test]
async fn origin_that_stops_reading_an_upload_does_not_keep_the_exchange_open() {
    let (addr, ca) = silent_origin().await;
    let (proxy, root) = start_with("stalled_tls_upload", Some(&ca), |config| {
        config.response_timeout = Duration::from_millis(500);
    })
    .await;
    let mut events = proxy.captures().subscribe();
    let stream = open(&proxy, &addr.to_string(), &root, &["http/1.1"]).await;
    let (mut read, mut write) = tokio::io::split(stream);
    let upload = tokio::spawn(async move {
        let head = format!("POST / HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 50000000\r\n\r\n");
        write.write_all(head.as_bytes()).await.unwrap();
        while write.write_all(&[b'x'; 64 * 1024]).await.is_ok() {}
    });

    let mut status = [0; 12];
    timeout(LIMIT, read.read_exact(&mut status))
        .await
        .expect("no llegó la respuesta")
        .unwrap();
    assert_eq!(&status, b"HTTP/1.1 504");
    upload.abort();
    assert!(matches!(next(&mut events).await, CaptureEvent::Started(_)));
    let CaptureEvent::Failed(summary) = next(&mut events).await else {
        panic!("una subida que nadie leyó no es un intercambio completo");
    };
    assert_eq!(summary.status, Some(504));
}

/// Cerrar la aplicación no puede esperar a los dos segundos de gracia si no hay nada en curso.
#[tokio::test]
async fn idle_tunnels_close_immediately() {
    let origin = Origin::start().await;
    let (proxy, root) = start_with("idle_tunnels", Some(&origin.ca), |config| {
        config.https.as_mut().unwrap().bypass_hosts = vec!["localhost".to_owned()];
    })
    .await;
    let (head, mut bypassed) = connect(&proxy, &format!("localhost:{}", origin.addr.port())).await;
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    let (_, mut before_tls) = connect(&proxy, "example.com:443").await;
    let mut intercepted = open(&proxy, "example.com:443", &root, &["http/1.1"]).await;

    timeout(Duration::from_secs(1), proxy.shutdown())
        .await
        .expect("shutdown espera a túneles sin nada en curso")
        .unwrap();
    for closed in [
        timeout(LIMIT, bypassed.read(&mut [0; 1])).await,
        timeout(LIMIT, before_tls.read(&mut [0; 1])).await,
        timeout(LIMIT, intercepted.read(&mut [0; 1])).await,
    ] {
        assert!(!matches!(closed.expect("sigue abierto"), Ok(1..)));
    }
}

#[tokio::test]
async fn endless_http2_stream_does_not_block_shutdown() {
    let origin = Origin::start().await;
    let (proxy, root) = start("endless_stream", Some(&origin.ca)).await;
    let stream = open(&proxy, &origin.addr.to_string(), &root, &["h2"]).await;
    let (mut sender, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
            .await
            .unwrap();
    let connection = tokio::spawn(connection);
    origin.chunks.send("data: 1\n\n").unwrap();
    let request = Request::get(format!("https://{}/", origin.addr))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mut response = timeout(LIMIT, sender.send_request(request))
        .await
        .expect("no llegó la respuesta")
        .unwrap();
    timeout(LIMIT, response.body_mut().frame())
        .await
        .expect("no llegó el evento")
        .unwrap()
        .unwrap();

    let store = proxy.captures().clone();
    timeout(LIMIT, proxy.shutdown())
        .await
        .expect("shutdown espera a un stream que no termina")
        .unwrap();
    let _ = timeout(LIMIT, connection)
        .await
        .expect("la conexión HTTP/2 sigue abierta");
    // Cada stream HTTP/2 es una tarea aparte, que también tiene que haber terminado.
    assert!(matches!(
        finished(&store).await.state,
        ExchangeState::Failed(_)
    ));
}

#[tokio::test]
async fn authority_persists_with_the_key_encrypted() {
    let directory = directory("authority");
    // Dos arranques simultáneos no pueden acabar con dos CA distintas.
    let (first, second) = tokio::join!(
        CertificateAuthority::load_or_create(directory.clone()),
        CertificateAuthority::load_or_create(directory.clone()),
    );
    let first = first.unwrap();
    assert_eq!(first.certificate_der(), second.unwrap().certificate_der());
    let reopened = CertificateAuthority::load_or_create(directory.clone())
        .await
        .unwrap();
    assert_eq!(first.certificate_der(), reopened.certificate_der());
    assert_ne!(
        first.certificate_der(),
        CertificateAuthority::generate().unwrap().certificate_der(),
        "cada instalación necesita su propia CA"
    );

    let files: Vec<_> = fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(files.len(), 1, "{files:?}");
    let stored = fs::read(&files[0]).unwrap();
    for text in [&b"PRIVATE KEY"[..], b"CERTIFICATE"] {
        assert!(!stored.windows(text.len()).any(|window| window == text));
    }

    let exported = directory.join("ca.crt");
    first.export_certificate(&exported).unwrap();
    let exported = fs::read_to_string(exported).unwrap();
    assert!(exported.starts_with("-----BEGIN CERTIFICATE-----"));
    assert!(!exported.contains("PRIVATE KEY"));

    // El certificado que ya instaló el usuario dejaría de valer: mejor un error que otra CA.
    fs::write(&files[0], "dañado").unwrap();
    assert!(
        CertificateAuthority::load_or_create(directory)
            .await
            .is_err()
    );
    assert_eq!(fs::read(&files[0]).unwrap(), "dañado".as_bytes());
}

/// Una CA cargada del disco tiene que firmar certificados que valide quien instaló la original.
#[tokio::test]
async fn reloaded_authority_signs_for_the_installed_certificate() {
    let directory = directory("reloaded_authority");
    let created = CertificateAuthority::load_or_create(directory.clone())
        .await
        .unwrap();
    let root = CertificateDer::from(created.certificate_der().to_vec());
    let reloaded = CertificateAuthority::load_or_create(directory)
        .await
        .unwrap();
    let (proxy, _) = start_with("reloaded_capture", None, |config| {
        config.https = Some(HttpsConfig::new(reloaded));
    })
    .await;

    open(&proxy, "example.com:443", &root, &[]).await;
    open(&proxy, "127.0.0.1:443", &root, &[]).await;
}
