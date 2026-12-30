//! Contrato de los WebSocket y de los streams SSE.
//!
//! 1. Un WebSocket funciona a través del proxy como sin él, por cualquiera de los caminos que usan
//!    los clientes: con la URL completa, dentro de un `CONNECT` en claro y cifrado.
//! 2. Sus mensajes se capturan mientras la conexión sigue abierta, sin las credenciales del
//!    handshake y con un límite de memoria que no afecta al tráfico.
//! 3. Un frame mal formado no provoca un panic: los dos lados reciben un cierre con su código.
//! 4. Cada evento SSE llega al cliente antes de que el origen envíe el siguiente, y se captura sin
//!    esperar al final del stream.
//!
//! El resto son casos límite: pings, compresión, desconexiones, handshakes rechazados y cierre.

use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Empty};
use hyper::{
    Request, Response, Version,
    body::{Bytes, Incoming},
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use proxy_core::{
    BodyPolicy, CaptureConfig, CaptureEvent, CaptureStore, CertificateAuthority, Direction,
    ExchangeDetail, ExchangeState, ExchangeSummary, HttpsConfig, MessageKind, Proxy, ProxyConfig,
    REDACTED, Scheme, StreamKind, StreamMessage,
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::{CryptoProvider, ring},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async, client_async,
    tungstenite::{
        self, Message,
        protocol::{CloseFrame, Role, frame::coding::CloseCode},
    },
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);
const KB: usize = 1024;

/// Clave y respuesta de ejemplo del RFC 6455 §1.3.
const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";
const ACCEPT: &str = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=";

/// Conexión con o sin TLS.
trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

type Io = Box<dyn Stream>;
type Socket = WebSocketStream<Io>;

/// Camino por el que un cliente llega al origen.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Route {
    /// `GET http://…` dirigido al proxy, como hacen algunas bibliotecas con `ws://`.
    Absolute,
    /// `CONNECT` y dentro HTTP en claro, como hacen los navegadores con `ws://`.
    Tunnel,
    /// Lo mismo con la interceptación de HTTPS activada.
    TunnelWithCa,
    /// `CONNECT` y dentro TLS: `wss://`.
    Tls,
}

const ROUTES: [Route; 4] = [
    Route::Absolute,
    Route::Tunnel,
    Route::TunnelWithCa,
    Route::Tls,
];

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

/// Carpeta vacía y propia de cada test.
fn directory(test: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("4a_{test}"));
    let _ = fs::remove_dir_all(&directory);
    directory
}

/// Un proxy, un origen y el camino que lleva del uno al otro. El test atiende las conexiones del
/// origen, así que decide qué se envía y cuándo.
struct Setup {
    proxy: Proxy,
    store: CaptureStore,
    route: Route,
    /// Raíz en la que confía el cliente cuando el camino es [`Route::Tls`].
    root: CertificateDer<'static>,
    origin: TcpListener,
    origin_tls: Option<TlsAcceptor>,
}

impl Setup {
    async fn start(test: &str, route: Route) -> Self {
        Self::start_with(test, route, |_| {}).await
    }

    async fn start_with(test: &str, route: Route, adjust: impl FnOnce(&mut CaptureConfig)) -> Self {
        let (origin_ca, acceptor) = origin_tls();
        let ca = CertificateAuthority::generate().unwrap();
        let root = CertificateDer::from(ca.certificate_der().to_vec());
        let mut https = HttpsConfig::new(ca);
        https.extra_origin_roots = vec![origin_ca.to_vec()];
        let intercepts = matches!(route, Route::TunnelWithCa | Route::Tls);
        let mut capture = CaptureConfig {
            directory: directory(test),
            ..CaptureConfig::default()
        };
        adjust(&mut capture);
        let store = CaptureStore::open(capture).await.unwrap();
        let proxy = Proxy::start_with(
            LOOPBACK.parse().unwrap(),
            ProxyConfig {
                https: intercepts.then_some(https),
                ..ProxyConfig::default()
            },
            store.clone(),
        )
        .await
        .unwrap();
        Self {
            proxy,
            store,
            route,
            root,
            origin: TcpListener::bind(LOOPBACK).await.unwrap(),
            origin_tls: (route == Route::Tls).then_some(acceptor),
        }
    }

    fn addr(&self) -> SocketAddr {
        self.origin.local_addr().unwrap()
    }

    /// Lo que va en la primera línea de la petición para pedir `path`.
    fn target(&self, path: &str) -> String {
        match self.route {
            Route::Absolute => format!("http://{}{path}", self.addr()),
            Route::Tunnel | Route::TunnelWithCa | Route::Tls => path.to_owned(),
        }
    }

    /// Conexión de un cliente, lista para enviar la petición. `alpn` solo cuenta con TLS.
    async fn connect(&self, alpn: &str) -> Io {
        let mut stream = TcpStream::connect(self.proxy.local_addr()).await.unwrap();
        if self.route == Route::Absolute {
            return Box::new(stream);
        }
        let addr = self.addr();
        let request = format!("CONNECT {addr} HTTP/1.1\r\nHost: {addr}\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let head = read_head(&mut stream).await;
        assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
        if self.route != Route::Tls {
            return Box::new(stream);
        }
        let mut roots = RootCertStore::empty();
        roots.add(self.root.clone()).unwrap();
        let mut config = ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![alpn.as_bytes().to_vec()];
        let name = ServerName::try_from("127.0.0.1").unwrap();
        let connector = TlsConnector::from(Arc::new(config));
        let stream = timeout(LIMIT, connector.connect(name, stream))
            .await
            .expect("el handshake no terminó")
            .unwrap();
        assert_eq!(
            stream.get_ref().1.alpn_protocol(),
            Some(alpn.as_bytes()),
            "el proxy no aceptó {alpn}"
        );
        Box::new(stream)
    }

    /// Siguiente conexión que abre el proxy con el origen.
    async fn accept(&self) -> Io {
        timeout(LIMIT, async {
            let (stream, _) = self.origin.accept().await.unwrap();
            match &self.origin_tls {
                Some(acceptor) => Box::new(acceptor.accept(stream).await.unwrap()) as Io,
                None => Box::new(stream),
            }
        })
        .await
        .expect("la petición no llegó al origen")
    }

    /// Petición de WebSocket. `headers` son las que se añaden, con su `\r\n`.
    fn handshake(&self, path: &str, headers: &str) -> String {
        format!(
            "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive, Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {KEY}\r\n\
             {headers}\r\n",
            self.target(path),
            self.addr(),
        )
    }

    /// Abre un WebSocket de punta a punta con un servidor de verdad en el origen.
    async fn open(&self, path: &str, headers: &str) -> Session {
        let client = async {
            let mut stream = self.connect("http/1.1").await;
            let request = self.handshake(path, headers);
            stream.write_all(request.as_bytes()).await.unwrap();
            let head = read_head(&mut stream).await;
            assert!(
                head.starts_with("HTTP/1.1 101 "),
                "{:?}: {head}",
                self.route
            );
            assert!(head.contains(ACCEPT), "{head}");
            (head, socket(stream, Role::Client).await)
        };
        let server = async {
            let mut request = None;
            let save = |received: &Request<()>, response| {
                request = Some(received.clone());
                Ok(response)
            };
            let server = accept_hdr_async(self.accept().await, save).await.unwrap();
            (request.unwrap(), server)
        };
        let ((response, client), (request, server)) =
            timeout(LIMIT, async { tokio::join!(client, server) })
                .await
                .expect("el handshake no terminó");
        Session {
            client,
            server,
            request,
            response,
        }
    }

    /// Petición normal con un cliente de verdad. Cada llamada usa su propia conexión.
    async fn get(&self, version: Version, path: &str) -> Response<Incoming> {
        let http2 = version == Version::HTTP_2;
        let stream = self.connect(if http2 { "h2" } else { "http/1.1" }).await;
        let io = TokioIo::new(stream);
        let addr = self.addr();
        let request = Request::get(if http2 {
            format!("https://{addr}{path}")
        } else {
            self.target(path)
        })
        .version(version)
        .header("host", addr.to_string())
        .body(Empty::<Bytes>::new())
        .unwrap();
        let response = if http2 {
            let (mut sender, connection) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
                    .await
                    .unwrap();
            tokio::spawn(connection);
            timeout(LIMIT, sender.send_request(request)).await
        } else {
            let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await.unwrap();
            tokio::spawn(connection);
            timeout(LIMIT, sender.send_request(request)).await
        };
        response.expect("no llegó la respuesta").unwrap()
    }

    /// El intercambio más reciente.
    fn last(&self) -> ExchangeSummary {
        self.store.list_summaries().pop().expect("no hay capturas")
    }

    fn detail(&self) -> ExchangeDetail {
        self.store.get_detail(self.last().id).unwrap()
    }

    /// Mensajes que se conservan del intercambio más reciente.
    fn messages(&self) -> Vec<StreamMessage> {
        let messages = self.store.get_messages(self.last().id, 0).unwrap();
        // La posición de cada mensaje permite pedir solo los que faltan.
        for (message, index) in messages.messages.iter().zip(messages.dropped..) {
            assert_eq!(message.index, index);
        }
        messages.messages
    }

    async fn finished(&self) -> ExchangeSummary {
        timeout(LIMIT, async {
            loop {
                let last = self.last();
                if last.state != ExchangeState::InProgress {
                    return last;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("el intercambio no terminó")
    }
}

/// Los dos extremos de un WebSocket abierto a través del proxy.
struct Session {
    client: Socket,
    server: Socket,
    /// Petición como llegó al origen.
    request: Request<()>,
    /// Cabecera de la respuesta como llegó al cliente.
    response: String,
}

async fn socket(stream: Io, role: Role) -> Socket {
    WebSocketStream::from_raw_socket(stream, role, None).await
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

async fn receive(socket: &mut Socket) -> Message {
    timeout(LIMIT, socket.next())
        .await
        .expect("no llegó el mensaje")
        .expect("se cerró la conexión")
        .unwrap()
}

/// Comprueba que la conexión termina sin más mensajes.
async fn ended(socket: &mut Socket) {
    let end = timeout(LIMIT, socket.next())
        .await
        .expect("la conexión sigue abierta");
    assert!(!matches!(end, Some(Ok(_))), "{end:?}");
}

fn close(code: CloseCode, reason: &'static str) -> Message {
    Message::Close(Some(CloseFrame {
        code,
        reason: reason.into(),
    }))
}

fn close_code(message: &Message) -> Option<u16> {
    match message {
        Message::Close(frame) => frame.as_ref().map(|frame| frame.code.into()),
        _ => panic!("no es un cierre: {message:?}"),
    }
}

/// Lo que se compara de un mensaje capturado.
fn seen(message: &StreamMessage) -> (Direction, MessageKind, String, u64) {
    (
        message.direction,
        message.kind.clone(),
        String::from_utf8_lossy(&message.data).into_owned(),
        message.size,
    )
}

#[tokio::test]
async fn websockets_are_relayed_and_captured_on_every_route() {
    for route in ROUTES {
        let setup = Setup::start(&format!("routes_{route:?}"), route).await;
        let mut events = setup.store.subscribe();
        let mut session = setup
            .open("/chat?sala=1", "Origin: https://app.example\r\n")
            .await;
        assert_eq!(session.request.uri(), "/chat?sala=1");
        assert_eq!(
            session.request.headers()["host"],
            setup.addr().to_string(),
            "{route:?}"
        );
        assert_eq!(session.request.headers()["origin"], "https://app.example");

        session.client.send(Message::text("hola")).await.unwrap();
        assert_eq!(receive(&mut session.server).await, Message::text("hola"));
        let binary = Message::binary(vec![0, 255, 1]);
        session.server.send(binary.clone()).await.unwrap();
        assert_eq!(receive(&mut session.client).await, binary);

        // Nadie ha cerrado todavía: lo que ya pasó tiene que estar en la captura.
        let summary = setup.last();
        assert_eq!(summary.state, ExchangeState::InProgress);
        assert_eq!(summary.stream, Some(StreamKind::WebSocket));
        assert_eq!(summary.status, Some(101));
        assert_eq!(summary.path, "/chat?sala=1");
        assert_eq!(summary.host, setup.addr().to_string());
        let scheme = if route == Route::Tls {
            Scheme::Https
        } else {
            Scheme::Http
        };
        assert_eq!(summary.scheme, scheme, "{route:?}");
        assert_eq!((summary.request_size, summary.response_size), (4, 3));
        assert_eq!(setup.store.get_summary(summary.id), Some(summary));

        session
            .client
            .send(close(CloseCode::Normal, "fin"))
            .await
            .unwrap();
        let closed = close(CloseCode::Normal, "fin");
        assert_eq!(receive(&mut session.server).await, closed);
        ended(&mut session.server).await;
        assert_eq!(receive(&mut session.client).await, closed);
        ended(&mut session.client).await;
        assert_eq!(setup.finished().await.state, ExchangeState::Completed);

        let messages: Vec<_> = setup.messages().iter().map(seen).collect();
        let fin = MessageKind::Close(Some(1000));
        assert_eq!(
            messages,
            [
                (Direction::Sent, MessageKind::Text, "hola".into(), 4),
                (
                    Direction::Received,
                    MessageKind::Binary,
                    "\0�\u{1}".into(),
                    3
                ),
                (Direction::Sent, fin.clone(), "fin".into(), 3),
                (Direction::Received, fin, "fin".into(), 3),
            ],
            "{route:?}"
        );
        // Los mensajes no son eventos del store: solo se avisa del principio y del final.
        assert!(matches!(events.try_recv(), Ok(CaptureEvent::Started(_))));
        assert!(matches!(events.try_recv(), Ok(CaptureEvent::Completed(_))));
        assert!(events.try_recv().is_err());
    }
}

/// Una biblioteca comprueba el handshake entero, incluido el subprotocolo que elige el servidor.
#[tokio::test]
async fn a_strict_client_accepts_the_handshake() {
    let setup = Setup::start("strict_client", Route::Tls).await;
    let url = format!("wss://{}/graphql", setup.addr());
    let mut request = tungstenite::client::IntoClientRequest::into_client_request(url).unwrap();
    request.headers_mut().insert(
        "sec-websocket-protocol",
        "graphql-transport-ws, graphql-ws".parse().unwrap(),
    );
    let client = async {
        let stream = setup.connect("http/1.1").await;
        client_async(request, stream).await.unwrap()
    };
    let server = async {
        let choose = |_: &Request<()>, mut response: Response<()>| {
            response
                .headers_mut()
                .insert("sec-websocket-protocol", "graphql-ws".parse().unwrap());
            Ok(response)
        };
        accept_hdr_async(setup.accept().await, choose)
            .await
            .unwrap()
    };
    let ((mut client, response), mut server) = tokio::join!(client, server);
    assert_eq!(response.headers()["sec-websocket-protocol"], "graphql-ws");

    server.send(Message::text("ok")).await.unwrap();
    assert_eq!(receive(&mut client).await, Message::text("ok"));
}

/// Las credenciales de un WebSocket van donde el navegador deja ponerlas: la URL, las cookies y la
/// lista de subprotocolos. Ninguna puede quedar en la captura ni faltarle al origen.
#[tokio::test]
async fn handshake_credentials_are_redacted_but_reach_the_origin() {
    let setup = Setup::start("handshake_secrets", Route::Tls).await;
    let mut events = setup.store.subscribe();
    let headers = "Authorization: Bearer s3creto-1\r\nCookie: sid=s3creto-2\r\n\
        Sec-WebSocket-Protocol: chat, bearer, s3creto-3, openai-insecure-api-key.s3creto-4\r\n\
        Sec-WebSocket-Extensions: permessage-deflate\r\n";
    let client = async {
        let mut stream = setup.connect("http/1.1").await;
        let request = setup.handshake("/ws?token=s3creto-5&sala=2", headers);
        stream.write_all(request.as_bytes()).await.unwrap();
        (read_head(&mut stream).await, stream)
    };
    let server = async {
        let mut stream = setup.accept().await;
        let request = read_head(&mut stream).await;
        // Hay servidores que devuelven como subprotocolo elegido la propia credencial.
        let response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
             Set-Cookie: sid=s3creto-6\r\nSec-WebSocket-Protocol: s3creto-3\r\n\
             Sec-WebSocket-Accept: {ACCEPT}\r\n\r\n"
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        (request, stream)
    };
    let ((response, client), (request, server)) = tokio::join!(client, server);

    // El tráfico no cambia.
    assert!(
        request.starts_with("GET /ws?token=s3creto-5&sala=2 HTTP/1.1\r\n"),
        "{request}"
    );
    for secret in [
        "s3creto-1",
        "s3creto-2",
        "s3creto-3, openai-insecure-api-key.s3creto-4",
    ] {
        assert!(request.contains(secret), "{request}");
    }
    assert!(response.contains("sid=s3creto-6"), "{response}");
    assert!(
        response.contains("Sec-WebSocket-Protocol: s3creto-3"),
        "{response}"
    );

    let mut client = socket(client, Role::Client).await;
    let mut server = socket(server, Role::Server).await;
    let login = r#"{"type":"connection_init","payload":{"authorization":"s3creto-7"}}"#;
    client.send(Message::text(login)).await.unwrap();
    assert_eq!(receive(&mut server).await, Message::text(login));

    let detail = setup.detail();
    assert_eq!(detail.summary.path, format!("/ws?token={REDACTED}&sala=2"));
    let header = |headers: &[proxy_core::Header], name: &str| {
        let header = headers.iter().find(|header| header.name == name);
        header.unwrap().value.clone()
    };
    assert_eq!(
        header(&detail.request_headers, "sec-websocket-protocol"),
        format!("chat, bearer, {REDACTED}, openai-insecure-api-key.{REDACTED}")
    );
    assert_eq!(
        header(&detail.response_headers, "sec-websocket-protocol"),
        REDACTED
    );
    assert_eq!(
        String::from_utf8_lossy(&setup.messages()[0].data),
        login.replace("s3creto-7", "*********")
    );
    let captured = format!("{:?}{detail:?}{:?}", events.try_recv(), setup.messages());
    assert!(!captured.contains("s3creto"), "{captured}");
}

/// El proxy no sabe descomprimir los mensajes, así que ningún lado puede creer que lo ha negociado.
#[tokio::test]
async fn compression_is_not_negotiated() {
    let setup = Setup::start("no_compression", Route::Absolute).await;
    let offer = "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n";
    let session = setup.open("/", offer).await;

    assert_eq!(
        session.request.headers().get("sec-websocket-extensions"),
        None
    );
    assert!(
        !session.response.to_lowercase().contains("extensions"),
        "{}",
        session.response
    );
    // La captura enseña lo que pidió el cliente.
    let requested = setup.detail().request_headers;
    assert!(
        requested
            .iter()
            .any(|header| header.name == "sec-websocket-extensions"),
        "{requested:?}"
    );
}

/// Si contestara el proxy, un servidor colgado parecería vivo.
#[tokio::test]
async fn pings_are_answered_by_the_other_side_and_only_once() {
    let setup = Setup::start("pings", Route::Tunnel).await;
    let Session {
        mut client,
        mut server,
        ..
    } = setup.open("/", "").await;

    client.send(Message::Ping("a".into())).await.unwrap();
    let early = timeout(Duration::from_millis(200), client.next()).await;
    assert!(early.is_err(), "contestó el proxy: {early:?}");
    // El servidor contesta al leer, y su respuesta es la única que llega.
    assert_eq!(receive(&mut server).await, Message::Ping("a".into()));
    server.flush().await.unwrap();
    server.send(Message::text("fin")).await.unwrap();
    assert_eq!(receive(&mut client).await, Message::Pong("a".into()));
    assert_eq!(receive(&mut client).await, Message::text("fin"));

    server.send(Message::Ping("b".into())).await.unwrap();
    assert_eq!(receive(&mut client).await, Message::Ping("b".into()));
    client.flush().await.unwrap();
    client.send(Message::text("fin")).await.unwrap();
    assert_eq!(receive(&mut server).await, Message::Pong("b".into()));
    assert_eq!(receive(&mut server).await, Message::text("fin"));

    let kinds: Vec<_> = setup
        .messages()
        .iter()
        .map(|message| (message.direction, message.kind.clone()))
        .collect();
    assert_eq!(
        kinds,
        [
            (Direction::Sent, MessageKind::Ping),
            (Direction::Received, MessageKind::Pong),
            (Direction::Received, MessageKind::Text),
            (Direction::Received, MessageKind::Ping),
            (Direction::Sent, MessageKind::Pong),
            (Direction::Sent, MessageKind::Text),
        ]
    );
}

#[tokio::test]
async fn closes_keep_their_code_in_both_directions() {
    let setup = Setup::start("closes", Route::Absolute).await;

    // Un código de la aplicación, desde el servidor.
    let mut session = setup.open("/", "").await;
    let expired = close(CloseCode::Library(4001), "sesión caducada");
    session.server.send(expired.clone()).await.unwrap();
    assert_eq!(receive(&mut session.client).await, expired);
    ended(&mut session.client).await;
    assert_eq!(receive(&mut session.server).await, expired);
    ended(&mut session.server).await;
    assert_eq!(setup.finished().await.state, ExchangeState::Completed);

    // Un cierre sin código sigue sin tenerlo.
    let mut session = setup.open("/", "").await;
    session.client.send(Message::Close(None)).await.unwrap();
    assert_eq!(receive(&mut session.server).await, Message::Close(None));
    ended(&mut session.server).await;
    assert_eq!(receive(&mut session.client).await, Message::Close(None));
    assert_eq!(setup.finished().await.state, ExchangeState::Completed);
    assert_eq!(setup.messages()[0].kind, MessageKind::Close(None));

    // Muchos servidores cierran la conexión sin esperar respuesta: también es un cierre limpio.
    let mut session = setup.open("/", "").await;
    session
        .server
        .send(close(CloseCode::Away, ""))
        .await
        .unwrap();
    drop(session.server);
    assert_eq!(close_code(&receive(&mut session.client).await), Some(1001));
    ended(&mut session.client).await;
    assert_eq!(setup.finished().await.state, ExchangeState::Completed);
}

/// Frame de un cliente, con una máscara que no cambia los datos.
fn masked(first: u8, payload: &[u8]) -> Vec<u8> {
    let length = u8::try_from(payload.len()).unwrap();
    assert!(length < 126);
    [&[first, 0x80 | length, 0, 0, 0, 0], payload].concat()
}

#[tokio::test]
async fn malformed_frames_close_both_sides_without_a_panic() {
    let setup = Setup::start("malformed", Route::Tls).await;
    let huge = [0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    let overflow = [0xff; 8];
    let from_client = [
        ("bits reservados", masked(0xc1, b"a"), 1002),
        ("opcode reservado", masked(0x83, b""), 1002),
        ("opcode de control reservado", masked(0x8b, b""), 1002),
        ("sin máscara", vec![0x81, 1, b'a'], 1002),
        ("ping fragmentado", masked(0x09, b""), 1002),
        (
            "ping de 126 bytes",
            [&[0x89, 0xfe, 0, 126, 0, 0, 0, 0][..], &[0; 126]].concat(),
            1002,
        ),
        ("continuación de nada", masked(0x80, b"a"), 1002),
        (
            "mensaje dentro de otro",
            [masked(0x01, b"a"), masked(0x81, b"b")].concat(),
            1002,
        ),
        ("cierre de 1 byte", masked(0x88, &[3]), 1002),
        ("texto que no es UTF-8", masked(0x81, &[0xc3, 0x28]), 1007),
        (
            "texto cortado a mitad de un carácter",
            [masked(0x01, "ñ".as_bytes()), masked(0x80, &[0xc3])].concat(),
            1007,
        ),
        (
            "motivo de cierre que no es UTF-8",
            masked(0x88, &[0x03, 0xe8, 0xc3, 0x28]),
            1007,
        ),
        (
            "longitud enorme",
            [&[0x82, 0xff][..], &huge, &[0; 4]].concat(),
            1009,
        ),
        (
            "longitud que no cabe en 63 bits",
            [&[0x82, 0xff][..], &overflow, &[0; 4]].concat(),
            1009,
        ),
    ];
    let from_origin = [
        ("bits reservados", vec![0xc1, 1, b'a'], 1002),
        ("opcode reservado", vec![0x83, 0], 1002),
        ("con máscara", masked(0x81, b"a"), 1002),
        ("ping fragmentado", vec![0x09, 0], 1002),
        ("continuación de nada", vec![0x80, 1, b'a'], 1002),
        ("cierre de 1 byte", vec![0x88, 1, 3], 1002),
        ("texto que no es UTF-8", vec![0x81, 2, 0xc3, 0x28], 1007),
        ("longitud enorme", [&[0x82, 0x7f][..], &huge].concat(), 1009),
    ];
    let cases = from_client
        .into_iter()
        .map(|case| (true, case))
        .chain(from_origin.into_iter().map(|case| (false, case)));

    for (client_sends, (name, bytes, code)) in cases {
        // Siempre el mismo proxy: una conexión rota no puede afectar a las siguientes.
        let mut session = setup.open("/", "").await;
        session.client.send(Message::text("antes")).await.unwrap();
        assert_eq!(receive(&mut session.server).await, Message::text("antes"));
        let sender = if client_sends {
            &mut session.client
        } else {
            &mut session.server
        };
        sender.get_mut().write_all(&bytes).await.unwrap();
        sender.get_mut().flush().await.unwrap();

        for socket in [&mut session.client, &mut session.server] {
            let closed = receive(socket).await;
            assert_eq!(close_code(&closed), Some(code), "{name}: {closed:?}");
            ended(socket).await;
        }
        let summary = setup.finished().await;
        let ExchangeState::Failed(reason) = &summary.state else {
            panic!("{name}: {summary:?}");
        };
        let culprit = if client_sends { "cliente" } else { "origen" };
        assert!(reason.contains(culprit), "{name}: {reason}");
        assert_eq!(setup.messages().len(), 1, "{name}");
    }
}

/// Quien se va sin despedirse deja al otro lado lo mismo que sin proxy: la conexión cortada.
#[tokio::test]
async fn abrupt_disconnections_reach_the_other_side() {
    let setup = Setup::start("abrupt", Route::TunnelWithCa).await;

    let mut session = setup.open("/", "").await;
    drop(session.client);
    ended(&mut session.server).await;
    assert!(matches!(
        setup.finished().await.state,
        ExchangeState::Failed(_)
    ));

    let mut session = setup.open("/", "").await;
    // El origen muere a mitad de un frame. Lo que envió antes llega igual.
    session.server.send(Message::text("antes")).await.unwrap();
    let half = [0x82, 100, 1, 2, 3];
    session.server.get_mut().write_all(&half).await.unwrap();
    drop(session.server);
    assert_eq!(receive(&mut session.client).await, Message::text("antes"));
    ended(&mut session.client).await;
    assert!(matches!(
        setup.finished().await.state,
        ExchangeState::Failed(_)
    ));
}

/// Un origen puede contestar que no con una respuesta cualquiera, y la conexión sigue valiendo.
#[tokio::test]
async fn rejected_handshakes_are_ordinary_responses() {
    for route in ROUTES {
        let setup = Setup::start(&format!("rejected_{route:?}"), route).await;
        let mut client = setup.connect("http/1.1").await;
        let origin = async {
            // Las dos peticiones llegan por la misma conexión.
            let mut origin = setup.accept().await;
            for response in [
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: 2\r\n\r\nno",
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nsi",
            ] {
                read_head(&mut origin).await;
                origin.write_all(response.as_bytes()).await.unwrap();
                origin.flush().await.unwrap();
            }
        };
        let requests = async {
            let second = format!(
                "GET {} HTTP/1.1\r\nHost: {}\r\n\r\n",
                setup.target("/otra"),
                setup.addr()
            );
            for (request, status, expected) in [
                (setup.handshake("/ws", ""), "401", b"no"),
                (second, "200", b"si"),
            ] {
                client.write_all(request.as_bytes()).await.unwrap();
                let head = read_head(&mut client).await;
                assert!(head.starts_with(&format!("HTTP/1.1 {status} ")), "{head}");
                let mut body = [0; 2];
                client.read_exact(&mut body).await.unwrap();
                assert_eq!(&body, expected);
            }
        };
        timeout(LIMIT, async { tokio::join!(origin, requests) })
            .await
            .unwrap_or_else(|_| panic!("{route:?}: se perdió una respuesta"));

        let summaries = setup.store.list_summaries();
        let captured: Vec<_> = summaries
            .iter()
            .map(|summary| (&*summary.path, summary.status, summary.stream))
            .collect();
        assert_eq!(
            captured,
            [("/ws", Some(401), None), ("/otra", Some(200), None)],
            "{route:?}"
        );
    }
}

/// Un `101` que nadie pidió dejaría al cliente esperando HTTP en una conexión que ya no lo habla.
#[tokio::test]
async fn unrequested_protocol_switches_get_502() {
    let setup = Setup::start("unrequested_101", Route::Absolute).await;
    let origin = async {
        let mut origin = setup.accept().await;
        read_head(&mut origin).await;
        origin
            .write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: otro\r\n\r\n",
            )
            .await
            .unwrap();
        origin
    };
    let (_origin, response) = tokio::join!(origin, setup.get(Version::HTTP_11, "/"));

    assert_eq!(response.status(), 502);
    drop(response);
    let summary = setup.finished().await;
    assert_eq!((summary.status, summary.stream), (Some(502), None));
    assert!(matches!(summary.state, ExchangeState::Failed(_)));
}

/// El servidor puede hablar en cuanto acepta, sin esperar a que el cliente lo sepa.
#[tokio::test]
async fn frames_sent_along_with_the_handshake_are_not_lost() {
    let setup = Setup::start("early_frames", Route::Tls).await;
    let client = async {
        let mut stream = setup.connect("http/1.1").await;
        let request = setup.handshake("/", "");
        stream.write_all(request.as_bytes()).await.unwrap();
        read_head(&mut stream).await;
        socket(stream, Role::Client).await
    };
    let server = async {
        let mut stream = setup.accept().await;
        read_head(&mut stream).await;
        // Hay servidores que añaden una longitud, y lo que sigue no es un cuerpo.
        let mut response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
             Sec-WebSocket-Accept: {ACCEPT}\r\nContent-Length: 0\r\n\r\n"
        )
        .into_bytes();
        response.extend([0x81, 4]);
        response.extend(b"hola");
        stream.write_all(&response).await.unwrap();
        stream.flush().await.unwrap();
        stream
    };
    let (mut client, _server) = tokio::join!(client, server);
    assert_eq!(receive(&mut client).await, Message::text("hola"));
}

#[tokio::test]
async fn fragmented_messages_arrive_whole() {
    let setup = Setup::start("fragments", Route::Absolute).await;
    let mut session = setup.open("/", "").await;
    // Un frame de control puede ir entre los fragmentos.
    let frames = [
        masked(0x01, b"ho"),
        masked(0x89, b"p"),
        masked(0x00, b"la "),
        masked(0x80, "ñ".as_bytes()),
    ]
    .concat();
    // Byte a byte, como puede cortarlos la red.
    for byte in frames {
        session.client.get_mut().write_all(&[byte]).await.unwrap();
    }

    assert_eq!(
        receive(&mut session.server).await,
        Message::Ping("p".into())
    );
    assert_eq!(receive(&mut session.server).await, Message::text("hola ñ"));
}

/// Con las dos direcciones llenas a la vez, esperar a una para atender la otra bloquearía ambas.
#[tokio::test]
async fn busy_connections_do_not_deadlock() {
    const MESSAGES: usize = 200;
    let setup = Setup::start("full_duplex", Route::Tls).await;
    let session = setup.open("/", "").await;
    let payload = |n: usize| vec![u8::try_from(n % 251).unwrap(); 64 * KB];

    let traffic = [session.client, session.server].map(|socket| {
        let (mut sender, mut receiver) = socket.split();
        async move {
            let send = async {
                for n in 0..MESSAGES {
                    sender.send(Message::binary(payload(n))).await.unwrap();
                }
            };
            let receive = async {
                for n in 0..MESSAGES {
                    let message = receiver.next().await.unwrap().unwrap();
                    assert!(message == Message::binary(payload(n)), "llegó otro mensaje");
                }
            };
            tokio::join!(send, receive);
        }
    });
    let [client, server] = traffic;
    timeout(Duration::from_secs(30), async {
        tokio::join!(client, server)
    })
    .await
    .expect("el tráfico se bloqueó");
    let size = (MESSAGES * 64 * KB) as u64;
    let summary = setup.last();
    assert_eq!((summary.request_size, summary.response_size), (size, size));
}

/// Lo que ocupa la captura tiene un límite por stream y otro para todos juntos. El tráfico, no.
#[tokio::test]
async fn message_capture_is_bounded() {
    const LIMIT_TOTAL: usize = 256 * KB;
    const MESSAGES: usize = 2000;
    let setup = Setup::start_with("bounded_messages", Route::Absolute, |config| {
        config.max_stream_memory = LIMIT_TOTAL;
    })
    .await;
    let retained = |id| setup.store.get_messages(id, 0).unwrap();

    let mut session = setup.open("/0", "").await;
    let large = "x".repeat(1024 * KB);
    session.client.send(Message::text(&*large)).await.unwrap();
    assert!(receive(&mut session.server).await == Message::text(&*large));
    let first = &retained(setup.last().id).messages[0];
    assert_eq!(first.size, large.len() as u64);
    assert!(!first.data.is_empty() && first.data.len() < 64 * KB + 1);
    assert!(first.is_truncated());
    assert!(large.as_bytes().starts_with(&first.data));

    let send = async {
        for n in 0..MESSAGES {
            let text = format!("mensaje {n:04}");
            session.client.send(Message::text(text)).await.unwrap();
        }
    };
    let receive_all = async {
        for n in 0..MESSAGES {
            let expected = Message::text(format!("mensaje {n:04}"));
            assert_eq!(receive(&mut session.server).await, expected);
        }
    };
    tokio::join!(send, receive_all);
    let kept = retained(setup.last().id);
    let last = kept.messages.last().unwrap();
    assert_eq!(
        &*last.data,
        format!("mensaje {:04}", MESSAGES - 1).as_bytes()
    );
    assert_eq!(last.index, MESSAGES as u64);
    assert_eq!(
        kept.dropped + kept.messages.len() as u64,
        MESSAGES as u64 + 1
    );
    assert!(kept.dropped > 0, "un solo stream no puede ocuparlo todo");
    // Pedir a partir de una posición da solo lo nuevo.
    let newest = setup.store.get_messages(setup.last().id, last.index);
    assert_eq!(newest.unwrap().messages, std::slice::from_ref(last));

    for n in 1..30 {
        let mut session = setup.open(&format!("/{n}"), "").await;
        for _ in 0..4 {
            let text = "y".repeat(16 * KB);
            session.client.send(Message::text(&*text)).await.unwrap();
            assert!(receive(&mut session.server).await == Message::text(text));
        }
    }
    let summaries = setup.store.list_summaries();
    let total: usize = summaries
        .iter()
        .flat_map(|summary| retained(summary.id).messages)
        .map(|message| message.data.len())
        .sum();
    assert!(total <= LIMIT_TOTAL, "{total}");
    // Se vacían los más antiguos, que siguen en la lista y dicen cuántos mensajes perdieron.
    let (oldest, newest) = (retained(summaries[0].id), retained(summaries[29].id));
    assert_eq!(oldest.dropped, MESSAGES as u64 + 1);
    assert!(oldest.messages.is_empty());
    assert!(!newest.messages.is_empty());
}

/// Un store vaciado no puede seguir llenándose con lo que nadie podrá ver.
#[tokio::test]
async fn cleared_websockets_keep_working() {
    let setup = Setup::start("cleared", Route::Absolute).await;
    let mut session = setup.open("/", "").await;
    let id = setup.last().id;
    setup.store.clear();

    session.client.send(Message::text("sigue")).await.unwrap();
    assert_eq!(receive(&mut session.server).await, Message::text("sigue"));
    assert!(setup.store.get_messages(id, 0).is_none());
    assert!(setup.store.get_summary(id).is_none());
}

/// Los mensajes siguen la misma regla que los cuerpos.
#[tokio::test]
async fn message_content_follows_the_body_policy() {
    // Socket.IO antepone un número al JSON.
    let text = r#"42["login",{"user":"ana","password":"s3creto"}]"#;
    for (policy, expected) in [
        (
            BodyPolicy::RedactSecrets,
            r#"42["login",{"user":"ana","password":"*******"}]"#,
        ),
        (BodyPolicy::Full, text),
        (BodyPolicy::Omit, ""),
    ] {
        let setup = Setup::start_with(&format!("policy_{policy:?}"), Route::Absolute, |config| {
            config.bodies = policy;
        })
        .await;
        let mut session = setup.open("/", "").await;
        session.client.send(Message::text(text)).await.unwrap();
        assert_eq!(receive(&mut session.server).await, Message::text(text));

        let captured = setup.messages();
        assert_eq!(captured[0].data, expected, "{policy:?}");
        assert_eq!(captured[0].size, text.len() as u64);
        assert_eq!(captured[0].is_truncated(), policy == BodyPolicy::Omit);
    }
}

/// Un WebSocket abierto no termina nunca solo: cerrar la aplicación no puede esperarle.
#[tokio::test]
async fn open_websockets_do_not_delay_shutdown() {
    let setup = Setup::start("shutdown", Route::Tls).await;
    let mut session = setup.open("/", "").await;
    let Setup { proxy, store, .. } = setup;

    timeout(Duration::from_secs(1), proxy.shutdown())
        .await
        .expect("shutdown espera a un WebSocket abierto")
        .unwrap();
    for socket in [&mut session.client, &mut session.server] {
        assert_eq!(close_code(&receive(socket).await), Some(1001));
        ended(socket).await;
    }
    let summary = store.list_summaries().pop().unwrap();
    assert!(
        matches!(summary.state, ExchangeState::Failed(_)),
        "{summary:?}"
    );
}

/// Sin CA, un túnel solo se abre para los WebSocket en claro: lo demás pasa como siempre.
#[tokio::test]
async fn other_traffic_inside_a_tunnel_is_untouched() {
    let setup = Setup::start("other_tunnels", Route::Tunnel).await;

    // Un protocolo en el que habla primero el servidor.
    let mut client = setup.connect("").await;
    let mut origin = setup.accept().await;
    origin.write_all(b"220 hola\r\n").await.unwrap();
    let mut greeting = [0; 10];
    timeout(LIMIT, client.read_exact(&mut greeting))
        .await
        .expect("el proxy espera a que hable el cliente")
        .unwrap();
    assert_eq!(&greeting, b"220 hola\r\n");

    // Peticiones que no abren un WebSocket, con sus cabeceras tal cual.
    for request in [
        "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n",
        "POST /a HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nContent-Length: 0\r\n\r\n",
        "GET / HTTP/1.0\n\n",
        "GET clave\r\n",
        "\x16\x03\x01",
    ] {
        let mut client = setup.connect("").await;
        let mut origin = setup.accept().await;
        client.write_all(request.as_bytes()).await.unwrap();
        let mut received = vec![0; request.len()];
        timeout(LIMIT, origin.read_exact(&mut received))
            .await
            .unwrap_or_else(|_| panic!("no llegó {request:?}"))
            .unwrap();
        assert_eq!(String::from_utf8(received).unwrap(), request);
        // El cierre de un lado llega al otro.
        drop(origin);
        let closed = timeout(LIMIT, client.read(&mut [0; 1])).await;
        assert!(!matches!(closed.expect("sigue abierto"), Ok(1..)));
    }
    assert!(setup.store.list_summaries().is_empty());
}

/// Excluir un host es pedir que no se lea nada de él, aunque vaya sin cifrar.
#[tokio::test]
async fn websockets_of_bypassed_hosts_are_not_read() {
    let mut setup = Setup::start("bypassed", Route::TunnelWithCa).await;
    let mut https = HttpsConfig::new(CertificateAuthority::generate().unwrap());
    https.bypass_hosts = vec!["127.0.0.1".to_owned()];
    let config = ProxyConfig {
        https: Some(https),
        ..ProxyConfig::default()
    };
    setup.proxy = Proxy::start_with(LOOPBACK.parse().unwrap(), config, setup.store.clone())
        .await
        .unwrap();

    let extensions = "Sec-WebSocket-Extensions: permessage-deflate\r\n";
    let mut session = setup.open("/", extensions).await;
    assert!(
        session
            .request
            .headers()
            .contains_key("sec-websocket-extensions")
    );
    session.client.send(Message::text("hola")).await.unwrap();
    assert_eq!(receive(&mut session.server).await, Message::text("hola"));
    assert!(setup.store.list_summaries().is_empty());
}

/// Un navegador envía la petición de una vez, pero la red puede cortarla por cualquier sitio.
#[tokio::test]
async fn a_split_handshake_inside_a_tunnel_is_still_a_websocket() {
    let setup = Setup::start("split_handshake", Route::Tunnel).await;
    let mut stream = setup.connect("").await;
    let request = setup.handshake("/", "");
    let (start, end) = request.split_at(30);
    stream.write_all(start.as_bytes()).await.unwrap();
    sleep(Duration::from_millis(50)).await;
    stream.write_all(end.as_bytes()).await.unwrap();
    let origin = async { tokio_tungstenite::accept_async(setup.accept().await).await };
    let (head, server) = tokio::join!(read_head(&mut stream), origin);

    assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
    server.unwrap().send(Message::text("hola")).await.unwrap();
    let mut client = socket(stream, Role::Client).await;
    assert_eq!(receive(&mut client).await, Message::text("hola"));
    assert_eq!(setup.last().stream, Some(StreamKind::WebSocket));
}

/// Respuesta SSE que el test escribe a trozos.
struct Events(Io);

impl Events {
    async fn accept(setup: &Setup, headers: &str) -> Self {
        let mut stream = setup.accept().await;
        read_head(&mut stream).await;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\n{headers}\
             Transfer-Encoding: chunked\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        Self(stream)
    }

    async fn send(&mut self, data: &[u8]) {
        let chunk = [format!("{:x}\r\n", data.len()).as_bytes(), data, b"\r\n"].concat();
        self.0.write_all(&chunk).await.unwrap();
        self.0.flush().await.unwrap();
    }

    async fn end(mut self) {
        self.0.write_all(b"0\r\n\r\n").await.unwrap();
        self.0.flush().await.unwrap();
    }
}

/// Lee del cuerpo exactamente `len` bytes, que tienen que llegar sin que el origen envíe más.
async fn read_body(response: &mut Response<Incoming>, len: usize) -> Vec<u8> {
    let mut received = Vec::new();
    timeout(LIMIT, async {
        while received.len() < len {
            let frame = response.frame().await.expect("terminó el cuerpo").unwrap();
            received.extend_from_slice(&frame.into_data().unwrap());
        }
    })
    .await
    .unwrap_or_else(|_| panic!("algo retiene {} bytes", len - received.len()));
    received
}

fn event(name: Option<&str>, id: Option<&str>) -> MessageKind {
    MessageKind::Event {
        name: name.map(ToOwned::to_owned),
        id: id.map(ToOwned::to_owned),
    }
}

/// El origen no envía nada hasta que el cliente recibe lo anterior: con cualquier búfer entre los
/// dos que esperase a llenarse, el test no avanzaría.
#[tokio::test]
async fn each_event_arrives_before_the_next_one_is_sent() {
    for (route, version) in [
        (Route::Absolute, Version::HTTP_11),
        (Route::Tls, Version::HTTP_11),
        (Route::Tls, Version::HTTP_2),
    ] {
        let name = format!("events_{route:?}_{version:?}").replace('/', "_");
        let setup = Setup::start(&name, route).await;
        let (mut origin, mut response) =
            tokio::join!(Events::accept(&setup, ""), setup.get(version, "/events"));
        assert_eq!(response.status(), 200);
        assert_eq!(setup.last().stream, Some(StreamKind::ServerSentEvents));
        assert_eq!(setup.last().status, Some(200));

        let mut size = 0;
        for n in 0..5_usize {
            let text = format!("event: tick\nid: {n}\ndata: {{\"n\":{n}}}\n\n");
            origin.send(text.as_bytes()).await;
            assert_eq!(read_body(&mut response, text.len()).await, text.as_bytes());
            size += text.len() as u64;

            let messages = setup.messages();
            assert_eq!(
                messages.len(),
                n + 1,
                "{name}: el evento no se capturó en vivo"
            );
            assert_eq!(
                seen(&messages[n]),
                (
                    Direction::Received,
                    event(Some("tick"), Some(&n.to_string())),
                    format!("{{\"n\":{n}}}"),
                    7
                )
            );
            let summary = setup.last();
            assert_eq!(summary.state, ExchangeState::InProgress);
            assert_eq!(summary.response_size, size);
        }

        // Los trozos de un evento a medias tampoco esperan.
        for part in ["data: par", "tido\n", "\n"] {
            origin.send(part.as_bytes()).await;
            assert_eq!(read_body(&mut response, part.len()).await, part.as_bytes());
        }
        let last = setup.messages().pop().unwrap();
        assert_eq!(seen(&last).2, "partido");
        assert_eq!(last.kind, event(None, None));

        origin.end().await;
        let rest = timeout(LIMIT, response.collect())
            .await
            .expect("el stream no terminó")
            .unwrap();
        assert!(rest.to_bytes().is_empty());
        let summary = setup.finished().await;
        assert_eq!(summary.state, ExchangeState::Completed);
        assert_eq!(summary.response_size, size + 15);
        // Quien prefiera el texto original lo tiene en el cuerpo.
        let body = setup.detail().response_body;
        assert!(body.preview().starts_with(b"event: tick\nid: 0\n"));
        assert_eq!(body.size(), size + 15);
    }
}

/// Un evento o una línea que no terminan nunca no pueden crecer en memoria sin límite.
#[tokio::test]
async fn event_capture_is_bounded() {
    const LIMIT_TOTAL: usize = 256 * KB;
    let setup = Setup::start_with("bounded_events", Route::Absolute, |config| {
        config.max_stream_memory = LIMIT_TOTAL;
    })
    .await;
    let (mut origin, mut response) =
        tokio::join!(Events::accept(&setup, ""), setup.get(Version::HTTP_11, "/"));

    let line = [b"data: ", &vec![b'x'; 1024 * KB][..], b"\n\n"].concat();
    let small = "data: a\n\n".repeat(2000);
    for data in [&line, small.as_bytes()] {
        let send = async { origin.send(data).await };
        let ((), received) = tokio::join!(send, read_body(&mut response, data.len()));
        assert!(received == data, "el tráfico no puede cambiar");
        if data.len() > small.len() {
            let large = setup.messages().pop().unwrap();
            assert_eq!(large.size, 1024 * KB as u64);
            assert!(large.is_truncated() && large.data.len() <= 64 * KB);
        }
    }

    let kept = setup.store.get_messages(setup.last().id, 0).unwrap();
    assert_eq!(kept.dropped + kept.messages.len() as u64, 2001);
    assert!(kept.dropped > 0);
    assert_eq!(kept.messages.last().unwrap().data, "a");
}

/// Los secretos de un evento no quedan ni en la lista de eventos ni en la copia del cuerpo.
#[tokio::test]
async fn secrets_in_events_are_masked() {
    let setup = Setup::start("event_secrets", Route::Absolute).await;
    let (mut origin, mut response) =
        tokio::join!(Events::accept(&setup, ""), setup.get(Version::HTTP_11, "/"));
    // Las comillas sin cerrar de un evento no pueden destapar los siguientes.
    let text =
        "data: dijo \"hola\ndata: {\"token\":\"s3creto\"}\n\ndata: {\"token\":\"s3creto\"}\n\n";
    origin.send(text.as_bytes()).await;
    assert_eq!(read_body(&mut response, text.len()).await, text.as_bytes());
    origin.end().await;
    assert!(response.frame().await.is_none());
    setup.finished().await;

    let data: Vec<_> = setup.messages().iter().map(|event| seen(event).2).collect();
    assert_eq!(
        data,
        [
            "dijo \"hola\n{\"token\":\"*******\"}",
            "{\"token\":\"*******\"}"
        ]
    );
    let body = setup.detail().response_body;
    assert_eq!(
        String::from_utf8_lossy(body.preview()),
        text.replace("s3creto", "*******")
    );
}

/// Un `EventSource` que se cierra tiene que soltar la conexión con el origen, que si no seguiría
/// enviando eventos a nadie.
#[tokio::test]
async fn closing_the_client_ends_the_stream_at_the_origin() {
    for version in [Version::HTTP_11, Version::HTTP_2] {
        let setup = Setup::start(
            &format!("event_source_{version:?}").replace('/', "_"),
            Route::Tls,
        )
        .await;
        let (mut origin, mut response) =
            tokio::join!(Events::accept(&setup, ""), setup.get(version, "/"));
        origin.send(b"data: 1\n\n").await;
        read_body(&mut response, 9).await;

        drop(response);
        let closed = timeout(LIMIT, origin.0.read(&mut [0; 1]))
            .await
            .expect("el proxy sigue leyendo del origen");
        assert!(!matches!(closed, Ok(1..)), "{closed:?}");
        // Es como termina un `EventSource`: no es un fallo, aunque al cuerpo le falte el final.
        assert_eq!(setup.finished().await.state, ExchangeState::Completed);
        assert!(setup.detail().response_body.is_truncated());
        assert_eq!(setup.messages().len(), 1);
    }
}

/// Que lo corte el origen sí es un fallo, y el cliente tiene que enterarse para reconectar.
#[tokio::test]
async fn an_origin_that_dies_is_not_a_normal_end() {
    let setup = Setup::start("dead_event_origin", Route::Absolute).await;
    let (mut origin, mut response) =
        tokio::join!(Events::accept(&setup, ""), setup.get(Version::HTTP_11, "/"));
    origin.send(b"data: 1\n\n").await;
    read_body(&mut response, 9).await;

    drop(origin);
    let end = timeout(LIMIT, response.frame())
        .await
        .expect("el cliente no se entera");
    assert!(matches!(end, Some(Err(_))), "{end:?}");
    let state = setup.finished().await.state;
    assert!(matches!(state, ExchangeState::Failed(_)), "{state:?}");
    assert_eq!(setup.messages().len(), 1);
}

/// Comprimido no se puede leer, pero tampoco se puede estropear.
#[tokio::test]
async fn compressed_event_streams_pass_untouched() {
    let setup = Setup::start("compressed_events", Route::Absolute).await;
    let (mut origin, mut response) = tokio::join!(
        Events::accept(&setup, "Content-Encoding: gzip\r\n"),
        setup.get(Version::HTTP_11, "/")
    );
    let opaque = b"\x1f\x8b\x08\x00\n\ndata: no es un evento\n\n";
    origin.send(opaque).await;
    assert_eq!(read_body(&mut response, opaque.len()).await, opaque);

    assert_eq!(setup.last().stream, Some(StreamKind::ServerSentEvents));
    assert_eq!(setup.last().response_size, opaque.len() as u64);
    assert!(setup.messages().is_empty());
}
