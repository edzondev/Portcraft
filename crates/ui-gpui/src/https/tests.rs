//! El consentimiento con un proxy de verdad, en su hilo igual que en la app. Lo único simulado es
//! Windows: en quién confía y lo que contesta el usuario a sus avisos.
use std::{
    fs,
    net::SocketAddr,
    os::windows::fs::OpenOptionsExt,
    path::PathBuf,
    sync::{Mutex, MutexGuard, mpsc as blocking_mpsc},
    time::{Duration, Instant},
};

use futures_util::{SinkExt, StreamExt};
use proxy_core::{
    CaptureConfig, CaptureStore, Direction, ExchangeId, ExchangeState, MessageKind, Scheme,
    StreamKind,
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName},
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Handle,
    time::{sleep, timeout},
};
use tokio_rustls::{TlsAcceptor, TlsConnector, client::TlsStream};
use tokio_tungstenite::{
    WebSocketStream, accept_async, client_async,
    tungstenite::{
        Message,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

use super::*;
use crate::{
    capture::Capture,
    proxy::{self, Listening, ProxyThread},
    traffic::TrafficSource,
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);
const KEY: &str = "portcraft-ca.dat";
const CERTIFICATE: &str = "ca.crt";

/// Lo que pregunta Windows, con el certificado que enseña.
#[derive(Debug, PartialEq)]
enum Prompt {
    Install(Vec<u8>),
    Uninstall(Vec<u8>),
}

/// Se comporta como Windows: solo pregunta si hay algo que cambiar, no vuelve hasta que el usuario
/// contesta y, si dice que no, falla con `ERROR_CANCELLED`.
struct Windows {
    trusted: Mutex<Vec<Vec<u8>>>,
    prompts: mpsc::UnboundedSender<Prompt>,
    answers: Mutex<blocking_mpsc::Receiver<bool>>,
}

impl Windows {
    fn trusted(&self) -> MutexGuard<'_, Vec<Vec<u8>>> {
        self.trusted.lock().unwrap()
    }

    fn ask(&self, prompt: Prompt) -> io::Result<()> {
        const ERROR_CANCELLED: i32 = 1223;
        self.prompts.send(prompt).unwrap();
        match self.answers.lock().unwrap().recv() {
            Ok(true) => Ok(()),
            _ => Err(io::Error::from_raw_os_error(ERROR_CANCELLED)),
        }
    }

    fn remove(&self, root: &[u8]) -> io::Result<()> {
        self.ask(Prompt::Uninstall(root.to_vec()))?;
        self.trusted().retain(|trusted| trusted != root);
        Ok(())
    }
}

/// Entra en pánico en un hilo que ejecute tareas de Tokio, que un aviso de Windows bloquearía.
fn assert_can_block() {
    Handle::current().block_on(async {});
}

impl Roots for Windows {
    fn contains(&self, ca: &CertificateAuthority) -> io::Result<bool> {
        assert_can_block();
        Ok(self
            .trusted()
            .iter()
            .any(|root| root == ca.certificate_der()))
    }

    fn install(&self, ca: &CertificateAuthority) -> io::Result<()> {
        if !self.contains(ca)? {
            let root = ca.certificate_der().to_vec();
            self.ask(Prompt::Install(root.clone()))?;
            self.trusted().push(root);
        }
        Ok(())
    }

    fn uninstall(&self, ca: &CertificateAuthority) -> io::Result<()> {
        if self.contains(ca)? {
            self.remove(ca.certificate_der())?;
        }
        Ok(())
    }

    fn uninstall_all(&self) -> io::Result<()> {
        assert_can_block();
        let trusted = self.trusted().clone();
        trusted.iter().try_for_each(|root| self.remove(root))
    }
}

/// Un equipo con los datos de la aplicación, las raíces de Windows y alguien delante.
struct Computer {
    _temporary: TempDir,
    /// La aplicación la crea si le hace falta.
    directory: PathBuf,
    windows: Arc<Windows>,
    /// Raíces de los orígenes de prueba: el proxy tampoco confía en ellos sin más.
    origin_roots: Vec<Vec<u8>>,
    prompts: mpsc::UnboundedReceiver<Prompt>,
    answers: blocking_mpsc::Sender<bool>,
}

impl Computer {
    fn new() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let (prompts, seen) = mpsc::unbounded_channel();
        let (answers, answered) = blocking_mpsc::channel();
        Self {
            directory: temporary.path().join("Portcraft"),
            _temporary: temporary,
            windows: Arc::new(Windows {
                trusted: Mutex::default(),
                prompts,
                answers: Mutex::new(answered),
            }),
            origin_roots: Vec::new(),
            prompts: seen,
            answers,
        }
    }

    async fn open(&self) -> (App, Status) {
        App::open(Setup {
            directory: Some(self.directory.clone()),
            roots: self.windows.clone(),
            origin_roots: self.origin_roots.clone(),
        })
        .await
    }

    /// Abre la aplicación, consiente y devuelve el certificado que se instaló.
    async fn open_and_enable(&mut self) -> (App, Vec<u8>) {
        let (app, _) = self.open().await;
        let (prompt, status) = self.answer(true, app.request(Action::Enable)).await;
        assert!(matches!(status.state, State::On(_)), "{status:?}");
        let Prompt::Install(root) = prompt else {
            panic!("{prompt:?}");
        };
        (app, root)
    }

    async fn prompt(&mut self) -> Prompt {
        let prompt = timeout(LIMIT, self.prompts.recv()).await;
        prompt.expect("Windows no preguntó nada").unwrap()
    }

    /// Contesta al aviso que provoca `request`.
    async fn answer(
        &mut self,
        yes: bool,
        request: impl Future<Output = Status>,
    ) -> (Prompt, Status) {
        let user = async {
            let prompt = self.prompt().await;
            self.answers.send(yes).unwrap();
            prompt
        };
        tokio::join!(user, request)
    }

    fn assert_no_prompts(&mut self) {
        assert!(self.prompts.try_recv().is_err());
    }

    fn has(&self, file: &str) -> bool {
        self.directory.join(file).exists()
    }
}

struct App {
    address: SocketAddr,
    captures: CaptureStore,
    https: Control,
    thread: ProxyThread,
}

impl App {
    /// Como `Studio`: en cuanto escucha, pregunta si ya había consentimiento.
    async fn open(setup: Setup) -> (Self, Status) {
        let config = CaptureConfig {
            directory: std::env::temp_dir(),
            ..CaptureConfig::default()
        };
        let (thread, startup) = proxy::start(LOOPBACK.parse().unwrap(), config, setup);
        let Listening {
            address,
            captures,
            https,
            ..
        } = startup.await.unwrap().unwrap();
        let app = Self {
            address,
            captures,
            https,
            thread,
        };
        let status = app.request(Action::Resume).await;
        (app, status)
    }

    async fn request(&self, action: Action) -> Status {
        let status = timeout(LIMIT, self.https.request(action)).await;
        status.expect("la orden no terminó").unwrap()
    }

    async fn close(self) {
        self.thread.stop().await.unwrap();
    }

    async fn connect(&self, target: SocketAddr) -> TcpStream {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let head = read_until(&mut stream, "\r\n\r\n").await;
        assert!(head.starts_with("HTTP/1.1 200 "));
        stream
    }

    /// Captura HTTP y deja pasar HTTPS tal cual, sin capturarlo.
    async fn assert_only_http_is_captured(&self) {
        let before = self.captures.list_summaries().len();
        let stream = TcpStream::connect(self.address).await.unwrap();
        get(stream, &format!("http://{}/", hanging_up().await)).await;

        // Si interceptara, no se conectaría con el origen hasta recibir una petición.
        const SENT: &[u8] = b"\x16\x03\x01cifrado";
        let listener = TcpListener::bind(LOOPBACK).await.unwrap();
        let mut client = self.connect(listener.local_addr().unwrap()).await;
        let accepted = timeout(LIMIT, listener.accept()).await;
        let (mut origin, _) = accepted.expect("el proxy interceptó el túnel").unwrap();
        client.write_all(SENT).await.unwrap();
        let mut received = [0; SENT.len()];
        origin.read_exact(&mut received).await.unwrap();
        assert_eq!(received, SENT);

        let captured = self.captures.list_summaries();
        let schemes: Vec<_> = captured[before..].iter().map(|row| row.scheme).collect();
        assert_eq!(schemes, [Scheme::Http]);
    }

    /// Captura una petición `https://` de un cliente que confía en lo mismo que Windows.
    async fn assert_https_is_captured(&self, windows: &Windows) {
        let before = self.captures.list_summaries().len();
        let stream = self.open_tls(windows, hanging_up().await).await;
        get(stream, "/pedidos").await;
        let captured = self.captures.list_summaries();
        assert_eq!(captured.len(), before + 1);
        assert_eq!(captured[before].scheme, Scheme::Https);
        assert_eq!(captured[before].path, "/pedidos");
    }

    #[expect(
        deprecated,
        reason = "elegir el proveedor solo hace falta si hay varios: ver `proxy-core/src/tls.rs`"
    )]
    async fn open_tls(&self, windows: &Windows, target: SocketAddr) -> TlsStream<TcpStream> {
        let mut roots = RootCertStore::empty();
        for root in windows.trusted().iter() {
            roots.add(CertificateDer::from(root.clone())).unwrap();
        }
        let config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(config));
        let name = ServerName::from(target.ip());
        let handshake = connector.connect(name, self.connect(target).await);
        timeout(LIMIT, handshake).await.unwrap().unwrap()
    }

    /// Lo que hay capturado de un stream que sigue abierto.
    fn live(&self, id: ExchangeId) -> Vec<(Direction, MessageKind, String)> {
        let summary = self.captures.get_summary(id).unwrap();
        assert_eq!(summary.state, ExchangeState::InProgress);
        self.messages(id)
    }

    fn messages(&self, id: ExchangeId) -> Vec<(Direction, MessageKind, String)> {
        let stream = self.captures.get_messages(id, 0).unwrap();
        let messages = stream.messages.into_iter();
        messages
            .map(|message| {
                let text = String::from_utf8(message.data.to_vec()).unwrap();
                (message.direction, message.kind, text)
            })
            .collect()
    }

    async fn completed(&self, id: ExchangeId) {
        let closed = async {
            while self.captures.get_summary(id).unwrap().state == ExchangeState::InProgress {
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(LIMIT, closed).await.expect("sigue abierto");
        let summary = self.captures.get_summary(id).unwrap();
        assert_eq!(summary.state, ExchangeState::Completed);
    }
}

/// Certificado para `127.0.0.1` y la raíz que lo firma.
#[expect(
    deprecated,
    reason = "elegir el proveedor solo hace falta si hay varios: ver `proxy-core/src/tls.rs`"
)]
fn origin_tls() -> (Vec<u8>, TlsAcceptor) {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let root = params.self_signed(&key).unwrap().der().to_vec();
    let issuer = Issuer::new(params, key);
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .unwrap();
    (root, TlsAcceptor::from(Arc::new(config)))
}

/// Lee byte a byte para no llevarse nada de lo que venga detrás.
async fn read_until(stream: &mut (impl AsyncRead + Unpin), end: &str) -> String {
    let mut read = Vec::new();
    let reading = async {
        while !read.ends_with(end.as_bytes()) {
            read.push(stream.read_u8().await.unwrap());
        }
    };
    timeout(LIMIT, reading).await.expect("no llegó");
    String::from_utf8(read).unwrap()
}

async fn receive<S>(socket: &mut WebSocketStream<S>) -> Message
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let message = timeout(LIMIT, socket.next()).await;
    message.expect("el mensaje no llegó").unwrap().unwrap()
}

/// Origen que cuelga a quien se conecta: basta para que haya un intercambio que capturar.
async fn hanging_up() -> SocketAddr {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { while listener.accept().await.is_ok() {} });
    address
}

async fn get(mut stream: impl AsyncRead + AsyncWrite + Unpin, target: &str) {
    let request = format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(LIMIT, stream.read_to_end(&mut response))
        .await
        .expect("el proxy no respondió")
        .unwrap();
}

#[tokio::test]
async fn opening_for_the_first_time_asks_nothing_and_creates_nothing() {
    let mut computer = Computer::new();
    let (app, status) = computer.open().await;
    assert_eq!(status, Status::default());
    app.assert_only_http_is_captured().await;
    computer.assert_no_prompts();
    assert!(!computer.directory.exists());
}

#[tokio::test]
async fn https_is_captured_only_after_the_user_accepts() {
    let mut computer = Computer::new();
    let (app, _) = computer.open().await;
    let enabling = app.https.request(Action::Enable);
    let prompt = computer.prompt().await;
    // El usuario todavía está leyendo el aviso.
    app.assert_only_http_is_captured().await;
    assert!(!computer.has(CERTIFICATE));

    computer.answers.send(true).unwrap();
    let status = timeout(LIMIT, enabling).await.unwrap().unwrap();
    assert!(matches!(status.state, State::On(Some(_))), "{status:?}");
    assert_eq!(status.problem, None);
    app.assert_https_is_captured(&computer.windows).await;
    computer.assert_no_prompts();
    // Las terminales de Proxy Shell confían en el mismo certificado.
    let exported = fs::read(computer.directory.join(CERTIFICATE)).unwrap();
    let exported = pem::parse(exported).unwrap().into_contents();
    assert_eq!(prompt, Prompt::Install(exported));
}

/// Un WebSocket y unos eventos, abiertos a la vez por HTTPS. Cada mensaje tiene que haber llegado al
/// otro extremo y a la captura antes de que se envíe el siguiente: si algo los acumulara, el test
/// esperaría para siempre el primero.
#[tokio::test]
async fn secure_streams_are_captured_live_after_the_user_accepts_and_close_cleanly() {
    let (root, tls) = origin_tls();
    let mut computer = Computer::new();
    computer.origin_roots.push(root);
    let (app, _) = computer.open_and_enable().await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let address = listener.local_addr().unwrap();
    let accept = async || {
        let (stream, _) = listener.accept().await.unwrap();
        tls.accept(stream).await.unwrap()
    };

    let stream = app.open_tls(&computer.windows, address).await;
    let url = format!("wss://{address}/chat");
    let opening = async {
        tokio::join!(client_async(&url, stream), async {
            accept_async(accept().await).await.unwrap()
        })
    };
    let (client, mut server) = timeout(LIMIT, opening).await.expect("no se abrió");
    let (mut client, _) = client.unwrap();

    let mut events = app.open_tls(&computer.windows, address).await;
    let request = format!("GET /eventos HTTP/1.1\r\nHost: {address}\r\n\r\n");
    events.write_all(request.as_bytes()).await.unwrap();
    let mut source = timeout(LIMIT, accept()).await.expect("no se conectó");
    read_until(&mut source, "\r\n\r\n").await;
    let head =
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
    source.write_all(head.as_bytes()).await.unwrap();
    // La respuesta empieza sin esperar al primer evento.
    let head = read_until(&mut events, "\r\n\r\n").await;
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");

    let captured = app.captures.list_summaries();
    let kinds: Vec<_> = captured
        .iter()
        .map(|row| (row.scheme, row.stream, row.status))
        .collect();
    assert_eq!(
        kinds,
        [
            (Scheme::Https, Some(StreamKind::WebSocket), Some(101)),
            (Scheme::Https, Some(StreamKind::ServerSentEvents), Some(200)),
        ]
    );
    let (chat, feed) = (captured[0].id, captured[1].id);
    // Lo mismo, como lo enseña la tabla de Studio.
    let shown = Capture::new(app.captures.clone()).poll().rows;
    let shown: Vec<_> = shown
        .iter()
        .map(|row| (row.protocol(), row.url()))
        .collect();
    let events_url = format!("https://{address}/eventos");
    assert_eq!(shown, [("WS", url), ("SSE", events_url)]);

    let (mut messages, mut received) = (Vec::new(), Vec::new());
    for n in 0..3 {
        let (question, answer) = (format!("pregunta {n}"), format!("respuesta {n}"));
        client.send(Message::text(&question)).await.unwrap();
        assert_eq!(receive(&mut server).await, Message::text(&question));
        messages.push((Direction::Sent, MessageKind::Text, question));
        assert_eq!(app.live(chat), messages);
        server.send(Message::text(&answer)).await.unwrap();
        assert_eq!(receive(&mut client).await, Message::text(&answer));
        messages.push((Direction::Received, MessageKind::Text, answer));
        assert_eq!(app.live(chat), messages);

        let event = format!("data: evento {n}\n\n");
        let chunk = format!("{:x}\r\n{event}\r\n", event.len());
        source.write_all(chunk.as_bytes()).await.unwrap();
        read_until(&mut events, &event).await;
        let kind = MessageKind::Event {
            name: None,
            id: None,
        };
        received.push((Direction::Received, kind, format!("evento {n}")));
        assert_eq!(app.live(feed), received);
    }

    let closing = CloseFrame {
        code: CloseCode::Normal,
        reason: "adiós".into(),
    };
    client.close(Some(closing.clone())).await.unwrap();
    let closing = Message::Close(Some(closing));
    assert_eq!(receive(&mut server).await, closing);
    // Al seguir leyendo, cada extremo contesta al cierre del otro. Un corte sería un error.
    let (server_end, reply) = tokio::join!(server.next(), receive(&mut client));
    assert!(server_end.is_none(), "{server_end:?}");
    assert_eq!(reply, closing);
    drop(server);
    let client_end = timeout(LIMIT, client.next()).await.expect("no se cerró");
    assert!(client_end.is_none(), "{client_end:?}");
    app.completed(chat).await;
    let close = |direction| {
        (
            direction,
            MessageKind::Close(Some(1000)),
            "adiós".to_owned(),
        )
    };
    messages.extend([close(Direction::Sent), close(Direction::Received)]);
    assert_eq!(app.messages(chat), messages);

    // El chunk vacío es el que dice que la respuesta está entera.
    source.write_all(b"0\r\n\r\n").await.unwrap();
    assert_eq!(read_until(&mut events, "0\r\n\r\n").await, "\r\n0\r\n\r\n");
    app.completed(feed).await;
    assert_eq!(app.messages(feed), received);
    computer.assert_no_prompts();
}

#[tokio::test]
async fn declining_keeps_capturing_http_and_can_be_reconsidered() {
    let mut computer = Computer::new();
    let (app, _) = computer.open().await;
    let (first, status) = computer.answer(false, app.request(Action::Enable)).await;
    assert_eq!(status.state, State::Declined);
    // El usuario sabe lo que ha contestado: no es un fallo.
    assert_eq!(status.problem, None);
    app.assert_only_http_is_captured().await;
    assert!(!computer.has(CERTIFICATE));

    let (second, status) = computer.answer(true, app.request(Action::Enable)).await;
    assert!(matches!(status.state, State::On(_)), "{status:?}");
    assert_eq!(first, second, "cada intento ofrece otra CA");
    app.assert_https_is_captured(&computer.windows).await;
}

#[tokio::test]
async fn a_ca_from_an_earlier_session_needs_no_prompt() {
    let mut computer = Computer::new();
    let (app, _) = computer.open_and_enable().await;
    app.close().await;

    let (app, status) = computer.open().await;
    assert!(matches!(status.state, State::On(Some(_))), "{status:?}");
    app.assert_https_is_captured(&computer.windows).await;
    computer.assert_no_prompts();
}

#[tokio::test]
async fn a_ca_removed_with_certmgr_is_not_installed_again_without_asking() {
    let mut computer = Computer::new();
    let (app, root) = computer.open_and_enable().await;
    app.close().await;
    computer.windows.trusted().clear();

    let (app, status) = computer.open().await;
    assert_eq!(status, Status::default());
    app.assert_only_http_is_captured().await;
    computer.assert_no_prompts();
    // Node confía en este archivo si existe, y el usuario ya no quiere que lo haga.
    assert!(!computer.has(CERTIFICATE));

    let (prompt, status) = computer.answer(true, app.request(Action::Enable)).await;
    assert_eq!(prompt, Prompt::Install(root));
    assert!(matches!(status.state, State::On(_)), "{status:?}");
}

#[tokio::test]
async fn an_unreadable_ca_is_reported_and_only_replaced_on_request() {
    let mut computer = Computer::new();
    let (app, old) = computer.open_and_enable().await;
    app.close().await;
    let key = computer.directory.join(KEY);
    fs::write(&key, "dañada").unwrap();

    let (app, status) = computer.open().await;
    assert_eq!(status.state, State::Damaged);
    assert!(status.problem.unwrap().contains(KEY));
    app.assert_only_http_is_captured().await;
    // Crear otra sin más dejaría instalada una raíz de la que nadie se acuerda.
    assert_eq!(app.request(Action::Enable).await.state, State::Damaged);
    computer.assert_no_prompts();
    assert_eq!(fs::read(&key).unwrap(), "dañada".as_bytes());

    let (_, status) = computer.answer(false, app.request(Action::Remove)).await;
    assert_eq!((status.state, status.problem), (State::Damaged, None));
    assert!(key.exists());

    let (prompt, status) = computer.answer(true, app.request(Action::Remove)).await;
    assert_eq!(prompt, Prompt::Uninstall(old.clone()));
    assert_eq!(status, Status::default());
    assert!(computer.windows.trusted().is_empty() && !key.exists());

    let (prompt, status) = computer.answer(true, app.request(Action::Enable)).await;
    assert_ne!(prompt, Prompt::Install(old));
    assert!(matches!(status.state, State::On(_)), "{status:?}");
    app.assert_https_is_captured(&computer.windows).await;
}

#[tokio::test]
async fn removing_the_ca_stops_the_capture_and_deletes_the_key() {
    let mut computer = Computer::new();
    let (app, root) = computer.open_and_enable().await;
    let mut open = app.open_tls(&computer.windows, hanging_up().await).await;

    let (prompt, status) = computer.answer(true, app.request(Action::Remove)).await;
    assert_eq!(prompt, Prompt::Uninstall(root));
    assert_eq!(status, Status::default());
    let read = timeout(LIMIT, open.read(&mut [0; 1])).await;
    assert!(!matches!(read.expect("sigue interceptada"), Ok(1..)));
    app.assert_only_http_is_captured().await;
    assert!(computer.windows.trusted().is_empty());
    assert!(!computer.has(KEY) && !computer.has(CERTIFICATE));
}

#[tokio::test]
async fn declining_the_removal_keeps_capturing_https() {
    let mut computer = Computer::new();
    let (app, root) = computer.open_and_enable().await;
    let (_, status) = computer.answer(false, app.request(Action::Remove)).await;
    assert!(matches!(status.state, State::On(Some(_))), "{status:?}");
    assert_eq!(status.problem, None);
    assert_eq!(*computer.windows.trusted(), [root]);
    app.assert_https_is_captured(&computer.windows).await;
}

/// Sin permiso para tocar las raíces, por ejemplo por una directiva de grupo.
struct Forbidden;

impl Roots for Forbidden {
    fn contains(&self, _: &CertificateAuthority) -> io::Result<bool> {
        Err(io::ErrorKind::PermissionDenied.into())
    }

    fn install(&self, _: &CertificateAuthority) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }

    fn uninstall(&self, _: &CertificateAuthority) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }

    fn uninstall_all(&self) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
}

#[tokio::test]
async fn failures_are_explained_and_keep_capturing_http() {
    let reason = io::Error::from(io::ErrorKind::PermissionDenied).to_string();
    let computer = Computer::new();
    let directory = Some(computer.directory.clone());
    let setup = |directory: Option<PathBuf>, roots: Arc<dyn Roots>| Setup {
        directory,
        roots,
        origin_roots: Vec::new(),
    };
    let (app, status) = App::open(setup(directory.clone(), Arc::new(Forbidden))).await;
    assert_eq!(status, Status::default());
    let status = app.request(Action::Enable).await;
    assert_eq!(status.state, State::Off);
    assert!(status.problem.unwrap().contains(&reason));
    app.assert_only_http_is_captured().await;
    app.close().await;

    // Ahora ya hay una CA guardada y hay que preguntar a Windows si confía en ella.
    let (app, status) = App::open(setup(directory, Arc::new(Forbidden))).await;
    assert_eq!(status.state, State::Off);
    assert!(status.problem.unwrap().contains(&reason));
    app.assert_only_http_is_captured().await;

    // Sin una carpeta privada donde guardar la clave no se crea ninguna.
    let (app, status) = App::open(setup(None, computer.windows.clone())).await;
    assert_eq!(status, Status::default());
    let status = app.request(Action::Enable).await;
    assert_eq!(status.state, State::Off);
    assert!(status.problem.is_some());
    app.assert_only_http_is_captured().await;
}

/// Lo que falla después de cambiar la confianza no puede hacer creer que no cambió.
#[tokio::test]
async fn problems_with_the_files_do_not_hide_the_real_state() {
    let mut computer = Computer::new();
    // `ca.crt` no se puede escribir.
    fs::create_dir_all(computer.directory.join(CERTIFICATE)).unwrap();
    let (app, _) = computer.open().await;
    let (_, status) = computer.answer(true, app.request(Action::Enable)).await;
    assert_eq!(status.state, State::On(None));
    assert!(status.problem.unwrap().contains("Proxy Shell"));
    app.assert_https_is_captured(&computer.windows).await;

    // Otro programa tiene abierta la clave, que se puede leer pero no borrar.
    const FILE_SHARE_READ: u32 = 1;
    let _held = fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(computer.directory.join(KEY))
        .unwrap();
    let (_, status) = computer.answer(true, app.request(Action::Remove)).await;
    assert_eq!(status.state, State::Off);
    assert!(status.problem.is_some());
    assert!(computer.windows.trusted().is_empty());
    app.assert_only_http_is_captured().await;
}

#[tokio::test]
async fn closing_does_not_wait_for_the_windows_prompt() {
    let mut computer = Computer::new();
    let (app, _) = computer.open().await;
    let enabling = app.https.request(Action::Enable);
    computer.prompt().await;
    let start = Instant::now();
    let stopped = timeout(LIMIT, app.thread.stop()).await;
    stopped.expect("espera al usuario").unwrap();
    assert!(start.elapsed() < gpui::SHUTDOWN_TIMEOUT);
    assert!(enabling.await.is_err());
}
