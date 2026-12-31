//! El adaptador con un proxy de verdad: arranca en su hilo, igual que en la app, y reenvía
//! peticiones a un origen local.
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use proxy_core::{CaptureConfig, Direction};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    task::JoinHandle,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    https::Setup,
    proxy::{self, Listening, ProxyThread},
    replay::Replays,
    traffic::{ExchangeState, Extent, MessageKind, StreamMessage, Traffic},
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

/// Lo mismo que une `Studio`: el origen de los datos y las filas.
struct App {
    address: SocketAddr,
    source: Capture,
    traffic: Traffic,
    replays: Replays,
    thread: ProxyThread,
}

impl App {
    async fn start(test: &str, max_entries: usize) -> Self {
        Self::start_with(config(test, max_entries)).await
    }

    async fn start_with(config: CaptureConfig) -> Self {
        let address = LOOPBACK.parse().unwrap();
        let (thread, startup) = proxy::start(address, config, Setup::default());
        let Listening {
            address,
            captures,
            replays,
            ..
        } = startup.await.unwrap().unwrap();
        Self {
            address,
            traffic: Traffic::default(),
            source: Capture::new(captures),
            replays,
            thread,
        }
    }

    fn poll(&mut self) {
        let changes = self.source.poll();
        self.traffic.ingest(changes.rows);
        self.traffic.forget(&changes.gone, 0);
    }

    async fn poll_until(&mut self, done: impl Fn(&Traffic) -> bool) {
        let polling = async {
            loop {
                self.poll();
                if done(&self.traffic) {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(LIMIT, polling).await.expect("no llegó el cambio");
    }

    async fn detail(&self) -> Option<UiExchangeDetail> {
        self.source.detail(self.traffic.selected().unwrap()).await
    }

    /// Espera a que el stream seleccionado tenga `count` mensajes a partir de la posición `from`.
    async fn messages(&self, from: u64, count: usize) -> Vec<StreamMessage> {
        let row = self.traffic.selected().unwrap();
        let waiting = async {
            loop {
                if let Some(found) = self.source.stream_messages(row, from).await
                    && found.messages.len() >= count
                {
                    return found.messages;
                }
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(LIMIT, waiting)
            .await
            .expect("no llegaron los mensajes")
    }

    fn paths(&self) -> Vec<&str> {
        self.traffic
            .visible_rows()
            .map(|row| row.path.as_str())
            .collect()
    }
}

/// Carpeta propia de cada test, en `target`.
fn directory(test: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/tmp/ui-gpui")
        .join(test)
}

/// Solo guarda en disco los cuerpos grandes: lo que no cabe en memoria se descarta.
fn config(test: &str, max_entries: usize) -> CaptureConfig {
    let directory = directory(test);
    let _ = fs::remove_dir_all(&directory);
    CaptureConfig {
        max_entries,
        max_disk_size: 0,
        directory,
        ..CaptureConfig::default()
    }
}

fn finished(traffic: &Traffic) -> bool {
    traffic.len() > 0 && traffic.visible_rows().all(|row| !row.in_progress())
}

async fn send(proxy: SocketAddr, origin: SocketAddr, path: &str) -> TcpStream {
    let mut client = TcpStream::connect(proxy).await.unwrap();
    let request = format!(
        "POST http://{origin}{path} HTTP/1.1\r\nHost: {origin}\r\nContent-Length: 4\r\nConnection: close\r\n\r\nhola"
    );
    client.write_all(request.as_bytes()).await.unwrap();
    client
}

async fn get(proxy: SocketAddr, origin: SocketAddr, path: &str) {
    let mut response = Vec::new();
    let mut client = send(proxy, origin, path).await;
    timeout(LIMIT, client.read_to_end(&mut response))
        .await
        .expect("el proxy no respondió")
        .unwrap();
}

/// Origen que responde a cada petición con `response` tal cual y cierra.
async fn origin(response: Vec<u8>) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            read_request(&mut stream).await;
            stream.write_all(&response).await.unwrap();
        }
    });
    (address, task)
}

async fn read_request(stream: &mut TcpStream) {
    read_until(stream, b"\r\n\r\nhola").await;
}

async fn read_until(stream: &mut TcpStream, end: &[u8]) {
    let mut read = Vec::new();
    while !read.ends_with(end) {
        read.push(stream.read_u8().await.unwrap());
    }
}

/// Abre un WebSocket a través del proxy y devuelve su URL y sus dos extremos, el del cliente y el
/// del origen. Los frames los escribe cada test.
async fn websocket(app: &App) -> (String, TcpStream, TcpStream) {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(app.address).await.unwrap();
    let request = format!(
        "GET http://{address}/chat HTTP/1.1\r\nHost: {address}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    client.write_all(request.as_bytes()).await.unwrap();
    let (mut origin, _) = listener.accept().await.unwrap();
    read_until(&mut origin, b"\r\n\r\n").await;
    origin
        .write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n")
        .await
        .unwrap();
    read_until(&mut client, b"\r\n\r\n").await;
    (format!("ws://{address}/chat"), client, origin)
}

fn responded(traffic: &Traffic) -> bool {
    traffic.row(0).is_some_and(|row| row.status.is_some())
}

fn response(status: &str, body: &[u8]) -> Vec<u8> {
    let mut response = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nX-Test: si\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

#[tokio::test]
async fn an_exchange_is_shown_in_progress_and_then_completed() {
    let mut app = App::start("completed", 10).await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let origin = listener.local_addr().unwrap();
    let mut client = send(app.address, origin, "/pedidos?n=1").await;
    let (mut stream, _) = listener.accept().await.unwrap();
    read_request(&mut stream).await;

    app.poll_until(|traffic| traffic.len() == 1).await;
    let row = app.traffic.row(0).unwrap().clone();
    assert!(row.in_progress());
    assert_eq!((row.status, row.millis, row.bytes), (None, None, 0));
    assert_eq!(row.url(), format!("http://{origin}/pedidos?n=1"));
    app.traffic.select(row.id);
    let detail = app.detail().await.unwrap();
    assert!(detail.request.headers.contains("content-length: 4"));
    assert!(detail.response.headers.is_empty());

    stream
        .write_all(&response("404 Not Found", "no está".as_bytes()))
        .await
        .unwrap();
    client.read_to_end(&mut Vec::new()).await.unwrap();
    app.poll_until(finished).await;
    assert_eq!(app.traffic.len(), 1);
    let row = app.traffic.selected().unwrap();
    assert_eq!(row.state, ExchangeState::Completed);
    assert_eq!((row.status, row.bytes), (Some(404), "no está".len()));
    assert!(row.millis.is_some());
    let detail = app.detail().await.unwrap();
    assert_eq!(detail.request.body.text, "hola");
    assert_eq!(detail.response.body.text, "no está");
    assert_eq!(detail.response.body.extent, Extent::Full);
    assert!(detail.response.headers.contains("x-test: si"));
}

#[tokio::test]
async fn failures_keep_the_reason_and_mark_the_body_as_incomplete() {
    let mut app = App::start("failed", 10).await;
    // Promete diez bytes, envía cuatro y cierra.
    let (cut, _task) = origin(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhola".to_vec()).await;
    let mut client = send(app.address, cut, "/cortada").await;
    // El proxy también le corta la respuesta al cliente.
    let _ = client.read_to_end(&mut Vec::new()).await;
    app.poll_until(finished).await;
    let row = app.traffic.row(0).unwrap().clone();
    assert!(matches!(&row.state, ExchangeState::Failed(reason) if !reason.is_empty()));
    assert_eq!(row.status_label(), "200 ✕");
    app.traffic.select(row.id);
    let body = app.detail().await.unwrap().response.body;
    assert_eq!(
        (body.text.as_str(), body.extent),
        ("hola", Extent::Incomplete)
    );

    // Atado y sin escuchar: si solo se cerrara, el puerto podría acabar en el origen de otro test.
    let reserved = TcpSocket::new_v4().unwrap();
    reserved.bind(LOOPBACK.parse().unwrap()).unwrap();
    let nobody = reserved.local_addr().unwrap();
    get(app.address, nobody, "/nadie").await;
    app.poll_until(|traffic| traffic.len() == 2 && finished(traffic))
        .await;
    let row = app.traffic.row(1).unwrap();
    assert!(matches!(row.state, ExchangeState::Failed(_)));
    assert_eq!(row.status, Some(502));
}

/// Sin esto, el Diff daría por iguales dos cuerpos porque lo es lo que llegó de ellos.
#[tokio::test]
async fn a_body_without_its_end_is_incomplete_even_if_no_byte_is_missing() {
    const EVENTS: &[u8] = b"data: hola\n\n";
    let mut app = App::start("cut", 10).await;
    let content = async |app: &App| {
        let row = app.traffic.row(app.traffic.len() - 1).unwrap();
        let read = app.source.content(row).await.unwrap();
        assert_eq!(&read.row, row);
        (read.row.state, read.content)
    };

    // La respuesta se corta después de unos bytes, antes del primero o en mitad de unos eventos.
    let events = [
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 99\r\n\r\n",
        EVENTS,
    ];
    for (head, received) in [
        (
            &b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhola"[..],
            &b"hola"[..],
        ),
        (b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n", b""),
        (&events.concat(), EVENTS),
    ] {
        let (cut, _task) = origin(head.to_vec()).await;
        let mut client = send(app.address, cut, "/cortada").await;
        let _ = client.read_to_end(&mut Vec::new()).await;
        app.poll_until(finished).await;
        let (state, [request, response]) = content(&app).await;
        assert!(matches!(state, ExchangeState::Failed(_)), "{state:?}");
        assert_eq!(
            (&request.body[..], request.incomplete),
            (&b"hola"[..], false)
        );
        assert_eq!(
            (&response.body[..], response.size),
            (received, received.len())
        );
        assert!(response.incomplete, "{received:?}");
    }

    // El cliente aún está enviando la petición: que no haya nada no quiere decir que esté vacía.
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(app.address).await.unwrap();
    let head = format!(
        "POST http://{address}/ HTTP/1.1\r\nHost: {address}\r\nContent-Length: 8\r\n\r\nhola"
    );
    client.write_all(head.as_bytes()).await.unwrap();
    let (mut stream, _) = listener.accept().await.unwrap();
    read_request(&mut stream).await;
    app.poll_until(|traffic| traffic.len() == 4).await;
    let (state, [request, _]) = content(&app).await;
    assert_eq!((state, request.size), (ExchangeState::InProgress, 0));
    assert!(request.incomplete);
    client.write_all(b"hola").await.unwrap();
    read_until(&mut stream, b"hola").await;
    stream.write_all(&response("200 OK", b"ok")).await.unwrap();
    app.poll_until(finished).await;
    let (_, [request, response]) = content(&app).await;
    assert_eq!(
        (&request.body[..], request.incomplete),
        (&b"holahola"[..], false)
    );
    assert_eq!(
        (&response.body[..], response.incomplete),
        (&b"ok"[..], false)
    );

    // Unos eventos no tienen otro final que dejar de escucharlos: no les falta nada.
    let client = send(app.address, address, "/eventos").await;
    let (mut stream, _) = listener.accept().await.unwrap();
    read_request(&mut stream).await;
    let head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n";
    stream.write_all(&[head, EVENTS].concat()).await.unwrap();
    app.poll_until(|traffic| traffic.row(4).is_some_and(|row| row.bytes == EVENTS.len()))
        .await;
    drop(client);
    app.poll_until(finished).await;
    let (state, [_, response]) = content(&app).await;
    assert_eq!(state, ExchangeState::Completed);
    assert_eq!((&response.body[..], response.incomplete), (EVENTS, false));
}

#[tokio::test]
async fn only_the_start_of_a_large_body_is_read() {
    let mut app = App::start("large", 10).await;
    let body = "ñ".repeat(100_000);
    let (origin, _task) = origin(response("200 OK", body.as_bytes())).await;
    get(app.address, origin, "/grande").await;
    app.poll_until(finished).await;
    let id = app.traffic.row(0).unwrap().id;
    app.traffic.select(id);
    let shown = app.detail().await.unwrap().response.body;
    assert_eq!((shown.size, shown.extent), (200_000, Extent::Preview));
    assert!(shown.text.starts_with(&body[..BODY_LIMIT]));
    assert!(shown.text.len() < BODY_LIMIT + 100);
}

#[tokio::test]
async fn evicted_exchanges_disappear_from_the_list_and_have_no_detail() {
    let mut app = App::start("evicted", 2).await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    get(app.address, origin, "/0").await;
    app.poll_until(finished).await;
    let first = app.traffic.row(0).unwrap().clone();
    app.traffic.select(first.id);

    get(app.address, origin, "/1").await;
    get(app.address, origin, "/2").await;
    // El store ya lo ha descartado, aunque la interfaz aún no haya leído los eventos.
    assert!(app.detail().await.is_none());
    app.poll_until(|traffic| traffic.row(1).is_some_and(|row| row.path == "/2"))
        .await;
    assert_eq!(app.paths(), ["/1", "/2"]);
    assert!(app.traffic.selected().is_none());
}

/// Lo que pasa a disco se sigue viendo igual, y lo que se descarta se cuenta.
#[tokio::test]
async fn what_leaves_the_memory_is_read_from_disk() {
    let mut app = App::start_with(CaptureConfig {
        max_disk_size: 1000,
        ..config("spilled", 1)
    })
    .await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    get(app.address, origin, "/0").await;
    get(app.address, origin, "/1").await;
    app.poll_until(|traffic| traffic.len() == 2 && finished(traffic))
        .await;
    let first = app.traffic.row(0).unwrap().clone();
    let spilled = async {
        while app.source.store.get_detail(ExchangeId(first.id)).is_some() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(LIMIT, spilled).await.expect("no pasó a disco");

    app.traffic.select(first.id);
    let detail = app.detail().await.unwrap();
    assert!(detail.request.headers.contains("content-length: 4"));
    assert!(detail.response.headers.contains("x-test: si"));
    assert_eq!(detail.request.body.text, "hola");
    assert_eq!(detail.response.body.text, "ok");
    assert_eq!(detail.response.body.extent, Extent::Full);
    let read = app.source.content(&first).await.unwrap();
    assert_eq!((&read.row, &read.content[1].body[..]), (&first, &b"ok"[..]));
    assert!(read.content.iter().all(|content| !content.incomplete));
    assert_eq!(app.source.discarded(), Discarded::default());

    // Se van los más antiguos, menos el que se está mirando.
    app.source.protect(&[first.id]);
    for n in 2..30 {
        get(app.address, origin, &format!("/{n}")).await;
    }
    let gone = app.source.discarded().over_limit;
    assert!(gone >= 3, "{gone}");
    app.poll_until(|traffic| traffic.row(1).is_some_and(|row| row.id > gone))
        .await;
    assert_eq!(app.traffic.row(0), Some(&first));
    assert!(app.detail().await.is_some());
}

/// Un replay sigue en marcha aunque se vacíe la captura. Lo que haga después no está en ella, pero
/// gasta ids.
#[tokio::test]
async fn a_forgotten_replay_does_not_push_out_any_row() {
    let mut app = App::start("forgotten", 2).await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    let receive = async || {
        let (mut stream, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
        read_request(&mut stream).await;
        stream
    };
    get(app.address, origin, "/repetida").await;
    app.poll_until(finished).await;
    let mut draft = app.replays.draft(0).await.unwrap();
    draft.url = format!("http://{}/", listener.local_addr().unwrap());
    draft.any_host = true;
    let sending = app.replays.send(draft);
    let mut replayed = receive().await;
    app.source.clear();
    app.traffic.clear();

    get(app.address, origin, "/a").await;
    app.poll_until(finished).await;
    let first = app.traffic.row(0).unwrap().id;
    app.traffic.select(first);
    let redirect = response("307 Temporary Redirect\r\nLocation: /otra", b"");
    replayed.write_all(&redirect).await.unwrap();
    let mut followed = receive().await;
    get(app.address, origin, "/b").await;
    app.poll_until(|traffic| {
        finished(traffic) && traffic.visible_rows().any(|row| row.path == "/b")
    })
    .await;
    assert_eq!(app.traffic.visible, [first, first + 2]);
    assert_eq!(app.paths(), ["/a", "/b"]);
    assert_eq!(app.traffic.selected().unwrap().id, first);

    // Tampoco cambia nada al volver a leer la captura.
    app.traffic.toggle_pause(&mut app.source);
    get(app.address, origin, "/c").await;
    app.traffic.toggle_pause(&mut app.source);
    app.poll_until(finished).await;
    assert_eq!(app.paths(), ["/b", "/c"]);
    let kept = app.source.store.list_summaries();
    assert!(
        app.traffic
            .visible
            .iter()
            .copied()
            .eq(kept.iter().map(|kept| kept.id.0))
    );

    followed
        .write_all(&response("200 OK", b"ok"))
        .await
        .unwrap();
    let replayed = timeout(LIMIT, sending.result).await.unwrap();
    assert!(replayed.unwrap().unwrap().redirect.is_none());
}

#[tokio::test]
async fn lagging_behind_recovers_the_state_of_the_store() {
    let mut app = App::start("lagged", 50).await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    // La tabla ya la tiene: se tiene que ir aunque se pierda el aviso de que se descartó.
    get(app.address, origin, "/vista").await;
    app.poll_until(finished).await;
    // Más de los 1024 eventos que guarda el canal: como poco, dos por petición.
    for n in 0..600 {
        get(app.address, origin, &format!("/{n}")).await;
    }
    assert!(app.source.events.len() > 1024);
    app.poll_until(|traffic| traffic.len() == 50 && finished(traffic))
        .await;
    let expected: Vec<String> = (550..600).map(|n| format!("/{n}")).collect();
    assert_eq!(app.paths(), expected);
}

#[tokio::test]
async fn clearing_empties_the_store_and_forgets_pending_events() {
    let mut app = App::start("clear", 10).await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    get(app.address, origin, "/vista").await;
    app.poll_until(finished).await;

    // Una en curso y otra terminada que la interfaz todavía no ha leído.
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let mut client = send(app.address, listener.local_addr().unwrap(), "/en-curso").await;
    let (mut stream, _) = listener.accept().await.unwrap();
    read_request(&mut stream).await;
    get(app.address, origin, "/pendiente").await;

    app.source.clear();
    app.traffic.clear();
    assert!(app.source.store.list_summaries().is_empty());
    app.poll();
    assert_eq!(app.traffic.len(), 0);

    stream.write_all(&response("200 OK", b"ok")).await.unwrap();
    client.read_to_end(&mut Vec::new()).await.unwrap();
    get(app.address, origin, "/nueva").await;
    app.poll_until(finished).await;
    assert_eq!(app.paths(), ["/nueva"]);
}

#[tokio::test]
async fn a_busy_port_is_reported() {
    let busy = TcpListener::bind(LOOPBACK).await.unwrap();
    let (_thread, startup) = proxy::start(
        busy.local_addr().unwrap(),
        config("busy", 10),
        Setup::default(),
    );
    let error = startup.await.unwrap().err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
}

#[tokio::test]
async fn stopping_does_not_wait_for_open_connections() {
    let app = App::start("stop", 10).await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let mut client = send(app.address, listener.local_addr().unwrap(), "/eterna").await;
    let (_stream, _) = listener.accept().await.unwrap();
    // El margen que da GPUI al cerrar la app.
    let start = std::time::Instant::now();
    app.thread.stop().await.unwrap();
    assert!(start.elapsed() < gpui::SHUTDOWN_TIMEOUT);
    let _ = timeout(LIMIT, client.read_to_end(&mut Vec::new()))
        .await
        .expect("la conexión sigue abierta");

    drop((app.source, app.replays));
    let directory = directory("stop");
    let deleted = async {
        while !databases(&directory).is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(LIMIT, deleted)
        .await
        .expect("la captura sigue en disco");
}

fn databases(directory: &Path) -> Vec<PathBuf> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}

#[tokio::test]
async fn resuming_reads_captures_even_if_the_events_were_already_drained() {
    let mut app = App::start("resume", 2).await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    get(app.address, origin, "/primera").await;
    app.poll_until(finished).await;
    app.traffic.select(0);
    app.traffic.toggle_pause(&mut app.source);
    for path in ["/segunda", "/tercera"] {
        get(app.address, origin, path).await;
        app.poll();
    }
    // Ya no se puede abrir, así que se va aunque la tabla esté en pausa.
    assert!(app.paths().is_empty());
    assert!(app.source.events.is_empty());
    app.traffic.toggle_pause(&mut app.source);
    app.poll_until(|traffic| traffic.len() == 2 && finished(traffic))
        .await;
    assert_eq!(app.paths(), ["/segunda", "/tercera"]);

    app.traffic.toggle_pause(&mut app.source);
    get(app.address, origin, "/borrada").await;
    app.poll();
    app.source.clear();
    app.traffic.clear();
    get(app.address, origin, "/nueva").await;
    app.poll();
    app.traffic.toggle_pause(&mut app.source);
    app.poll_until(finished).await;
    assert_eq!(app.paths(), ["/nueva"]);
}

/// En pausa se lee que ha empezado, pero la fila se deja para cuando se reanude.
#[tokio::test]
async fn what_was_cleared_while_paused_does_not_come_back_when_it_ends() {
    let mut app = App::start("clear-paused", 10).await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    app.traffic.toggle_pause(&mut app.source);
    let mut client = send(app.address, listener.local_addr().unwrap(), "/en-curso").await;
    let (mut stream, _) = listener.accept().await.unwrap();
    read_request(&mut stream).await;
    app.poll();
    app.source.clear();
    app.traffic.clear();
    app.traffic.toggle_pause(&mut app.source);

    stream.write_all(&response("200 OK", b"ok")).await.unwrap();
    client.read_to_end(&mut Vec::new()).await.unwrap();
    get(app.address, origin, "/nueva").await;
    app.poll_until(|traffic| {
        finished(traffic) && traffic.visible_rows().last().unwrap().path == "/nueva"
    })
    .await;
    assert_eq!(app.paths(), ["/nueva"]);
}

#[tokio::test]
async fn websocket_messages_are_shown_while_it_is_open() {
    let mut app = App::start("websocket", 10).await;
    let (url, mut client, mut origin) = websocket(&app).await;
    app.poll_until(responded).await;
    let row = app.traffic.row(0).unwrap().clone();
    assert!(row.in_progress());
    assert_eq!((row.protocol(), row.status), ("WS", Some(101)));
    assert_eq!(row.url(), url);
    app.traffic.select(row.id);
    // Ni la petición ni la respuesta llevan cuerpo, así que no les falta nada.
    let sides = app.source.content(&row).await.unwrap().content;
    assert!(sides.iter().all(|side| !side.incomplete));

    client.write_all(b"\x81\x84\0\0\0\0hola").await.unwrap();
    let sent = app.messages(0, 1).await;
    assert_eq!(
        (sent[0].direction, &sent[0].kind),
        (Direction::Sent, &MessageKind::Text)
    );
    assert_eq!(&*sent[0].data, b"hola");
    origin.write_all(b"\x82\x03\x01\x02\x03").await.unwrap();
    // Solo se piden los que faltan.
    let received = app.messages(1, 1).await;
    assert_eq!(
        (received[0].index, received[0].direction, &received[0].kind),
        (1, Direction::Received, &MessageKind::Binary)
    );

    app.poll_until(|traffic| traffic.row(0).is_some_and(|row| row.bytes == 3))
        .await;
    // Sin mensajes nuevos no hay nada que volver a dibujar.
    assert!(app.source.poll().rows.is_empty());

    origin.write_all(b"\x88\x02\x03\xe8").await.unwrap();
    client.write_all(b"\x88\x82\0\0\0\0\x03\xe8").await.unwrap();
    app.poll_until(finished).await;
    assert_eq!(app.traffic.row(0).unwrap().state, ExchangeState::Completed);
    let closing = app.messages(2, 2).await;
    assert!(
        closing
            .iter()
            .all(|message| message.kind == MessageKind::Close(Some(1000)))
    );
}

#[tokio::test]
async fn events_are_shown_while_the_response_is_open() {
    const FIRST: &str = "event: saludo\nid: 1\ndata: hola\n\n";
    const SECOND: &str = "data: adios\n\n";
    let mut app = App::start("sse", 10).await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let mut client = send(app.address, listener.local_addr().unwrap(), "/eventos").await;
    let (mut origin, _) = listener.accept().await.unwrap();
    read_request(&mut origin).await;
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n";
    origin
        .write_all(format!("{head}{FIRST}").as_bytes())
        .await
        .unwrap();
    app.poll_until(responded).await;
    let row = app.traffic.row(0).unwrap().clone();
    assert!(row.in_progress());
    assert_eq!((row.protocol(), row.scheme.as_str()), ("SSE", "http"));
    app.traffic.select(row.id);
    let headers = app.detail().await.unwrap().response.headers;
    assert!(headers.contains("content-type: text/event-stream"));
    let events = app.messages(0, 1).await;
    assert_eq!(
        events[0].kind,
        MessageKind::Event {
            name: Some("saludo".into()),
            id: Some("1".into())
        }
    );

    origin.write_all(SECOND.as_bytes()).await.unwrap();
    assert_eq!(&*app.messages(1, 1).await[0].data, b"adios");
    let size = FIRST.len() + SECOND.len();
    app.poll_until(|traffic| traffic.row(0).is_some_and(|row| row.bytes == size))
        .await;
    assert!(app.traffic.row(0).unwrap().in_progress());

    drop(origin);
    client.read_to_end(&mut Vec::new()).await.unwrap();
    app.poll_until(finished).await;
    let body = app.detail().await.unwrap().response.body;
    assert_eq!(body.text, format!("{FIRST}{SECOND}"));
}

/// Un stream puede seguir abierto horas después de limpiar: no debe volver a la lista.
#[tokio::test]
async fn clearing_forgets_streams_that_are_still_open() {
    let mut app = App::start("clear-stream", 10).await;
    let (_, mut client, mut origin) = websocket(&app).await;
    app.poll_until(responded).await;
    let row = app.traffic.row(0).unwrap().clone();
    app.source.clear();
    app.traffic.clear();

    client.write_all(b"\x81\x84\0\0\0\0hola").await.unwrap();
    // Cuando el origen lo recibe, el proxy ya lo ha capturado.
    read_until(&mut origin, b"\x81\x84").await;
    app.poll();
    assert_eq!(app.traffic.len(), 0);
    assert!(app.source.stream_messages(&row, 0).await.is_none());
}

#[tokio::test]
async fn stopping_does_not_wait_for_open_websockets() {
    let app = App::start("stop-websocket", 10).await;
    let (_, mut client, _origin) = websocket(&app).await;
    let start = std::time::Instant::now();
    app.thread.stop().await.unwrap();
    assert!(start.elapsed() < gpui::SHUTDOWN_TIMEOUT);
    let mut frame = [0; 4];
    timeout(LIMIT, client.read_exact(&mut frame))
        .await
        .expect("la conexión sigue abierta")
        .unwrap();
    // El cliente recibe un cierre 1001: el servidor se va.
    assert_eq!((frame[0], &frame[2..]), (0x88, &b"\x03\xe9"[..]));
}

#[tokio::test]
async fn a_replay_is_a_new_row_that_can_be_compared_with_the_original() {
    let mut app = App::start("replay", 10).await;
    // No cabe en la vista previa del detalle.
    let body = "línea\n".repeat(30_000);
    let (origin, _task) = origin(response("200 OK", body.as_bytes())).await;
    get(app.address, origin, "/pedidos?n=1").await;
    app.poll_until(finished).await;
    let original = app.traffic.row(0).unwrap().clone();

    let draft = app.replays.draft(original.id).await.unwrap();
    assert_eq!(draft.url, original.url());
    let sending = app.replays.send(draft);
    let replayed = timeout(LIMIT, sending.result).await.unwrap();
    let replayed = replayed.unwrap().unwrap();
    assert!(replayed.redirect.is_none());
    // Con la captura en pausa la fila no llega a la tabla, pero se puede enseñar igual.
    let row = app.replays.row(replayed.exchange).unwrap();
    assert_eq!((row.replay_of, row.status), (Some(original.id), Some(200)));
    assert_eq!(row.url(), original.url());

    app.poll_until(|traffic| traffic.len() == 2 && finished(traffic))
        .await;
    assert_eq!(app.traffic.row(1), Some(&row));
    app.traffic.select(row.id);
    assert_eq!(app.traffic.comparison(), Some(&original));
    for row in [&original, &row] {
        let [request, response] = app.source.content(row).await.unwrap().content;
        assert_eq!((request.body.as_slice(), request.size), (&b"hola"[..], 4));
        assert!(response.headers.contains("x-test: si"));
        assert_eq!(response.size, body.len());
        assert_eq!(response.body, body.as_bytes());
    }

    app.source.clear();
    assert!(app.replays.draft(original.id).await.is_none());
    assert!(app.replays.row(replayed.exchange).is_none());
    assert!(app.source.content(&row).await.is_none());
}

#[tokio::test]
async fn a_replay_can_be_stopped_and_does_not_hold_the_proxy_open() {
    let mut app = App::start("replay-stop", 10).await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    get(app.address, origin, "/").await;
    app.poll_until(finished).await;
    let silent = TcpListener::bind(LOOPBACK).await.unwrap();
    let mut draft = app.replays.draft(0).await.unwrap();
    draft.url = format!("http://{}/", silent.local_addr().unwrap());
    draft.any_host = true;

    let sending = app.replays.send(draft.clone());
    let (_first, _) = timeout(LIMIT, silent.accept()).await.unwrap().unwrap();
    drop(sending.stop);
    let replayed = timeout(LIMIT, sending.result)
        .await
        .expect("sigue en marcha");
    let row = app
        .replays
        .row(replayed.unwrap().unwrap().exchange)
        .unwrap();
    assert!(matches!(row.state, ExchangeState::Failed(_)), "{row:?}");

    let sending = app.replays.send(draft);
    let (_second, _) = timeout(LIMIT, silent.accept()).await.unwrap().unwrap();
    let start = std::time::Instant::now();
    app.thread.stop().await.unwrap();
    assert!(start.elapsed() < gpui::SHUTDOWN_TIMEOUT);
    // Al cerrarse el runtime puede caer antes la conexión o la tarea entera: las dos cosas valen.
    let _ = timeout(LIMIT, sending.result)
        .await
        .expect("sigue en marcha");
}

fn summary(scheme: proxy_core::Scheme) -> ExchangeSummary {
    ExchangeSummary {
        id: ExchangeId(17),
        started_at: std::time::SystemTime::UNIX_EPOCH,
        method: "GET".into(),
        scheme,
        host: "example.com".into(),
        path: "/orders".into(),
        protocol: proxy_core::Protocol::Http11,
        stream: None,
        status: None,
        duration_ms: None,
        request_size: 0,
        response_size: 0,
        state: ExchangeState::InProgress,
        replay_of: None,
        webhook: false,
    }
}

#[test]
fn http_summary_uses_the_http_scheme() {
    let request = row(summary(proxy_core::Scheme::Http));
    assert_eq!(request.protocol(), "HTTP");
    assert_eq!(request.url(), "http://example.com/orders");
}

#[test]
fn https_is_preserved_for_both_http_versions() {
    for protocol in [proxy_core::Protocol::Http11, proxy_core::Protocol::Http2] {
        let request = row(ExchangeSummary {
            protocol,
            ..summary(proxy_core::Scheme::Https)
        });
        assert_eq!(request.protocol(), "HTTPS");
        assert_eq!(request.url(), "https://example.com/orders");
    }
}

#[tokio::test]
async fn shutdown_releases_the_port_before_confirming_completion() {
    let app = App::start("released", 10).await;
    app.thread.stop().await.unwrap();
    let _listener = TcpListener::bind(app.address).await.unwrap();
}
