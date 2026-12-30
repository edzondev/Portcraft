//! El adaptador con un proxy de verdad: arranca en su hilo, igual que en la app, y reenvía
//! peticiones a un origen local.
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use proxy_core::CaptureConfig;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    proxy::{self, Listening, ProxyThread},
    traffic::{ExchangeState, Extent, Traffic},
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

/// Lo mismo que une `Studio`: el origen de los datos y las filas.
struct App {
    address: SocketAddr,
    source: Capture,
    traffic: Traffic,
    thread: ProxyThread,
}

impl App {
    async fn start(test: &str, max_entries: usize) -> Self {
        let (thread, startup) = proxy::start(LOOPBACK.parse().unwrap(), config(test, max_entries));
        let Listening {
            address, captures, ..
        } = startup.await.unwrap().unwrap();
        Self {
            address,
            traffic: Traffic::new(captures.max_entries()),
            source: Capture::new(captures),
            thread,
        }
    }

    fn poll(&mut self) {
        self.traffic.ingest(self.source.poll());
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

fn config(test: &str, max_entries: usize) -> CaptureConfig {
    let directory = directory(test);
    let _ = fs::remove_dir_all(&directory);
    CaptureConfig {
        max_entries,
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
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\nhola") {
        request.push(stream.read_u8().await.unwrap());
    }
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

    let closed = TcpListener::bind(LOOPBACK).await.unwrap();
    let nobody = closed.local_addr().unwrap();
    drop(closed);
    get(app.address, nobody, "/nadie").await;
    app.poll_until(|traffic| traffic.len() == 2 && finished(traffic))
        .await;
    let row = app.traffic.row(1).unwrap();
    assert!(matches!(row.state, ExchangeState::Failed(_)));
    assert_eq!(row.status, Some(502));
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

#[tokio::test]
async fn lagging_behind_recovers_the_state_of_the_store() {
    let mut app = App::start("lagged", 50).await;
    let (origin, _task) = origin(response("200 OK", b"ok")).await;
    // Dos eventos por petición: más de los 1024 que guarda el canal.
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
    let (_thread, startup) = proxy::start(busy.local_addr().unwrap(), config("busy", 10));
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

    drop(app.source);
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
    assert_eq!(app.paths(), ["/primera"]);
    assert!(app.source.events.is_empty());
    app.traffic.toggle_pause(&mut app.source);
    app.poll_until(|traffic| traffic.len() == 2 && finished(traffic))
        .await;
    assert_eq!(app.paths(), ["/segunda", "/tercera"]);
    assert!(app.traffic.selected().is_none());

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

fn summary(scheme: proxy_core::Scheme) -> ExchangeSummary {
    ExchangeSummary {
        id: ExchangeId(17),
        started_at: std::time::SystemTime::UNIX_EPOCH,
        method: "GET".into(),
        scheme,
        host: "example.com".into(),
        path: "/orders".into(),
        protocol: proxy_core::Protocol::Http11,
        status: None,
        duration_ms: None,
        request_size: 0,
        response_size: 0,
        state: ExchangeState::InProgress,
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
