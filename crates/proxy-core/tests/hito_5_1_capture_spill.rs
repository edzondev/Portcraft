//! La captura conserva en disco lo que no cabe en memoria.
//!
//! 1. Los intercambios que salen de la memoria siguen en la lista y se leen de SQLite enteros:
//!    cabeceras, cuerpos y mensajes.
//! 2. Lo que se descarta por un límite se cuenta y se avisa, empezando por lo más antiguo, y nunca es
//!    algo protegido ni algo que siga en curso.
//! 3. Las repeticiones no se escriben en disco, y nada de lo escrito sobrevive al store.

use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, CapturedBody, Discarded, ExchangeId, ExchangeState,
    Header, Proxy, ProxyConfig, REDACTED, ReplayConfig, ReplayRequest, replay,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(30);

/// Carpeta vacía y propia de cada test.
fn directory(test: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("hito_5_1")
        .join(test);
    let _ = fs::remove_dir_all(&directory);
    directory
}

async fn start(config: CaptureConfig) -> (Proxy, CaptureStore) {
    let store = CaptureStore::open(config).await.unwrap();
    let address = LOOPBACK.parse().unwrap();
    let proxy = Proxy::start_with(address, ProxyConfig::default(), store.clone());
    (proxy.await.unwrap(), store)
}

async fn read_head(stream: &mut TcpStream) -> Option<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.ok()?);
    }
    String::from_utf8(head).ok()
}

/// Origen que contesta a cada petición con su propia ruta, sin cerrar la conexión.
async fn echo() -> SocketAddr {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                while let Some(head) = read_head(&mut stream).await {
                    let path = head.split(' ').nth(1).unwrap();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nX-Path: {path}\r\nContent-Length: {}\r\n\r\n{path}",
                        path.len()
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            });
        }
    });
    addr
}

/// Pide `/0`, `/1`… de una en una por la misma conexión.
async fn get_many(proxy: &Proxy, origin: SocketAddr, paths: std::ops::Range<usize>) {
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let requests = async {
        for n in paths {
            let request = format!("GET http://{origin}/{n} HTTP/1.1\r\nHost: {origin}\r\n\r\n");
            client.write_all(request.as_bytes()).await.unwrap();
            read_head(&mut client).await.unwrap();
            let mut body = vec![0; format!("/{n}").len()];
            client.read_exact(&mut body).await.unwrap();
        }
    };
    timeout(LIMIT, requests)
        .await
        .expect("el tráfico se bloqueó");
}

#[tokio::test]
async fn more_exchanges_than_fit_in_memory_stay_in_the_list() {
    const COUNT: usize = 1200;
    let (proxy, store) = start(CaptureConfig {
        directory: directory("more_than_memory"),
        ..CaptureConfig::default()
    })
    .await;
    assert!(COUNT > CaptureConfig::default().max_entries);
    get_many(&proxy, echo().await, 0..COUNT).await;

    let paths: Vec<_> = store
        .list_summaries()
        .into_iter()
        .map(|row| row.path)
        .collect();
    assert_eq!(paths.len(), COUNT);
    assert!(paths.into_iter().eq((0..COUNT).map(|n| format!("/{n}"))));
}

/// Envía `request` y lee hasta que cierran la conexión.
async fn send(proxy: &Proxy, request: &[u8]) -> Vec<u8> {
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    client.write_all(request).await.unwrap();
    let mut received = Vec::new();
    timeout(LIMIT, client.read_to_end(&mut received))
        .await
        .expect("el proxy no cerró la conexión")
        .unwrap();
    received
}

/// Origen que lee `body_len` bytes de cuerpo, contesta con `response` y cierra.
async fn origin(body_len: usize, response: Vec<u8>) -> SocketAddr {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            read_head(&mut stream).await.unwrap();
            stream.read_exact(&mut vec![0; body_len]).await.unwrap();
            stream.write_all(&response).await.unwrap();
        }
    });
    addr
}

fn response(headers: &str, body: &[u8]) -> Vec<u8> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n",
        body.len()
    );
    [head.as_bytes(), body].concat()
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let waiting = async {
        while !done() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(LIMIT, waiting)
        .await
        .unwrap_or_else(|_| panic!("no ocurrió: {what}"));
}

/// Espera a que haya salido de la memoria sin salir de la lista.
async fn on_disk(store: &CaptureStore, id: ExchangeId) {
    until("pasar a disco", || store.get_detail(id).is_none()).await;
    assert!(store.get_summary(id).is_some(), "se descartó {id:?}");
}

fn ids(store: &CaptureStore) -> Vec<u64> {
    store.list_summaries().iter().map(|row| row.id.0).collect()
}

/// Espera a que no quede ninguno en curso y a que solo `count` sigan en memoria.
async fn settled(store: &CaptureStore, count: usize) {
    until("terminar de escribir", || {
        let rows = store.list_summaries();
        rows.iter()
            .all(|row| row.state != ExchangeState::InProgress)
            && rows
                .iter()
                .filter(|row| store.get_detail(row.id).is_some())
                .count()
                == count
    })
    .await;
}

fn sqlite(directory: &Path) -> rusqlite::Connection {
    let mut databases = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "db"));
    let db = rusqlite::Connection::open(databases.next().unwrap()).unwrap();
    assert!(databases.next().is_none());
    db
}

fn count(db: &rusqlite::Connection, table: &str) -> i64 {
    let query = format!("SELECT count(*) FROM {table}");
    db.query_row(&query, [], |row| row.get(0)).unwrap()
}

/// Todo lo que hay en la carpeta contiene `text`. El índice `-shm` solo tiene números de página, y no
/// se deja leer mientras se usa.
fn written(directory: &Path, text: &str) -> bool {
    fs::read_dir(directory).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        path.extension()
            .is_none_or(|extension| extension != "db-shm")
            && fs::read(&path)
                .unwrap()
                .windows(text.len())
                .any(|window| window == text.as_bytes())
    })
}

/// Lo que se puede comparar de un cuerpo: lo que dice de sí mismo y lo que se lee de él.
async fn body(body: &CapturedBody) -> (u64, bool, bool, Vec<u8>, Vec<u8>) {
    (
        body.size(),
        body.is_truncated(),
        body.is_pending(),
        body.preview().to_vec(),
        body.read(0, usize::MAX).await.unwrap(),
    )
}

#[tokio::test]
async fn an_old_exchange_is_loaded_from_disk() {
    const COUNT: usize = 1050;
    let directory = directory("old_one");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        ..CaptureConfig::default()
    })
    .await;
    get_many(&proxy, echo().await, 0..COUNT).await;
    settled(&store, CaptureConfig::default().max_entries).await;

    for id in [0, 25, 49, 50, COUNT as u64 - 1] {
        let detail = store.load_detail(ExchangeId(id)).await.unwrap();
        assert_eq!(detail.summary.path, format!("/{id}"));
        assert_eq!(
            Some(&detail.summary),
            store.get_summary(ExchangeId(id)).as_ref()
        );
        let header = Header {
            name: "x-path".into(),
            value: format!("/{id}"),
        };
        assert!(detail.response_headers.contains(&header), "{detail:?}");
        assert_eq!(detail.response_body.preview(), format!("/{id}").as_bytes());
    }
    assert_eq!(count(&sqlite(&directory), "exchange"), 50);
    assert_eq!(store.discarded(), Discarded::default());
    // Leerlos no los devuelve a la memoria.
    assert!(store.get_detail(ExchangeId(0)).is_none());
}

#[tokio::test]
async fn nothing_is_lost_on_the_way_to_disk() {
    let sent = "ñ".repeat(100_000).into_bytes();
    let binary: Vec<u8> = (0..=255).collect();
    let events = b"event: saludo\nid: 7\ndata: {\"token\":\"s3creto\"}\n\ndata: fin\n\n";
    let cases: [(usize, Vec<u8>); 6] = [
        // Un cuerpo en SQLite desde el principio y otro que estaba en memoria.
        (
            sent.len(),
            response("X-Uno: a: b\r\nX-Uno:  c \r\nX-Vacia:\r\n", &binary),
        ),
        (3, response("", &sent)),
        (0, response("X-Latin: caf\u{e9}\r\n", b"")),
        // Justo lo que cabe en un bloque.
        (0, response("", &sent[..64 * 1024])),
        (0, response("Content-Type: text/event-stream\r\n", events)),
        // La respuesta se corta.
        (
            0,
            b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhola".to_vec(),
        ),
    ];
    let (proxy, store) = start(CaptureConfig {
        directory: directory("round_trip"),
        max_entries: 1,
        ..CaptureConfig::default()
    })
    .await;
    let other = echo().await;
    for (index, (length, response)) in cases.into_iter().enumerate() {
        let id = ExchangeId(index as u64 * 2);
        let addr = origin(length, response).await;
        let head = format!(
            "POST http://{addr}/?token=s3creto HTTP/1.1\r\nHost: {addr}\r\nCookie: s3creto\r\n\
             Connection: close\r\nContent-Length: {length}\r\n\r\n"
        );
        let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(&sent[..length]).await.unwrap();
        let _ = timeout(LIMIT, client.read_to_end(&mut Vec::new()))
            .await
            .unwrap();
        settled(&store, 1).await;

        let before = store.get_detail(id).unwrap();
        let messages = store.get_messages(id, 0).unwrap();
        assert_eq!(messages.messages.len(), if index == 4 { 2 } else { 0 });
        get_many(&proxy, other, 0..1).await;
        on_disk(&store, id).await;
        let after = store.load_detail(id).await.unwrap();
        assert_eq!(after.summary, before.summary);
        assert_eq!(after.request_headers, before.request_headers);
        assert_eq!(after.response_headers, before.response_headers);
        assert_eq!(
            body(&after.request_body).await,
            body(&before.request_body).await
        );
        assert_eq!(
            body(&after.response_body).await,
            body(&before.response_body).await
        );

        assert!(store.get_messages(id, 0).is_none());
        assert_eq!(store.load_messages(id, 0).await.unwrap(), messages);
        let rest = store.load_messages(id, 1).await.unwrap();
        assert_eq!(
            rest.messages,
            messages.messages.get(1..).unwrap_or_default()
        );
        assert_eq!(store.load_messages(id, 9).await.unwrap().messages, []);
    }
}

/// Todos los tipos de mensaje, y los que hubo que descartar para no llenar la memoria.
#[tokio::test]
async fn websocket_messages_are_read_from_disk() {
    let (proxy, store) = start(CaptureConfig {
        directory: directory("websocket"),
        max_entries: 1,
        // Una octava parte por stream: no caben todos.
        max_stream_memory: 16 * 1024,
        ..CaptureConfig::default()
    })
    .await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!(
        "GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    client.write_all(request.as_bytes()).await.unwrap();
    let (mut server, _) = listener.accept().await.unwrap();
    read_head(&mut server).await.unwrap();
    server
        .write_all(
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
              Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n",
        )
        .await
        .unwrap();
    read_head(&mut client).await.unwrap();
    for _ in 0..20 {
        server.write_all(b"\x81\x04hola").await.unwrap();
    }
    server
        .write_all(b"\x82\x02\x00\xff\x89\x00\x8a\x01a")
        .await
        .unwrap();
    server.write_all(b"\x88\x05\x03\xe9fin").await.unwrap();
    client.write_all(b"\x88\x82\0\0\0\0\x03\xe9").await.unwrap();
    until("el cierre", || {
        store
            .get_summary(ExchangeId(0))
            .unwrap()
            .duration_ms
            .is_some()
    })
    .await;

    let before = store.get_messages(ExchangeId(0), 0).unwrap();
    assert!(
        before.dropped > 0 && before.messages.len() > 4,
        "{before:?}"
    );
    get_many(&proxy, echo().await, 0..1).await;
    on_disk(&store, ExchangeId(0)).await;
    assert_eq!(store.load_messages(ExchangeId(0), 0).await.unwrap(), before);
    let last = before.messages.last().unwrap();
    let newest = store
        .load_messages(ExchangeId(0), last.index)
        .await
        .unwrap();
    assert_eq!(newest.messages, std::slice::from_ref(last));
}

#[tokio::test]
async fn an_open_exchange_is_never_discarded() {
    let (proxy, store) = start(CaptureConfig {
        directory: directory("open"),
        max_entries: 2,
        max_disk_size: 0,
        ..CaptureConfig::default()
    })
    .await;
    let slow = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = slow.local_addr().unwrap();
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request =
        format!("GET http://{addr}/lenta HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    client.write_all(request.as_bytes()).await.unwrap();
    let (mut stream, _) = slow.accept().await.unwrap();
    read_head(&mut stream).await.unwrap();

    get_many(&proxy, echo().await, 1..6).await;
    until("terminar", || ids(&store) == [0, 5]).await;
    stream.write_all(&response("", b"ok")).await.unwrap();
    client.read_to_end(&mut Vec::new()).await.unwrap();
    until("terminar", || {
        store.get_summary(ExchangeId(0)).unwrap().status.is_some()
    })
    .await;
    get_many(&proxy, echo().await, 6..7).await;
    until("descartar la más antigua", || ids(&store) == [5, 6]).await;
    assert_eq!(
        store.discarded(),
        Discarded {
            over_limit: 5,
            unwritten: 0
        }
    );
}

/// El tope cuenta todo lo que hay en la base de datos. Sale lo más antiguo, salvo lo protegido.
#[tokio::test]
async fn the_disk_limit_discards_the_oldest_and_says_so() {
    const BODY: usize = 100 * 1024;
    let directory = directory("disk_limit");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        max_entries: 2,
        // Caben cinco: los dos que están en memoria tienen también su cuerpo en disco.
        max_disk_size: 5 * BODY as u64 + 50 * 1024,
        ..CaptureConfig::default()
    })
    .await;
    let addr = origin(0, response("", &vec![b'x'; BODY])).await;
    let mut events = store.subscribe();
    let request =
        format!("GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    for _ in 0..3 {
        send(&proxy, request.as_bytes()).await;
    }
    on_disk(&store, ExchangeId(0)).await;
    store.protect(&[ExchangeId(0), ExchangeId(2)]);
    for _ in 3..10 {
        send(&proxy, request.as_bytes()).await;
        settled(&store, 2).await;
    }

    assert_eq!(ids(&store), [0, 2, 7, 8, 9]);
    assert_eq!(
        store.discarded(),
        Discarded {
            over_limit: 5,
            unwritten: 0
        }
    );
    let mut gone = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let CaptureEvent::Discarded(ids) = event {
            gone.extend(ids.into_iter().map(|id| id.0));
        }
    }
    assert_eq!(gone, [1, 3, 4, 5, 6]);
    assert!(store.load_detail(ExchangeId(1)).await.is_none());
    for id in ids(&store) {
        let body = store
            .load_detail(ExchangeId(id))
            .await
            .unwrap()
            .response_body;
        assert_eq!(body.read(0, usize::MAX).await.unwrap().len(), BODY);
    }
    // Lo descartado tampoco sigue en SQLite.
    let blocks: i64 = sqlite(&directory)
        .query_row("SELECT sum(length(data)) FROM body_block", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(blocks, 5 * BODY as i64);

    // Al dejar de protegerlos vuelven a ser los más antiguos.
    store.protect(&[]);
    send(&proxy, request.as_bytes()).await;
    send(&proxy, request.as_bytes()).await;
    settled(&store, 2).await;
    assert_eq!(ids(&store), [7, 8, 9, 10, 11]);
}

/// La lista de lo que está en disco también ocupa memoria.
#[tokio::test]
async fn the_rows_of_what_is_on_disk_have_a_memory_limit() {
    let (proxy, store) = start(CaptureConfig {
        directory: directory("index"),
        max_entries: 10,
        max_index_memory: 64 * 1024,
        ..CaptureConfig::default()
    })
    .await;
    get_many(&proxy, echo().await, 0..1000).await;
    settled(&store, 10).await;
    let rows = ids(&store);
    let discarded = store.discarded();
    assert!((20..500).contains(&rows.len()), "{}", rows.len());
    assert_eq!(discarded.over_limit, 1000 - rows.len() as u64);
    assert_eq!(discarded.unwritten, 0);
    assert!(rows.into_iter().eq(discarded.over_limit..1000));
}

#[tokio::test]
async fn clearing_and_closing_leave_nothing_on_disk() {
    let directory = directory("cleared");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        max_entries: 1,
        max_disk_size: 300,
        ..CaptureConfig::default()
    })
    .await;
    let addr = echo().await;
    get_many(&proxy, addr, 0..20).await;
    settled(&store, 1).await;
    let last = ExchangeId(18);
    assert!(store.discarded().over_limit > 0);
    store.load_detail(last).await.unwrap();

    let first = store.clear();
    assert_eq!(first, ExchangeId(20));
    assert_eq!(store.list_summaries(), []);
    assert_eq!(store.discarded(), Discarded::default());
    assert!(store.load_detail(last).await.is_none());
    assert!(store.load_messages(last, 0).await.is_none());
    get_many(&proxy, addr, 20..22).await;
    on_disk(&store, first).await;
    let db = sqlite(&directory);
    assert_eq!(count(&db, "exchange"), 1);
    assert_eq!(count(&db, "body_block"), 1);
    drop(db);

    proxy.shutdown().await.unwrap();
    drop(store);
    until("borrar el archivo", || {
        fs::read_dir(&directory).unwrap().next().is_none()
    })
    .await;
}

/// Lo que el usuario complete puede volver en la respuesta. Una repetición no sale nunca de la
/// memoria, ni descarta a las demás por quedarse en ella.
#[tokio::test]
async fn replays_are_kept_but_never_written() {
    let directory = directory("replays");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        max_entries: 2,
        ..CaptureConfig::default()
    })
    .await;
    let addr = echo().await;
    get_many(&proxy, addr, 0..5).await;
    settled(&store, 2).await;

    // La petición que se repite ya está en disco.
    on_disk(&store, ExchangeId(0)).await;
    let mut request = ReplayRequest::new(&store, ExchangeId(0)).await.unwrap();
    assert_eq!(request.url, format!("http://{addr}/0"));
    request.url = format!("http://{addr}/completado");
    let (_stop, stopping) = tokio::sync::watch::channel(());
    let config = ReplayConfig::default();
    let replayed = replay(&store, &config, request, stopping);
    let id = replayed.await.unwrap().exchange;
    get_many(&proxy, addr, 6..12).await;
    settled(&store, 2).await;

    assert_eq!(ids(&store), (0..12).collect::<Vec<_>>());
    let detail = store.get_detail(id).unwrap();
    assert_eq!(detail.summary.replay_of, Some(ExchangeId(0)));
    assert_eq!(detail.response_body.preview(), b"/completado");
    assert!(written(&directory, "x-path:/3"));
    assert!(!written(&directory, "completado"));
}

#[tokio::test]
async fn secrets_are_still_hidden_on_disk() {
    let directory = directory("secrets");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        max_entries: 0,
        ..CaptureConfig::default()
    })
    .await;
    let answer = response(
        "Set-Cookie: s3creto\r\nContent-Type: application/json\r\n",
        br#"{"password":"s3creto","visible":"si"}"#,
    );
    let addr = origin(0, answer).await;
    let request = format!(
        "GET http://{addr}/?access_token=s3creto HTTP/1.1\r\nHost: {addr}\r\n\
         Authorization: Bearer s3creto\r\nConnection: close\r\n\r\n"
    );
    send(&proxy, request.as_bytes()).await;
    settled(&store, 0).await;
    let detail = store.load_detail(ExchangeId(0)).await.unwrap();
    assert!(detail.request_headers.contains(&Header {
        name: "authorization".into(),
        value: REDACTED.into(),
    }));
    assert!(written(&directory, "visible"));
    assert!(!written(&directory, "s3creto"));
}
