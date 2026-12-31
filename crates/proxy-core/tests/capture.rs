//! Contrato de la captura de tráfico.
//!
//! 1. Un intercambio completo emite `Started` y `Completed`, deja su metadata en RAM y guarda en
//!    SQLite los cuerpos de más de 64 KB: en memoria solo queda una vista previa.
//! 2. Las cabeceras sensibles no llegan ni a la memoria del store, ni a los eventos, ni a SQLite,
//!    pero el cliente y el origen las reciben intactas.
//!
//! El resto son casos límite: entradas expulsadas, cuerpos recortados, intercambios que fallan y
//! limpieza del archivo temporal.

use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, ExchangeState, Header, Protocol, Proxy, ProxyConfig,
    REDACTED,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::broadcast,
    task::JoinHandle,
    time::{sleep, timeout},
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);
const KB: usize = 1024;

/// Carpeta vacía y propia de cada test.
fn directory(test: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    let _ = fs::remove_dir_all(&directory);
    directory
}

async fn start(config: CaptureConfig) -> (Proxy, CaptureStore) {
    let store = CaptureStore::open(config).await.unwrap();
    let proxy = Proxy::start_with(
        LOOPBACK.parse().unwrap(),
        ProxyConfig::default(),
        store.clone(),
    )
    .await
    .unwrap();
    (proxy, store)
}

/// Bytes que no se repiten cada 64 KB, para que un bloque perdido o cambiado de orden se note.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Origen que atiende una petición por conexión: lee cabeceras y `body_len` bytes, y responde.
async fn origin(body_len: usize, response: Vec<u8>) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            read_head(&mut stream).await;
            stream.read_exact(&mut vec![0; body_len]).await.unwrap();
            stream.write_all(&response).await.unwrap();
        }
    });
    (addr, task)
}

async fn read_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap());
    }
    String::from_utf8(head).unwrap()
}

fn response(headers: &str, body: &[u8]) -> Vec<u8> {
    let mut response = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    response
}

/// Envía una petición y lee la respuesta hasta que el proxy cierra la conexión.
async fn exchange(proxy: &Proxy, head: &str, body: &[u8]) -> Vec<u8> {
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    client
        .write_all(format!("{head}Connection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    client.write_all(body).await.unwrap();
    let mut received = Vec::new();
    timeout(LIMIT, client.read_to_end(&mut received))
        .await
        .expect("el proxy no cerró la conexión")
        .unwrap();
    received
}

async fn get(proxy: &Proxy, origin: SocketAddr, path: &str) -> Vec<u8> {
    let head = format!("GET http://{origin}{path} HTTP/1.1\r\nHost: {origin}\r\n");
    exchange(proxy, &head, b"").await
}

async fn next(events: &mut broadcast::Receiver<CaptureEvent>) -> CaptureEvent {
    timeout(LIMIT, events.recv())
        .await
        .expect("no llegó el evento")
        .unwrap()
}

fn databases(directory: &Path) -> Vec<PathBuf> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "db"))
        .collect()
}

/// Abre la base de datos con otra conexión para ver lo que hay de verdad en SQLite.
fn sqlite(directory: &Path) -> rusqlite::Connection {
    let databases = databases(directory);
    assert_eq!(databases.len(), 1, "{databases:?}");
    rusqlite::Connection::open(&databases[0]).unwrap()
}

fn stored_bytes(directory: &Path) -> i64 {
    sqlite(directory)
        .query_row(
            "SELECT coalesce(sum(length(data)), 0) FROM body_block",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn exchange_is_captured_and_large_bodies_go_to_sqlite() {
    let directory = directory("large_bodies");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        ..CaptureConfig::default()
    })
    .await;
    let mut events = store.subscribe();
    let sent = pattern(200 * KB + 7);
    let served = pattern(1000 * KB + 13);
    let (addr, _origin) = origin(sent.len(), response("X-Origen: 1\r\n", &served)).await;

    let received = exchange(
        &proxy,
        &format!(
            "POST http://user:pass@{addr}/subir?a=1 HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n",
            sent.len()
        ),
        &sent,
    )
    .await;
    assert!(
        received.ends_with(&served),
        "el cliente no recibió el cuerpo intacto"
    );

    let CaptureEvent::Started(started) = next(&mut events).await else {
        panic!("el primer evento no es Started");
    };
    assert_eq!(started.state, ExchangeState::InProgress);
    assert_eq!(started.status, None);
    let CaptureEvent::Completed(summary) = next(&mut events).await else {
        panic!("el segundo evento no es Completed");
    };
    assert_eq!(summary.id, started.id);
    assert_eq!(summary.method, "POST");
    assert_eq!(summary.host, addr.to_string());
    assert_eq!(summary.path, "/subir?a=1");
    assert_eq!(summary.status, Some(200));
    assert_eq!(summary.protocol, Protocol::Http11);
    assert_eq!(summary.request_size, sent.len() as u64);
    assert_eq!(summary.response_size, served.len() as u64);
    assert_eq!(summary.state, ExchangeState::Completed);
    assert!(summary.duration_ms.is_some());
    assert_eq!(store.list_summaries(), std::slice::from_ref(&summary));

    let detail = store.get_detail(summary.id).unwrap();
    assert_eq!(detail.summary, summary);
    assert!(detail.response_headers.contains(&Header {
        name: "x-origen".into(),
        value: "1".into(),
    }));
    for (body, expected) in [
        (&detail.request_body, &sent),
        (&detail.response_body, &served),
    ] {
        assert_eq!(body.size(), expected.len() as u64);
        assert!(!body.is_truncated());
        assert!(!body.preview().is_empty() && body.preview().len() <= 4 * KB);
        assert!(expected.starts_with(body.preview()));
        assert_eq!(&body.read(0, usize::MAX).await.unwrap(), expected);
        // Un tramo que cruza el límite entre dos bloques.
        let range = 64 * KB - 5..64 * KB + 5;
        assert_eq!(
            body.read(range.start as u64, range.len()).await.unwrap(),
            expected[range]
        );
        assert!(
            body.read(expected.len() as u64, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    assert_eq!(
        stored_bytes(&directory),
        (sent.len() + served.len()) as i64,
        "los cuerpos no están completos en SQLite"
    );
    let mode: String = sqlite(&directory)
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
}

#[tokio::test]
async fn secrets_are_redacted_in_memory_events_and_sqlite() {
    let directory = directory("secrets");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        ..CaptureConfig::default()
    })
    .await;
    let mut events = store.subscribe();
    // El cuerpo supera 64 KB para que el intercambio llegue a SQLite.
    let served = response(
        "Set-Cookie: sid=s3creto-1\r\nSet-Cookie: otra=s3creto-2\r\n",
        &pattern(100 * KB),
    );
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let head = read_head(&mut stream).await;
        stream.write_all(&served).await.unwrap();
        head
    });

    let received = exchange(
        &proxy,
        &format!(
            "GET http://user:s3creto-3@{addr}/ HTTP/1.1\r\nHost: {addr}\r\n\
             Authorization: Bearer s3creto-4\r\nProxy-Authorization: Basic s3creto-5\r\n\
             Cookie: sid=s3creto-6\r\nX-Api-Key: s3creto-7\r\nApi-Key: s3creto-8\r\n\
             Accept: visible\r\n"
        ),
        b"",
    )
    .await;

    // La redacción es solo de la copia: el tráfico pasa intacto.
    let forwarded = origin.await.unwrap();
    for secret in ["s3creto-4", "s3creto-6", "s3creto-7", "s3creto-8"] {
        assert!(forwarded.contains(secret), "{forwarded}");
    }
    let received = String::from_utf8_lossy(&received);
    assert!(received.contains("s3creto-1") && received.contains("s3creto-2"));

    let started = next(&mut events).await;
    let completed = next(&mut events).await;
    let CaptureEvent::Completed(summary) = &completed else {
        panic!("{completed:?}");
    };
    let detail = store.get_detail(summary.id).unwrap();
    let header = |name: &str| Header {
        name: name.into(),
        value: REDACTED.into(),
    };
    for name in [
        "authorization",
        "proxy-authorization",
        "cookie",
        "x-api-key",
        "api-key",
    ] {
        assert!(detail.request_headers.contains(&header(name)), "{detail:?}");
    }
    assert_eq!(
        detail
            .response_headers
            .iter()
            .filter(|found| **found == header("set-cookie"))
            .count(),
        2
    );
    assert!(detail.request_headers.contains(&Header {
        name: "accept".into(),
        value: "visible".into(),
    }));
    let in_memory = format!("{started:?}{completed:?}{detail:?}");
    assert!(!in_memory.contains("s3creto"), "{in_memory}");

    // Leer el cuerpo garantiza que las escrituras anteriores ya están en los archivos.
    detail.response_body.read(0, usize::MAX).await.unwrap();
    assert_eq!(stored_bytes(&directory), 100 * KB as i64);
    for file in fs::read_dir(&directory).unwrap() {
        let path = file.unwrap().path();
        // SQLite no deja leer el índice `-shm` mientras está en uso; solo contiene números de página.
        if path
            .extension()
            .is_some_and(|extension| extension == "db-shm")
        {
            continue;
        }
        let bytes = fs::read(&path).unwrap();
        assert!(
            !bytes.windows(7).any(|window| window == b"s3creto"),
            "hay un secreto en {}",
            path.display()
        );
    }
}

#[tokio::test]
async fn redaction_can_be_disabled() {
    let (proxy, store) = start(CaptureConfig {
        directory: directory("no_redaction"),
        redact_secrets: false,
        ..CaptureConfig::default()
    })
    .await;
    let (addr, _origin) = origin(0, response("Set-Cookie: sid=1\r\n", b"ok")).await;
    get(&proxy, addr, "/").await;

    let id = store.list_summaries()[0].id;
    assert!(
        store
            .get_detail(id)
            .unwrap()
            .response_headers
            .contains(&Header {
                name: "set-cookie".into(),
                value: "sid=1".into(),
            })
    );
}

/// El límite es «más de 64 KB»: uno justo de 64 KB se queda en memoria.
#[tokio::test]
async fn small_bodies_stay_in_memory() {
    let directory = directory("small_bodies");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        ..CaptureConfig::default()
    })
    .await;
    let served = pattern(64 * KB);
    let (addr, _origin) = origin(0, response("", &served)).await;
    let mut events = store.subscribe();
    get(&proxy, addr, "/").await;
    next(&mut events).await;
    next(&mut events).await;

    let detail = store.get_detail(store.list_summaries()[0].id).unwrap();
    assert_eq!(
        detail.response_body.read(0, usize::MAX).await.unwrap(),
        served
    );
    assert_eq!(detail.response_body.preview(), served);
    assert_eq!(stored_bytes(&directory), 0);
}

#[tokio::test]
async fn bodies_over_the_limit_are_marked_as_truncated() {
    let (proxy, store) = start(CaptureConfig {
        directory: directory("truncated"),
        max_body_size: 100 * KB as u64,
        ..CaptureConfig::default()
    })
    .await;
    let served = pattern(300 * KB);
    let (addr, _origin) = origin(0, response("", &served)).await;
    let mut events = store.subscribe();
    let received = get(&proxy, addr, "/").await;
    assert!(
        received.ends_with(&served),
        "recortar la copia no es recortar el tráfico"
    );
    next(&mut events).await;
    next(&mut events).await;

    let body = store
        .get_detail(store.list_summaries()[0].id)
        .unwrap()
        .response_body;
    assert_eq!(body.size(), served.len() as u64);
    assert!(body.is_truncated());
    assert_eq!(body.read(0, usize::MAX).await.unwrap(), served[..100 * KB]);
}

/// Nadie lee los eventos y caben 3 entradas: el tráfico sigue y las antiguas salen también de SQLite.
#[tokio::test]
async fn old_entries_are_evicted_from_memory_and_sqlite() {
    let directory = directory("eviction");
    let (proxy, store) = start(CaptureConfig {
        directory: directory.clone(),
        max_entries: 3,
        max_disk_size: 0,
        ..CaptureConfig::default()
    })
    .await;
    let served = pattern(100 * KB);
    let (addr, _origin) = origin(0, response("", &served)).await;
    let mut events = store.subscribe();
    get(&proxy, addr, "/0").await;
    next(&mut events).await;
    next(&mut events).await;
    let first = store.get_detail(store.list_summaries()[0].id).unwrap();
    for n in 1..=5 {
        assert!(get(&proxy, addr, &format!("/{n}")).await.ends_with(&served));
        // El aviso de lo que se descarta llega con el del que lo expulsa.
        let ended =
            async { while !matches!(events.recv().await.unwrap(), CaptureEvent::Completed(_)) {} };
        timeout(Duration::from_secs(5), ended).await.unwrap();
    }
    assert_eq!(store.discarded().over_limit, 3);

    let summaries = store.list_summaries();
    let paths: Vec<_> = summaries.iter().map(|summary| &*summary.path).collect();
    assert_eq!(paths, ["/3", "/4", "/5"]);
    assert_eq!(store.get_detail(first.summary.id).map(|_| ()), None);
    // Quien conserve el detalle recibe un error, no un cuerpo vacío que parezca bueno.
    let error = first.response_body.read(0, usize::MAX).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    let last = store.get_detail(summaries[2].id).unwrap();
    assert_eq!(
        last.response_body.read(0, usize::MAX).await.unwrap(),
        served
    );
    assert_eq!(stored_bytes(&directory), 3 * served.len() as i64);

    store.clear();
    assert!(store.list_summaries().is_empty());
    assert!(last.response_body.read(0, usize::MAX).await.is_err());
    assert_eq!(stored_bytes(&directory), 0);
}

#[tokio::test]
async fn interrupted_exchanges_are_reported_as_failed() {
    let (proxy, store) = start(CaptureConfig {
        directory: directory("failed"),
        ..CaptureConfig::default()
    })
    .await;
    let mut events = store.subscribe();

    // Atado y sin escuchar: si solo se cerrara, el puerto podría acabar en el origen de otro test.
    let reserved = TcpSocket::new_v4().unwrap();
    reserved.bind(LOOPBACK.parse().unwrap()).unwrap();
    let closed = reserved.local_addr().unwrap();
    get(&proxy, closed, "/rechazada").await;
    next(&mut events).await;
    let CaptureEvent::Failed(summary) = next(&mut events).await else {
        panic!("una conexión rechazada no es un intercambio completo");
    };
    assert_eq!(summary.status, Some(502));

    // El origen corta el cuerpo a la mitad.
    let (addr, _origin) = origin(
        0,
        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 100\r\n\r\nmedio".to_vec(),
    )
    .await;
    get(&proxy, addr, "/cortada").await;
    next(&mut events).await;
    let CaptureEvent::Failed(summary) = next(&mut events).await else {
        panic!("una respuesta cortada no es un intercambio completo");
    };
    assert_eq!((summary.status, summary.response_size), (Some(200), 5));
    let body = store.get_detail(summary.id).unwrap().response_body;
    assert!(body.is_truncated(), "un cuerpo cortado no está completo");

    // El cliente se va antes de que el origen responda.
    let silent = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = silent.local_addr().unwrap();
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!("GET http://{addr}/abandonada HTTP/1.1\r\nHost: {addr}\r\n\r\n");
    client.write_all(request.as_bytes()).await.unwrap();
    next(&mut events).await;
    let _accepted = silent.accept().await.unwrap();
    drop(client);
    let CaptureEvent::Failed(summary) = next(&mut events).await else {
        panic!("una petición abandonada no es un intercambio completo");
    };
    assert_eq!(summary.status, None);
}

/// Un suscriptor que no lee pierde eventos y se entera; ni el proxy ni el store le esperan.
#[tokio::test]
async fn slow_subscribers_lag_without_blocking_traffic() {
    let (proxy, store) = start(CaptureConfig {
        directory: directory("slow_subscriber"),
        ..CaptureConfig::default()
    })
    .await;
    let mut events = store.subscribe();
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        loop {
            read_head(&mut stream).await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        }
    });

    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!("GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\n\r\n");
    timeout(Duration::from_secs(20), async {
        for _ in 0..1500 {
            client.write_all(request.as_bytes()).await.unwrap();
            read_head(&mut client).await;
            client.read_exact(&mut [0; 2]).await.unwrap();
        }
    })
    .await
    .expect("el tráfico se bloqueó");

    assert!(matches!(
        events.recv().await,
        Err(broadcast::error::RecvError::Lagged(_))
    ));
    assert_eq!(store.list_summaries().len(), 1500);
}

#[tokio::test]
async fn temporary_databases_do_not_accumulate() {
    let directory = directory("cleanup");
    fs::create_dir_all(&directory).unwrap();
    // Lo que deja un proceso que murió sin cerrar, y un archivo que no es nuestro.
    let abandoned = directory.join("portcraft-capture-0-0.db");
    let orphan = directory.join("portcraft-capture-0-1.db-wal");
    let foreign = directory.join("portcraft-capture-copia.db");
    fs::write(&abandoned, "restos").unwrap();
    fs::write(&orphan, "restos").unwrap();
    fs::write(&foreign, "ajeno").unwrap();
    let open = || {
        CaptureStore::open(CaptureConfig {
            directory: directory.clone(),
            ..CaptureConfig::default()
        })
    };

    let first = open().await.unwrap();
    assert!(!abandoned.exists() && !orphan.exists());
    // Una segunda instancia no puede borrar la base de datos que usa la primera.
    let second = open().await.unwrap();
    assert_eq!(databases(&directory).len(), 3);

    drop((first, second));
    timeout(LIMIT, async {
        while databases(&directory) != [foreign.clone()] {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("quedaron bases de datos temporales");
}

/// Arranca un proxy de una sola plaza y le envía una subida que no cabe en los búferes de red.
async fn start_upload(test: &str, origin: SocketAddr) -> (Proxy, CaptureStore, TcpStream) {
    let store = CaptureStore::open(CaptureConfig {
        directory: directory(test),
        ..CaptureConfig::default()
    })
    .await
    .unwrap();
    let config = ProxyConfig {
        max_connections: 1,
        response_timeout: Duration::from_millis(500),
        ..ProxyConfig::default()
    };
    let proxy = Proxy::start_with(LOOPBACK.parse().unwrap(), config, store.clone())
        .await
        .unwrap();
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let head = format!(
        "POST http://{origin}/ HTTP/1.1\r\nHost: {origin}\r\nContent-Length: 50000000\r\n\r\n"
    );
    client.write_all(head.as_bytes()).await.unwrap();
    (proxy, store, client)
}

/// Envía cuerpo sin parar mientras lee las cabeceras de la respuesta.
async fn upload_until_response(client: TcpStream) -> String {
    let (mut read, mut write) = client.into_split();
    let upload =
        tokio::spawn(async move { while write.write_all(&[b'x'; 64 * KB]).await.is_ok() {} });
    let mut head = Vec::new();
    timeout(LIMIT, async {
        while !head.ends_with(b"\r\n\r\n") {
            head.push(read.read_u8().await.unwrap());
        }
    })
    .await
    .expect("no llegó la respuesta");
    upload.abort();
    String::from_utf8(head).unwrap()
}

/// Con datos pendientes de escribir, abandonar la petición no basta para cerrar la conexión.
#[tokio::test]
async fn origin_that_stops_reading_an_upload_does_not_keep_the_exchange_open() {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (_proxy, store, client) = start_upload("stalled_upload", addr).await;
    let mut events = store.subscribe();
    let accepted = tokio::spawn(async move { listener.accept().await.unwrap() });

    let head = upload_until_response(client).await;
    assert!(head.starts_with("HTTP/1.1 504 "), "{head}");
    let summary = loop {
        match next(&mut events).await {
            CaptureEvent::Started(_) => {}
            CaptureEvent::Failed(summary) => break summary,
            event => panic!("{event:?}"),
        }
    };
    assert_eq!(summary.status, Some(504));
    let body = store.get_detail(summary.id).unwrap().request_body;
    assert!(body.size() > 0 && body.is_truncated());
    // El origen conserva su socket: el intercambio no acabó porque se fuera él.
    drop(accepted.await.unwrap());
}

/// El origen contesta sin leer la subida y el cliente se va: su plaza tiene que quedar libre.
#[tokio::test]
async fn early_response_does_not_hold_a_connection_slot() {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (proxy, store, client) = start_upload("early_response", addr).await;
    let mut events = store.subscribe();
    let origin = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_head(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 2\r\n\r\nno")
            .await
            .unwrap();
        stream
    });

    let head = upload_until_response(client).await;
    assert!(head.starts_with("HTTP/1.1 401 "), "{head}");
    let summary = loop {
        match next(&mut events).await {
            CaptureEvent::Started(_) => {}
            CaptureEvent::Completed(summary) | CaptureEvent::Failed(summary) => break summary,
            CaptureEvent::Discarded(ids) => panic!("{ids:?}"),
        }
    };
    let body = store.get_detail(summary.id).unwrap().request_body;
    assert!(body.is_truncated(), "la subida se quedó a medias");
    let next_client = exchange(&proxy, "GET /sin-origen HTTP/1.1\r\nHost: x\r\n", b"").await;
    assert!(next_client.starts_with(b"HTTP/1.1 400 "));
    drop(origin.await.unwrap());
}
