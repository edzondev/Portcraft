//! Cierre del hito 4.
//!
//! 1. Repetir un webhook deja una sola fila, la del replay. Lo que reciba el receptor no añade otra, ni
//!    escribe en disco, aunque llegue después de vaciar la captura o pase por más de un receptor.
//! 2. Lo que se tapa de un cuerpo lo deciden las cabeceras originales, también las que nombra
//!    `Connection`, aunque quien captura no las reciba.
//! 3. Lo que va a un receptor de webhooks se anota aunque no llegue la respuesta.
//! 4. El plazo de entrega de un webhook tiene un máximo.
//! 5. Los webhooks que esperan a entregarse comparten un límite de memoria.

use std::{
    fs, io, mem,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, CapturedBody, ExchangeId, ExchangeState,
    ExchangeSummary, Header, Proxy, ProxyConfig, REDACTED, ReplayBody, ReplayConfig, ReplayError,
    ReplayRequest, Replayed, WebhookConfig, WebhookReceiver, replay,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(10);
const LOOPBACK: &str = "127.0.0.1:0";
const JSON: &str = "Content-Type: application/json\r\n";
/// Lo que ya no cabe en memoria en una captura normal.
const LARGE: usize = 200 * 1024;

async fn within<T>(what: &str, action: impl Future<Output = T>) -> T {
    let result = timeout(LIMIT, action).await;
    result.unwrap_or_else(|_| panic!("no terminó: {what}"))
}

async fn store() -> CaptureStore {
    CaptureStore::open(CaptureConfig::default()).await.unwrap()
}

fn config() -> WebhookConfig {
    WebhookConfig {
        port: 0,
        ..WebhookConfig::default()
    }
}

/// Un webhook cuyo cuerpo ocupa `size` bytes.
fn webhook(path: &str, size: usize) -> Vec<u8> {
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: tienda.example\r\n{JSON}Connection: close\r\n\
         Content-Length: {size}\r\n\r\n"
    )
    .into_bytes();
    request.resize(request.len() + size, b'1');
    request
}

async fn connect(addr: SocketAddr, request: &[u8]) -> TcpStream {
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(request).await.unwrap();
    client
}

async fn read_all(mut client: TcpStream) -> String {
    let mut received = Vec::new();
    within("la respuesta", client.read_to_end(&mut received))
        .await
        .unwrap();
    String::from_utf8(received).unwrap()
}

async fn send(addr: SocketAddr, request: &[u8]) -> String {
    read_all(connect(addr, request).await).await
}

/// Lee las cabeceras de un mensaje y su cuerpo. Falla si no llega entero.
async fn read_message(stream: &mut TcpStream) -> io::Result<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(within("las cabeceras", stream.read_u8()).await?);
    }
    let head = String::from_utf8(head).unwrap().to_lowercase();
    let size = head.split("content-length: ").nth(1).unwrap();
    let size = size.lines().next().unwrap().parse().unwrap();
    within("el cuerpo", stream.read_exact(&mut vec![0; size])).await?;
    Ok(head)
}

async fn answer(stream: &mut TcpStream) {
    let response = b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    stream.write_all(response).await.unwrap();
}

/// Un destino que contesta a todo y dice las cabeceras de lo que recibe entero.
fn answering(listener: TcpListener) -> mpsc::UnboundedReceiver<String> {
    let (sender, received) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            if let Ok(head) = read_message(&mut stream).await {
                answer(&mut stream).await;
                let _ = sender.send(head);
            }
        }
    });
    received
}

fn forwarding_to(listener: &TcpListener) -> WebhookConfig {
    WebhookConfig {
        forward_to: Some(listener.local_addr().unwrap().to_string().parse().unwrap()),
        ..config()
    }
}

fn start_replay(
    store: &CaptureStore,
    request: ReplayRequest,
) -> (watch::Sender<()>, JoinHandle<Result<Replayed, ReplayError>>) {
    let (stop, stopping) = watch::channel(());
    let store = store.clone();
    let config = ReplayConfig::default();
    let sending = tokio::spawn(async move { replay(&store, &config, request, stopping).await });
    (stop, sending)
}

async fn repeat(store: &CaptureStore, request: ReplayRequest) -> ExchangeSummary {
    let (_running, sending) = start_replay(store, request);
    let replayed = within("el replay", sending).await.unwrap().unwrap();
    store.get_summary(replayed.exchange).unwrap()
}

async fn draft(store: &CaptureStore, id: ExchangeId) -> ReplayRequest {
    ReplayRequest::new(store, id).await.unwrap()
}

async fn until_idle(store: &CaptureStore) {
    within("los intercambios en curso", async {
        while store
            .list_summaries()
            .iter()
            .any(|row| row.state == ExchangeState::InProgress)
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

fn directory(test: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    let _ = fs::remove_dir_all(&directory);
    directory
}

/// Bytes de cuerpos que hay de verdad en SQLite.
fn stored_bytes(directory: &Path) -> i64 {
    let paths = fs::read_dir(directory).unwrap();
    let mut databases = paths
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "db"));
    let database = databases.next().unwrap();
    let sum = "SELECT coalesce(sum(length(data)), 0) FROM body_block";
    let connection = rusqlite::Connection::open(database).unwrap();
    connection.query_row(sum, [], |row| row.get(0)).unwrap()
}

#[tokio::test]
async fn a_replayed_webhook_is_a_single_row_linked_to_its_original() {
    let destination = TcpListener::bind(LOOPBACK).await.unwrap();
    let config = forwarding_to(&destination);
    let mut deliveries = answering(destination);
    for ip in [
        IpAddr::from(Ipv4Addr::LOCALHOST),
        Ipv6Addr::LOCALHOST.into(),
    ] {
        let store = store().await;
        let receiver = WebhookReceiver::start(config.clone(), store.clone())
            .await
            .unwrap();
        let addr = SocketAddr::from((ip, receiver.port()));
        send(addr, &webhook("/pagos", 4)).await;
        let original = store.list_summaries().remove(0);
        let sent = deliveries.recv().await.unwrap();

        // También si el usuario escribe otro nombre del receptor.
        let mut renamed = draft(&store, original.id).await;
        renamed.url = format!("http://localhost:{}/pagos", receiver.port());
        renamed.any_host = true;
        let mut expected = vec![original.id];
        for request in [draft(&store, original.id).await, renamed] {
            let row = repeat(&store, request).await;
            assert_eq!(row.replay_of, Some(original.id));
            assert!(row.webhook, "{row:?}");
            assert_eq!(
                (row.status, &row.state),
                (Some(202), &ExchangeState::Completed)
            );
            expected.push(row.id);

            // El destino recibe lo mismo que la primera vez: nada dice que es una repetición.
            let repeated = within("la entrega", deliveries.recv()).await.unwrap();
            let names = |head: &str| {
                let mut names: Vec<_> = head
                    .lines()
                    .map(|line| line.split(':').next().unwrap().to_owned())
                    .collect();
                names.sort();
                names
            };
            assert_eq!(names(&repeated), names(&sent), "{repeated}");
        }
        let rows: Vec<_> = store.list_summaries().iter().map(|row| row.id).collect();
        assert_eq!(rows, expected);

        // Un webhook que llega después es otro, con su fila.
        send(addr, &webhook("/otro", 4)).await;
        deliveries.recv().await.unwrap();
        let last = store.list_summaries().pop().unwrap();
        assert!(last.webhook && last.replay_of.is_none(), "{last:?}");
        assert_eq!(store.list_summaries().len(), expected.len() + 1);
        receiver.shutdown().await.unwrap();
    }
}

/// El receptor está ocupado cuando llega la repetición, y la atiende con la captura ya vacía.
#[tokio::test]
async fn a_replay_waiting_for_the_receiver_leaves_no_trace_after_clearing() {
    for (size, stopped) in [(4, false), (LARGE, false), (4, true), (LARGE, true)] {
        let directory = directory(&format!("cleared_webhook_{size}_{stopped}"));
        let capture = CaptureConfig {
            directory: directory.clone(),
            ..CaptureConfig::default()
        };
        let store = CaptureStore::open(capture).await.unwrap();
        let destination = TcpListener::bind(LOOPBACK).await.unwrap();
        let config = WebhookConfig {
            max_connections: 1,
            ..forwarding_to(&destination)
        };
        let mut deliveries = answering(destination);
        let receiver = WebhookReceiver::start(config, store.clone()).await.unwrap();
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, receiver.port()));
        send(addr, &webhook("/pagos", size)).await;
        deliveries.recv().await.unwrap();
        let original = store.list_summaries().remove(0).id;

        // La única conexión, ocupada. No llega a ser una petición: no tiene fila.
        let busy = connect(addr, b"POST / HTTP/1.1\r\n").await;
        sleep(Duration::from_millis(100)).await;
        let (stop, sending) = start_replay(&store, draft(&store, original).await);
        within("la fila del replay", async {
            while store.list_summaries().len() < 2 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        // Tiempo de sobra para conectar y enviarlo entero: espera en la cola del receptor.
        sleep(Duration::from_millis(300)).await;
        let mut events = store.subscribe();
        store.clear();
        assert_eq!(store.list_summaries(), []);

        if stopped {
            // Su conexión ya no existe cuando el receptor la atiende.
            drop(stop);
            within("el replay", sending).await.unwrap().unwrap();
            drop(busy);
        } else {
            drop(busy);
            within("el replay", sending).await.unwrap().unwrap();
            within("la entrega", deliveries.recv()).await.unwrap();
        }
        // Hay un solo hueco: cuando se atienda a este, la repetición habrá terminado del todo. No llega
        // a tener cuerpo, así que tampoco escribe nada.
        send(
            addr,
            b"GET /nuevo HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(stored_bytes(&directory), 0, "{size}, {stopped}");
        if stopped && size < LARGE {
            // Lo que ya se había enviado entero se entrega igual.
            within("la entrega", deliveries.recv()).await.unwrap();
        }
        send(addr, &webhook("/nuevo", size)).await;
        until_idle(&store).await;
        let rows = store.list_summaries();
        let paths: Vec<_> = rows.iter().map(|row| row.path.as_str()).collect();
        assert_eq!(paths, ["/nuevo", "/nuevo"], "{size}, {stopped}");
        for row in &rows {
            assert!(row.webhook && row.replay_of.is_none(), "{row:?}");
        }

        // Quien mira los eventos tampoco ha sabido del que ya no estaba.
        while let Ok(event) = events.try_recv() {
            if let CaptureEvent::Started(row) = event {
                assert_eq!(row.path, "/nuevo", "{size}, {stopped}");
            }
        }
        receiver.shutdown().await.unwrap();
    }
}

/// Sin vaciar la captura tampoco: lo que complete el usuario va en el cuerpo.
#[tokio::test]
async fn a_large_replayed_webhook_is_not_written_to_disk() {
    let directory = directory("large_webhook");
    let capture = CaptureConfig {
        directory: directory.clone(),
        ..CaptureConfig::default()
    };
    let store = CaptureStore::open(capture).await.unwrap();
    let receiver = WebhookReceiver::start(config(), store.clone())
        .await
        .unwrap();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, receiver.port()));
    send(addr, &webhook("/pagos", LARGE)).await;
    let original = store.list_summaries().remove(0).id;
    let before = store.get_detail(original).unwrap().request_body;
    // Leerlo obliga a SQLite a terminar de escribirlo.
    assert_eq!(before.read(0, usize::MAX).await.unwrap().len(), LARGE);
    assert_eq!(stored_bytes(&directory), LARGE as i64);

    let row = repeat(&store, draft(&store, original).await).await;
    let sent = store.get_detail(row.id).unwrap().request_body;
    assert_eq!(sent.read(0, usize::MAX).await.unwrap().len(), LARGE);
    before.read(0, usize::MAX).await.unwrap();
    assert_eq!(stored_bytes(&directory), LARGE as i64);
}

/// Al otro lado no llega, pero la captura la necesita para saber qué tapar.
#[tokio::test]
async fn headers_named_by_connection_still_decide_what_is_hidden() {
    let body = r#"{"token":"s3cr3t"}"#;
    let message = format!(
        "Connection: close, Content-Type\r\n{JSON}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = origin.local_addr().unwrap();
    let store = store().await;
    let proxy = Proxy::start_with(
        LOOPBACK.parse().unwrap(),
        ProxyConfig::default(),
        store.clone(),
    )
    .await
    .unwrap();
    let request = format!("POST http://{addr}/ HTTP/1.1\r\nHost: a\r\n{message}");
    let client = connect(proxy.local_addr(), request.as_bytes()).await;
    let (mut stream, _) = within("la petición", origin.accept()).await.unwrap();
    let received = read_message(&mut stream).await.unwrap();
    assert!(!received.contains("content-type"), "{received}");
    let response = format!("HTTP/1.1 200 OK\r\n{message}");
    stream.write_all(response.as_bytes()).await.unwrap();
    let answered = read_all(client).await;
    assert!(answered.ends_with(body), "{answered}");
    assert!(
        !answered.to_lowercase().contains("content-type"),
        "{answered}"
    );

    until_idle(&store).await;
    let detail = store.get_detail(store.list_summaries()[0].id).unwrap();
    for captured in [detail.request_body, detail.response_body] {
        let captured = String::from_utf8(captured.preview().to_vec()).unwrap();
        assert_eq!(captured, r#"{"token":"******"}"#);
    }
    proxy.shutdown().await.unwrap();
}

fn text(body: &CapturedBody) -> &str {
    str::from_utf8(body.preview()).unwrap()
}

/// Lo que se completa se tapa como lo que había, aunque la repetición no lleve ya la cabecera que decía
/// qué era. También al repetir la repetición, que nunca la tuvo.
#[tokio::test]
async fn a_completed_value_is_hidden_again_without_its_content_type() {
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = origin.local_addr().unwrap();
    let store = store().await;
    let proxy = Proxy::start_with(
        LOOPBACK.parse().unwrap(),
        ProxyConfig::default(),
        store.clone(),
    )
    .await
    .unwrap();
    for (content_type, before, after) in [
        ("application/json", r#"{"token":""#, r#""}"#),
        ("application/x-www-form-urlencoded", "a=1&token=", "&b=2"),
    ] {
        store.clear();
        let body = format!("{before}s3cr3t{after}");
        let request = format!(
            "POST http://{addr}/ HTTP/1.1\r\nHost: a\r\nConnection: close, Content-Type\r\n\
             Content-Type: {content_type}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let client = connect(proxy.local_addr(), request.as_bytes()).await;
        let (mut stream, _) = within("la petición", origin.accept()).await.unwrap();
        read_message(&mut stream).await.unwrap();
        answer(&mut stream).await;
        read_all(client).await;
        until_idle(&store).await;

        let mut id = store.list_summaries()[0].id;
        for _ in 0..2 {
            let mut request = draft(&store, id).await;
            let ReplayBody::Text(marked) = &request.body else {
                panic!("{:?}", request.body);
            };
            assert_eq!(*marked, format!("{before}{REDACTED}{after}"));
            request.body = ReplayBody::Text(format!("{before}nu3v0{after}"));
            let (_running, sending) = start_replay(&store, request);
            let (mut stream, _) = within("el replay", origin.accept()).await.unwrap();
            let received = read_message(&mut stream).await.unwrap();
            assert!(!received.contains("content-type"), "{received}");
            answer(&mut stream).await;
            id = within("el replay", sending)
                .await
                .unwrap()
                .unwrap()
                .exchange;
            let sent = store.get_detail(id).unwrap().request_body;
            assert_eq!(text(&sent), format!("{before}*****{after}"));
        }
    }
    proxy.shutdown().await.unwrap();
}

/// El tipo lo puede poner el usuario al editarla, y no llegar tampoco al origen.
#[tokio::test]
async fn an_edited_body_is_hidden_by_the_type_it_was_given() {
    let origin = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = origin.local_addr().unwrap();
    let store = store().await;
    let proxy = Proxy::start_with(
        LOOPBACK.parse().unwrap(),
        ProxyConfig::default(),
        store.clone(),
    )
    .await
    .unwrap();
    let mut received = answering(origin);
    let request = format!(
        "POST http://{addr}/ HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\
         Content-Type: text/plain\r\nContent-Length: 4\r\n\r\nhola"
    );
    send(proxy.local_addr(), request.as_bytes()).await;
    received.recv().await.unwrap();
    until_idle(&store).await;

    let mut edited = draft(&store, store.list_summaries()[0].id).await;
    edited
        .headers
        .retain(|header| header.name != "content-type");
    for (name, value) in [
        ("Content-Type", "application/json"),
        ("Connection", "Content-Type"),
    ] {
        edited.headers.push(Header {
            name: name.to_owned(),
            value: value.to_owned(),
        });
    }
    edited.body = ReplayBody::Text(r#"{"token":"nuevo"}"#.to_owned());
    // La segunda vez no dice su tipo: es el de la primera.
    for _ in 0..2 {
        let row = repeat(&store, edited).await;
        let head = within("la petición", received.recv()).await.unwrap();
        assert!(!head.contains("content-type"), "{head}");
        let sent = store.get_detail(row.id).unwrap().request_body;
        assert_eq!(text(&sent), r#"{"token":"*****"}"#);

        edited = draft(&store, row.id).await;
        let ReplayBody::Text(marked) = &edited.body else {
            panic!("{:?}", edited.body);
        };
        assert_eq!(*marked, format!(r#"{{"token":"{REDACTED}"}}"#));
        assert!(matches!(edited.check(), Err(ReplayError::Incomplete(_))));
        edited.body = ReplayBody::Text(r#"{"token":"nuevo"}"#.to_owned());
    }
    proxy.shutdown().await.unwrap();
}

/// La repetición llega sin que el receptor le quite los parámetros a su tipo.
#[tokio::test]
async fn a_replayed_webhook_keeps_its_body_despite_the_commas_in_its_type() {
    let store = store().await;
    let receiver = WebhookReceiver::start(config(), store.clone())
        .await
        .unwrap();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, receiver.port()));
    for (content_type, before, after) in [
        (
            r#"application/x-www-form-urlencoded; note="a, application/json, b""#,
            "id=7&token=",
            "",
        ),
        (
            r#"application/vnd.x+json; note="a, application/x-www-form-urlencoded""#,
            r#"{"id":7,"token":""#,
            r#""}"#,
        ),
    ] {
        store.clear();
        let body = format!("{before}s3cr3t{after}");
        let request = format!(
            "POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\nContent-Type: {content_type}\r\n\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        send(addr, request.as_bytes()).await;
        until_idle(&store).await;
        let mut request = draft(&store, store.list_summaries()[0].id).await;
        request.body = ReplayBody::Text(format!("{before}nu3v0{after}"));
        let row = repeat(&store, request).await;
        assert_eq!(row.status, Some(200));
        let sent = store.get_detail(row.id).unwrap().request_body;
        assert_eq!(text(&sent), format!("{before}*****{after}"));
        assert!(!sent.is_truncated());
    }
    receiver.shutdown().await.unwrap();
}

/// La única fila de una repetición es la de quien la envía, que no ve las cabeceras que el receptor quita
/// de la respuesta del destino. Con dos receptores seguidos, el primero tampoco las ve.
#[tokio::test]
async fn the_answer_to_a_replayed_webhook_is_hidden_by_its_original_headers() {
    let destination = TcpListener::bind(LOOPBACK).await.unwrap();
    let last = forwarding_to(&destination);
    let (answers, mut next) = mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = destination.accept().await {
            read_message(&mut stream).await.unwrap();
            let response = next.recv().await.unwrap();
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let json = r#"{"token":"s3cr3t"}"#;
    let hidden = r#"{"token":"******"}"#;
    // Las comillas sueltas de un evento no pueden destapar el siguiente.
    let events = format!("data: 5\" \n\ndata: {json}\n\n");
    let cases = [
        ("Content-Type: application/json", json, hidden.to_owned()),
        // Lo que va entre comillas no es otro tipo.
        (
            r#"Content-Type: application/json; note="a, text/event-stream, \" b""#,
            json,
            hidden.to_owned(),
        ),
        (
            "Content-Type: text/event-stream",
            &events,
            events.replace(json, hidden),
        ),
        // No se puede leer, o no se sabe cómo: no se guarda.
        (
            "Content-Type: application/json, text/event-stream",
            json,
            String::new(),
        ),
        (
            "Content-Type: application/json\r\nContent-Encoding: x",
            json,
            String::new(),
        ),
    ];
    for chained in [false, true] {
        let store = store().await;
        let mut receiver = WebhookReceiver::start(last.clone(), store.clone())
            .await
            .unwrap();
        let mut others = Vec::new();
        if chained {
            let config = WebhookConfig {
                forward_to: Some(format!("127.0.0.1:{}", receiver.port()).parse().unwrap()),
                ..config()
            };
            let first = WebhookReceiver::start(config, store.clone()).await.unwrap();
            others.push(mem::replace(&mut receiver, first));
        }
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, receiver.port()));
        for (headers, body, expected) in &cases {
            store.clear();
            let response = format!(
                "HTTP/1.1 200 OK\r\nConnection: close, Content-Type, Content-Encoding\r\n{headers}\r\n\
                 Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            answers.send(response.clone()).unwrap();
            let received = send(addr, &webhook("/pagos", 4)).await;
            assert!(received.ends_with(body), "{received}");
            until_idle(&store).await;
            let originals = store.list_summaries();
            assert_eq!(originals.len(), if chained { 2 } else { 1 });

            answers.send(response).unwrap();
            let replayed = repeat(&store, draft(&store, originals[0].id).await).await;
            assert_eq!(store.list_summaries().len(), originals.len() + 1);
            for row in originals.iter().chain([&replayed]) {
                let detail = store.get_detail(row.id).unwrap();
                assert_eq!(text(&detail.response_body), expected, "{headers}: {row:?}");
                assert_eq!(detail.response_body.size(), body.len() as u64);
                assert_eq!(row.stream, originals[0].stream);
                assert_eq!(row.state, ExchangeState::Completed);
            }
            // La captura enseña lo que recibió, sin las que no le llegan.
            let headers = store.get_detail(replayed.id).unwrap().response_headers;
            assert!(headers.iter().all(|header| header.name != "content-type"));
        }
        receiver.shutdown().await.unwrap();
        for other in others {
            other.shutdown().await.unwrap();
        }
    }
}

/// Un receptor puede entregar a otro de la misma captura: también sabe que es una repetición.
#[tokio::test]
async fn a_replay_through_two_receivers_is_a_single_row_and_stays_in_memory() {
    let directory = directory("chained_receivers");
    let capture = CaptureConfig {
        directory: directory.clone(),
        ..CaptureConfig::default()
    };
    let store = CaptureStore::open(capture).await.unwrap();
    let destination = TcpListener::bind(LOOPBACK).await.unwrap();
    let last_config = forwarding_to(&destination);
    let mut deliveries = answering(destination);
    let last = WebhookReceiver::start(last_config, store.clone())
        .await
        .unwrap();
    let first_config = WebhookConfig {
        forward_to: Some(format!("127.0.0.1:{}", last.port()).parse().unwrap()),
        ..config()
    };
    let first = WebhookReceiver::start(first_config, store.clone())
        .await
        .unwrap();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, first.port()));
    send(addr, &webhook("/pagos", LARGE)).await;
    deliveries.recv().await.unwrap();
    until_idle(&store).await;
    // Lo que envía un cliente sí consta en los dos.
    let originals = store.list_summaries();
    assert_eq!(originals.len(), 2);
    let flush = async || {
        for row in &originals {
            let body = store.get_detail(row.id).unwrap().request_body;
            assert_eq!(body.read(0, usize::MAX).await.unwrap().len(), LARGE);
        }
    };
    flush().await;
    let before = stored_bytes(&directory);
    assert_eq!(before, 2 * LARGE as i64);

    let row = repeat(&store, draft(&store, originals[0].id).await).await;
    within("la entrega", deliveries.recv()).await.unwrap();
    assert_eq!((row.status, row.webhook), (Some(202), true));
    until_idle(&store).await;
    let rows: Vec<_> = store.list_summaries().iter().map(|row| row.id).collect();
    assert_eq!(rows, [originals[0].id, originals[1].id, row.id]);
    flush().await;
    assert_eq!(stored_bytes(&directory), before);
    first.shutdown().await.unwrap();
    last.shutdown().await.unwrap();
}

/// Ni la respuesta ni una conexión nueva hacen falta para saber que va al receptor.
#[tokio::test]
async fn what_goes_to_a_receiver_is_known_without_a_response() {
    let store = store().await;
    let proxy = Proxy::start_with(
        LOOPBACK.parse().unwrap(),
        ProxyConfig::default(),
        store.clone(),
    )
    .await
    .unwrap();
    let destination = TcpListener::bind(LOOPBACK).await.unwrap();
    let receiver = WebhookReceiver::start(forwarding_to(&destination), store.clone())
        .await
        .unwrap();
    let port = receiver.port();
    let request = format!(
        "POST http://127.0.0.1:{port}/pagos HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 4\r\n\r\n1111"
    );
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();

    // La primera recibe respuesta. La segunda aprovecha la conexión, y su cliente se va antes.
    client.write_all(request.as_bytes()).await.unwrap();
    let (mut stream, _) = within("la entrega", destination.accept()).await.unwrap();
    read_message(&mut stream).await.unwrap();
    answer(&mut stream).await;
    read_message(&mut client).await.unwrap();
    client.write_all(request.as_bytes()).await.unwrap();
    let (mut unanswered, _) = within("la entrega", destination.accept()).await.unwrap();
    read_message(&mut unanswered).await.unwrap();
    drop(client);
    within("la segunda", async {
        while !store
            .list_summaries()
            .iter()
            .any(|row| matches!(row.state, ExchangeState::Failed(_)))
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    drop(unanswered);
    until_idle(&store).await;
    receiver.shutdown().await.unwrap();

    let rows = store.list_summaries();
    let seen: Vec<_> = rows.iter().map(|row| row.webhook).collect();
    assert_eq!(seen, [false, true, false, true]);
    for row in rows {
        let (_running, sending) = start_replay(&store, draft(&store, row.id).await);
        let sent = within("el replay", sending).await.unwrap();
        assert_eq!(sent.err(), Some(ReplayError::ReceiverOff(port)), "{row:?}");
    }
    proxy.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_endless_forward_timeout_is_rejected() {
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    let start = async |forward_timeout| {
        let config = WebhookConfig {
            forward_timeout,
            ..config()
        };
        WebhookReceiver::start(config, store().await).await
    };
    for limit in [DAY + Duration::from_nanos(1), Duration::MAX] {
        let error = start(limit).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("forward_timeout"), "{error}");
    }
    start(DAY).await.unwrap().shutdown().await.unwrap();
}

/// Los que caben se entregan enteros, aunque a otros no se los pueda aceptar.
#[tokio::test]
async fn webhooks_waiting_to_be_delivered_share_a_memory_limit() {
    const SIZE: usize = 1000;
    let destination = TcpListener::bind(LOOPBACK).await.unwrap();
    let store = store().await;
    let config = WebhookConfig {
        max_body_size: SIZE as u64,
        max_memory: 2 * SIZE,
        ..forwarding_to(&destination)
    };
    let receiver = WebhookReceiver::start(config, store.clone()).await.unwrap();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, receiver.port()));
    // Contesta enseguida a los pequeños. Los demás esperan a que lo haga el test.
    let (sender, mut large) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = destination.accept().await {
            let head = read_message(&mut stream).await.unwrap();
            if head.contains("content-length: 3\r\n") {
                answer(&mut stream).await;
            } else {
                sender.send(stream).unwrap();
            }
        }
    });

    // Dos a los que les falta el último byte: solo queda sitio para eso.
    let whole = webhook("/lento", SIZE);
    let (start, end) = whole.split_at(whole.len() - 1);
    let mut slow = vec![connect(addr, start).await, connect(addr, start).await];
    within("el límite", async {
        // Hasta que lleguen los otros dos, este cabe.
        while !send(addr, &webhook("/lleno", 3))
            .await
            .starts_with("HTTP/1.1 503 ")
        {}
    })
    .await;
    let rejected = store.list_summaries().pop().unwrap();
    assert_eq!(
        (rejected.path.as_str(), rejected.status),
        ("/lleno", Some(503))
    );
    for client in &mut slow {
        client.write_all(end).await.unwrap();
    }

    // Entregados, dejan su sitio a otros, aunque el destino no haya contestado todavía.
    let mut waiting = Vec::new();
    for _ in 0..2 {
        waiting.push(within("la entrega", large.recv()).await.unwrap());
    }
    for _ in 0..4 {
        slow.push(connect(addr, &whole).await);
        waiting.push(within("la entrega", large.recv()).await.unwrap());
    }
    for mut stream in waiting {
        answer(&mut stream).await;
    }
    for client in slow {
        let response = read_all(client).await;
        assert!(response.starts_with("HTTP/1.1 202 "), "{response}");
    }

    // Lo que no cabe ni aunque esté solo sigue siendo un 413.
    let response = send(addr, &webhook("/enorme", SIZE + 1)).await;
    assert!(response.starts_with("HTTP/1.1 413 "), "{response}");
    receiver.shutdown().await.unwrap();
}
