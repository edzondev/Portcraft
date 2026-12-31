//! Contrato del receptor de webhooks.
//!
//! 1. Escucha solo en `127.0.0.1` y `::1`, en el mismo puerto. Si otro programa lo usa, lo dice.
//! 2. Responde 200 a cada webhook, y para entonces ya está en la captura, con los secretos tapados.
//! 3. Rechaza con 405, 415 y 413 lo que no es un webhook o no cabe, y también se ve en la captura.
//!
//! El resto son casos límite: peticiones a la vez, clientes que se paran o se van y el cierre.

use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, ExchangeDetail, ExchangeState, ExchangeSummary,
    REDACTED, Scheme, WebhookConfig, WebhookReceiver,
};
use socket2::{Domain, Socket, Type};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::broadcast,
    task::JoinSet,
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(10);
const JSON: &str = "Content-Type: application/json\r\n";

/// Con un puerto libre cualquiera.
fn config() -> WebhookConfig {
    WebhookConfig {
        port: 0,
        ..WebhookConfig::default()
    }
}

async fn start(config: WebhookConfig) -> (WebhookReceiver, CaptureStore) {
    let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
    let receiver = WebhookReceiver::start(config, store.clone()).await.unwrap();
    (receiver, store)
}

fn v4(receiver: &WebhookReceiver) -> SocketAddr {
    (Ipv4Addr::LOCALHOST, receiver.port()).into()
}

fn v6(receiver: &WebhookReceiver) -> SocketAddr {
    (Ipv6Addr::LOCALHOST, receiver.port()).into()
}

async fn read_all(client: &mut TcpStream) -> String {
    let mut received = Vec::new();
    timeout(LIMIT, client.read_to_end(&mut received))
        .await
        .expect("el receptor no cerró la conexión")
        .unwrap();
    String::from_utf8(received).unwrap()
}

/// Envía `request` tal cual y lee hasta que el receptor cierra la conexión.
async fn send(addr: SocketAddr, request: &[u8]) -> String {
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(request).await.unwrap();
    read_all(&mut client).await
}

fn request(method: &str, path: &str, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: hooks.example\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    request
}

fn chunked(body: &[u8]) -> Vec<u8> {
    let mut request = format!(
        "POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n{JSON}Transfer-Encoding: chunked\r\n\r\n"
    )
    .into_bytes();
    for chunk in body.chunks(1000) {
        request.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        request.extend_from_slice(chunk);
        request.extend_from_slice(b"\r\n");
    }
    request.extend_from_slice(b"0\r\n\r\n");
    request
}

fn status(response: &str) -> u16 {
    response
        .split(' ')
        .nth(1)
        .and_then(|status| status.parse().ok())
        .unwrap_or_else(|| panic!("no es una respuesta: {response:?}"))
}

/// Espera a que termine el siguiente intercambio.
async fn ended(events: &mut broadcast::Receiver<CaptureEvent>) -> ExchangeSummary {
    loop {
        let event = timeout(LIMIT, events.recv()).await.expect("no terminó");
        if let CaptureEvent::Completed(summary) | CaptureEvent::Failed(summary) = event.unwrap() {
            return summary;
        }
    }
}

fn header<'a>(detail: &'a ExchangeDetail, name: &str) -> &'a str {
    let found = |header: &&proxy_core::Header| header.name == name;
    &detail.request_headers.iter().find(found).unwrap().value
}

#[tokio::test]
async fn listens_only_on_both_loopback_addresses() {
    let (receiver, _) = start(config()).await;
    assert_ne!(receiver.port(), 0);
    assert_eq!(receiver.local_addrs(), [v4(&receiver), v6(&receiver)]);
}

#[tokio::test]
async fn answers_200_and_captures_with_secrets_hidden() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    for addr in [v4(&receiver), v6(&receiver)] {
        let body = br#"{"event":"paid","token":"s3cr3t"}"#;
        let headers = format!(
            "{JSON}Authorization: Bearer s3cr3t\r\nX-Gitlab-Token: s3cr3t\r\n\
             X-Telegram-Bot-Api-Secret-Token: s3cr3t\r\nX-Event: push\r\n"
        );
        let received = send(
            addr,
            &request("POST", "/hook?id=7&token=s3cr3t", &headers, body),
        )
        .await;
        assert_eq!(status(&received), 200, "{received}");

        let summary = ended(&mut events).await;
        assert!(summary.webhook);
        assert_eq!(summary.state, ExchangeState::Completed);
        assert_eq!(summary.method, "POST");
        assert_eq!(summary.scheme, Scheme::Http);
        // Donde se recibió, no lo que diga la petición: es a donde iría una repetición.
        assert_eq!(summary.host, addr.to_string());
        assert_eq!(summary.path, format!("/hook?id=7&token={REDACTED}"));
        assert_eq!(summary.status, Some(200));
        assert_eq!(summary.request_size, body.len() as u64);
        assert_eq!(summary.replay_of, None);

        let detail = store.get_detail(summary.id).unwrap();
        assert_eq!(header(&detail, "host"), "hooks.example");
        assert_eq!(header(&detail, "x-event"), "push");
        assert_eq!(
            detail.request_body.preview(),
            br#"{"event":"paid","token":"******"}"#
        );
        assert!(!detail.request_body.is_truncated());
        assert!(!format!("{detail:?}").contains("s3cr3t"), "{detail:?}");
    }
}

/// El remitente puede enviar el siguiente en cuanto recibe el 200, y quien mire la captura en ese
/// momento tiene que ver el cuerpo.
#[tokio::test]
async fn the_body_is_captured_before_answering_and_the_connection_is_reused() {
    let (receiver, store) = start(config()).await;
    let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
    for body in ["[1]", "[22]", "[333]"] {
        let request = format!(
            "POST / HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: {}\r\n\r\n{body}",
            body.len()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let byte = timeout(LIMIT, client.read_u8()).await.unwrap().unwrap();
            head.push(byte);
        }
        assert_eq!(status(&String::from_utf8(head).unwrap()), 200);
        let last = store.list_summaries().pop().unwrap();
        let detail = store.get_detail(last.id).unwrap();
        assert_eq!(detail.request_body.preview(), body.as_bytes());
    }
    assert_eq!(store.list_summaries().len(), 3);
}

#[tokio::test]
async fn only_post_with_json_or_a_form() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let form = "Content-Type: application/x-www-form-urlencoded\r\n";
    let text = "Content-Type: text/plain\r\n";
    for (method, headers, expected) in [
        ("POST", JSON, 200),
        ("POST", form, 200),
        (
            "POST",
            "content-type: Application/JSON; charset=utf-8\r\n",
            200,
        ),
        (
            "POST",
            "Content-Type: application/cloudevents+json\r\n",
            200,
        ),
        ("GET", JSON, 405),
        ("PUT", JSON, 405),
        ("DELETE", "", 405),
        ("OPTIONS", "", 405),
        ("BREW", JSON, 405),
        ("POST", "", 415),
        ("POST", text, 415),
        ("POST", "Content-Type: text/event-stream\r\n", 415),
        ("POST", "Content-Type:\r\n", 415),
        ("POST", "Content-Type: \u{ff}json/\r\n", 415),
        // No se sabría cuál de los dos es, ni por tanto qué tapar.
        ("POST", &format!("{JSON}{form}"), 415),
        ("POST", &format!("{JSON}{JSON}"), 415),
        ("POST", "Content-Type: application/json, text/html\r\n", 415),
        ("POST", "Content-Type: application/notjson\r\n", 415),
        (
            "POST",
            "Content-Type: text/plain; note=\"a, application/json, b\"\r\n",
            415,
        ),
        // Aquí las comas son del parámetro.
        (
            "POST",
            "Content-Type: application/json; note=\"a, text/plain; b\"\r\n",
            200,
        ),
    ] {
        let received = send(v4(&receiver), &request(method, "/", headers, b"{}")).await;
        assert_eq!(status(&received), expected, "{method} {headers}");
        let allows_post = received.to_lowercase().contains("\r\nallow: post\r\n");
        assert_eq!(allows_post, expected == 405, "{received}");

        let summary = ended(&mut events).await;
        assert_eq!(summary.status, Some(expected), "{method} {headers}");
        assert_eq!(summary.state, ExchangeState::Completed);
        // Lo rechazado no se lee, y la captura no lo da por completo.
        let body = store.get_detail(summary.id).unwrap().request_body;
        assert_eq!(body.is_truncated(), expected != 200, "{method} {headers}");
        assert_eq!(body.size(), if expected == 200 { 2 } else { 0 });
    }
}

/// Una respuesta a un `HEAD` no lleva cuerpo, y eso no es un fallo.
#[tokio::test]
async fn a_rejected_head_is_a_complete_exchange() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let received = send(v4(&receiver), &request("HEAD", "/", "", b"")).await;
    assert_eq!(status(&received), 405);
    assert!(received.ends_with("\r\n\r\n"), "{received}");
    let summary = ended(&mut events).await;
    assert_eq!(summary.state, ExchangeState::Completed);
    let body = store.get_detail(summary.id).unwrap().request_body;
    assert!(!body.is_truncated());
}

/// Los secretos de un cuerpo comprimido no se pueden tapar: no se guarda.
#[tokio::test]
async fn a_compressed_body_is_accepted_but_not_kept() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let headers = format!("{JSON}Content-Encoding: gzip\r\n");
    let received = send(v4(&receiver), &request("POST", "/", &headers, b"s3cr3t")).await;
    assert_eq!(status(&received), 200);
    let id = ended(&mut events).await.id;
    let body = store.get_detail(id).unwrap().request_body;
    assert_eq!((body.size(), body.preview()), (6, &b""[..]));
    assert!(body.is_truncated());
}

/// Un nombre con escapes es el mismo nombre, también si la red lo parte y el cuerpo va a SQLite.
#[tokio::test]
async fn escaped_field_names_are_still_secret() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    for padding in [0, 200_000] {
        let start = r#"{"to\u00"#;
        let end = format!(
            r#"6ben":"s3cr3t","n":"{}","to\u006ben":"s3cr3t"}}"#,
            "x".repeat(padding)
        );
        let head = format!(
            "POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n{JSON}Content-Length: {}\r\n\r\n",
            start.len() + end.len()
        );
        let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
        client.set_nodelay(true).unwrap();
        client.write_all((head + start).as_bytes()).await.unwrap();
        sleep(Duration::from_millis(50)).await;
        client.write_all(end.as_bytes()).await.unwrap();
        assert_eq!(status(&read_all(&mut client).await), 200);

        let id = ended(&mut events).await.id;
        let body = store.get_detail(id).unwrap().request_body;
        let expected = format!("{start}{end}").replace("s3cr3t", "******");
        assert!(expected.as_bytes().starts_with(body.preview()));
        assert!(body.preview().starts_with(br#"{"to\u006ben":"******""#));
        assert!(body.read(0, usize::MAX).await.unwrap() == expected.as_bytes());
    }
}

/// Las dos claves son la misma, y también la copia en SQLite tiene que taparlas.
#[tokio::test]
async fn a_long_name_is_secret_however_it_is_written() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    for letter in ["a", "\\u0061"] {
        for padding in [0, 200_000] {
            let field = format!(r#""{}Password":"s3cr3t""#, letter.repeat(128));
            let body = format!(r#"{{{field},"n":"{}",{field}}}"#, "x".repeat(padding));
            let sent = request("POST", "/", JSON, body.as_bytes());
            // En mitad del primer escape: `{"\u0`.
            let (first, rest) = sent.split_at(sent.len() - body.len() + 5);
            let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
            client.set_nodelay(true).unwrap();
            client.write_all(first).await.unwrap();
            sleep(Duration::from_millis(50)).await;
            client.write_all(rest).await.unwrap();
            assert_eq!(status(&read_all(&mut client).await), 200);

            let id = ended(&mut events).await.id;
            let copy = store.get_detail(id).unwrap().request_body;
            let expected = body.replace("s3cr3t", "******");
            assert!(copy.preview().windows(6).any(|part| part == b"******"));
            assert!(expected.as_bytes().starts_with(copy.preview()));
            assert!(copy.read(0, usize::MAX).await.unwrap() == expected.as_bytes());
        }
    }
}

/// hyper solo quita el `chunked`: lo que queda está comprimido y no se pueden tapar sus secretos.
#[tokio::test]
async fn an_unreadable_transfer_coding_is_not_kept() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let compressed = b"\x1f\x8b\x08 s3cr3t";
    let mut request = format!(
        "POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n{JSON}\
         Transfer-Encoding: gzip; note=\"ñ\"\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
        compressed.len()
    )
    .into_bytes();
    request.extend_from_slice(compressed);
    request.extend_from_slice(b"\r\n0\r\n\r\n");
    assert_eq!(status(&send(v4(&receiver), &request).await), 200);
    let id = ended(&mut events).await.id;
    let body = store.get_detail(id).unwrap().request_body;
    assert_eq!(body.size(), compressed.len() as u64);
    assert!(body.preview().is_empty());
    assert!(body.read(0, usize::MAX).await.unwrap().is_empty());
    assert!(body.is_truncated());
}

/// El receptor y la captura tienen que ver el mismo formato.
#[tokio::test]
async fn commas_in_a_parameter_do_not_lose_the_body() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let form = "application/x-www-form-urlencoded; note=\"a, application/json, b\"";
    let json = "application/vnd.x+json; note=\"a, application/x-www-form-urlencoded\"";
    for (content_type, body, expected) in [
        (form, "id=7&token=secreto", "id=7&token=*******"),
        (
            json,
            r#"{"id":7,"token":"secreto"}"#,
            r#"{"id":7,"token":"*******"}"#,
        ),
    ] {
        let headers = format!("Content-Type: {content_type}\r\n");
        let received = send(
            v4(&receiver),
            &request("POST", "/", &headers, body.as_bytes()),
        )
        .await;
        assert_eq!(status(&received), 200);
        let id = ended(&mut events).await.id;
        let detail = store.get_detail(id).unwrap();
        assert_eq!(header(&detail, "content-type"), content_type);
        assert_eq!(detail.request_body.preview(), expected.as_bytes());
        assert!(!detail.request_body.is_truncated());
    }
}

/// Es una petición completa: el cliente solo avisa de que no enviará más.
#[tokio::test]
async fn a_client_that_closes_its_half_gets_the_answer() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let request = format!("POST / HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 2\r\n\r\n{{}}");
    // El cierre puede llegar antes o después de que se atienda la petición.
    for _ in 0..50 {
        let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
        client.write_all(request.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        assert_eq!(status(&read_all(&mut client).await), 200);
        let summary = ended(&mut events).await;
        assert_eq!(summary.state, ExchangeState::Completed);
        let body = store.get_detail(summary.id).unwrap().request_body;
        assert_eq!((body.preview(), body.is_truncated()), (&b"{}"[..], false));
    }
}

/// Las respuestas que nadie lee acaban por llenar los búferes, y no se puede seguir.
#[tokio::test]
async fn a_client_that_never_reads_does_not_keep_the_slot() {
    let (receiver, _) = start(WebhookConfig {
        max_connections: 1,
        read_timeout: Duration::from_millis(500),
        ..config()
    })
    .await;
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(1024).unwrap();
    let mut greedy = socket.connect(v4(&receiver)).await.unwrap();
    let requests =
        format!("POST / HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 0\r\n\r\n").repeat(1000);
    while let Ok(Ok(())) = timeout(
        Duration::from_millis(200),
        greedy.write_all(requests.as_bytes()),
    )
    .await
    {}
    let received = send(v6(&receiver), &request("POST", "/", JSON, b"{}")).await;
    assert_eq!(status(&received), 200);
    drop(greedy);
}

#[tokio::test]
async fn the_limit_is_inclusive() {
    const MAX: usize = 100_000;
    let (receiver, store) = start(WebhookConfig {
        max_body_size: MAX as u64,
        ..config()
    })
    .await;
    let mut events = store.subscribe();
    // De un tamaño que además pasa por SQLite.
    let body = vec![b'1'; MAX + 1];
    for (request, size, expected) in [
        (request("POST", "/", JSON, &body[..MAX]), MAX, 200),
        (chunked(&body[..MAX]), MAX, 200),
        (request("POST", "/", JSON, &body), MAX + 1, 413),
        (chunked(&body), MAX + 1, 413),
        (request("POST", "/", JSON, b""), 0, 200),
    ] {
        let received = send(v4(&receiver), &request).await;
        assert_eq!(status(&received), expected, "{size}");
        let summary = ended(&mut events).await;
        assert_eq!(summary.status, Some(expected));
        assert_eq!(summary.state, ExchangeState::Completed);
        let captured = store.get_detail(summary.id).unwrap().request_body;
        assert_eq!(captured.is_truncated(), expected == 413, "{size}");
        if expected == 200 {
            assert_eq!(captured.size(), size as u64);
            assert_eq!(captured.read(0, usize::MAX).await.unwrap(), body[..size]);
        }
    }
}

/// Con `Expect: 100-continue`, el remitente se ahorra enviar lo que no se va a aceptar.
#[tokio::test]
async fn an_announced_oversize_body_is_rejected_without_reading_it() {
    let (receiver, _) = start(config()).await;
    let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
    let head = format!(
        "POST / HTTP/1.1\r\nHost: a\r\n{JSON}Expect: 100-continue\r\nContent-Length: {}\r\n\r\n",
        u64::MAX / 2
    );
    client.write_all(head.as_bytes()).await.unwrap();
    let mut first = vec![0; 12];
    timeout(LIMIT, client.read_exact(&mut first))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, b"HTTP/1.1 413");
}

/// Cerrar con datos sin leer enviaría un reset, y el remitente vería un error de red y no el 413.
#[tokio::test]
async fn a_client_that_keeps_uploading_still_gets_the_413() {
    let (receiver, _) = start(WebhookConfig {
        max_body_size: 10,
        ..config()
    })
    .await;
    let body = vec![b'1'; 4 * 1024 * 1024];
    for request in [request("POST", "/", JSON, &body), chunked(&body)] {
        assert_eq!(status(&send(v4(&receiver), &request).await), 413);
    }
}

#[tokio::test]
async fn simultaneous_webhooks_do_not_mix() {
    const WEBHOOKS: usize = 100;
    // Menos huecos que peticiones: las demás esperan, no fallan.
    let (receiver, store) = start(WebhookConfig {
        max_connections: 8,
        ..config()
    })
    .await;
    let mut clients = JoinSet::new();
    for index in 0..WEBHOOKS {
        let addr = [v4(&receiver), v6(&receiver)][index % 2];
        clients.spawn(async move {
            let body = format!("[{}]", vec![index.to_string(); 5000].join(","));
            let request = request("POST", &format!("/{index}"), JSON, body.as_bytes());
            assert_eq!(status(&send(addr, &request).await), 200);
        });
    }
    timeout(LIMIT * 3, clients.join_all()).await.unwrap();
    receiver.shutdown().await.unwrap();

    let summaries = store.list_summaries();
    assert_eq!(summaries.len(), WEBHOOKS);
    let mut paths: Vec<usize> = Vec::new();
    for summary in summaries {
        assert_eq!(summary.state, ExchangeState::Completed);
        let index = summary.path[1..].parse().unwrap();
        let body = store.get_detail(summary.id).unwrap().request_body;
        let expected = format!("[{}]", vec![summary.path[1..].to_owned(); 5000].join(","));
        assert!(body.read(0, usize::MAX).await.unwrap() == expected.as_bytes());
        paths.push(index);
    }
    paths.sort_unstable();
    assert_eq!(paths, (0..WEBHOOKS).collect::<Vec<_>>());
}

/// Con un solo hueco, las dos direcciones tienen que seguir atendiéndose.
#[tokio::test]
async fn one_slot_serves_both_addresses() {
    let (receiver, _) = start(WebhookConfig {
        max_connections: 1,
        ..config()
    })
    .await;
    for addr in [v6(&receiver), v4(&receiver), v6(&receiver)] {
        let received = send(addr, &request("POST", "/", JSON, b"{}")).await;
        assert_eq!(status(&received), 200);
    }
}

/// Con un solo hueco y las dos colas llenas, ninguna dirección puede quedarse con todos los turnos.
#[tokio::test]
async fn a_busy_address_does_not_starve_the_other() {
    let (receiver, store) = start(WebhookConfig {
        max_connections: 1,
        ..config()
    })
    .await;
    // Ocupa el hueco: con el 200 recibido, la conexión sigue abierta.
    let mut busy = TcpStream::connect(v4(&receiver)).await.unwrap();
    let head = format!("POST /busy HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 2\r\n\r\n{{}}");
    busy.write_all(head.as_bytes()).await.unwrap();
    let mut answer = [0; 12];
    timeout(LIMIT, busy.read_exact(&mut answer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&answer, b"HTTP/1.1 200");

    let mut queued = Vec::new();
    for addr in [[v4(&receiver); 8], [v6(&receiver); 8]].concat() {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(&request("POST", "/", JSON, b"{}"))
            .await
            .unwrap();
        queued.push(client);
    }
    assert_eq!(store.list_summaries().len(), 1);
    drop(busy);
    // A la vez: el receptor espera un momento a que cada cliente cierre antes de seguir.
    let mut clients = JoinSet::new();
    for mut client in queued {
        clients.spawn(async move { status(&read_all(&mut client).await) });
    }
    assert_eq!(clients.join_all().await, [200; 16]);

    let hosts = store
        .list_summaries()
        .into_iter()
        .map(|summary| summary.host);
    let turns = [v6(&receiver), v4(&receiver)].map(|addr| addr.to_string());
    assert_eq!(hosts.skip(1).collect::<Vec<_>>(), vec![turns; 8].concat());
}

/// Un plazo que no cabe en el reloj haría fallar cada conexión, así que se rechaza al arrancar.
#[tokio::test]
async fn an_endless_read_timeout_is_rejected() {
    let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
    let config = WebhookConfig {
        read_timeout: Duration::MAX,
        ..config()
    };
    let error = WebhookReceiver::start(config, store.clone())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("read_timeout"), "{error}");

    // El mayor que se admite funciona.
    let (receiver, _) = start(WebhookConfig {
        read_timeout: Duration::from_secs(24 * 60 * 60),
        ..self::config()
    })
    .await;
    let received = send(v4(&receiver), &request("POST", "/", JSON, b"{}")).await;
    assert_eq!(status(&received), 200);
}

/// Un socket que tiene el puerto sin escuchar en él: así el test no abre nada a la red.
fn hold(addr: SocketAddr, dual_stack: bool) -> Socket {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, None).unwrap();
    if addr.is_ipv6() {
        socket.set_only_v6(!dual_stack).unwrap();
    }
    socket.bind(&addr.into()).unwrap();
    socket
}

/// Windows deja escuchar en `127.0.0.1` aunque otro programa lo haga en todas las direcciones, y el
/// receptor se quedaría con sus peticiones sin que nadie se enterara.
#[tokio::test]
async fn a_busy_port_is_a_clear_error() {
    for (addr, dual_stack) in [
        ("127.0.0.1:0", false),
        ("[::1]:0", false),
        ("0.0.0.0:0", false),
        ("[::]:0", false),
        ("[::]:0", true),
    ] {
        let other = hold(addr.parse().unwrap(), dual_stack);
        let port = other.local_addr().unwrap().as_socket().unwrap().port();
        let config = WebhookConfig { port, ..config() };
        let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
        let error = WebhookReceiver::start(config.clone(), store.clone())
            .await
            .expect_err(addr);
        assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse, "{addr}");
        let message = error.to_string();
        assert!(message.contains(&port.to_string()), "{message}");
        assert!(message.contains("otro programa"), "{message}");

        // No deja nada a medias: en cuanto el otro lo suelta, se puede usar.
        drop(other);
        let receiver = WebhookReceiver::start(config, store).await.unwrap();
        assert_eq!(receiver.port(), port);
    }
}

/// Windows lo distingue de un puerto ocupado sin más, y no dice por qué.
#[tokio::test]
async fn a_port_in_exclusive_use_is_a_clear_error() {
    let other = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    other.set_exclusive_address(true).unwrap();
    let any = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0));
    other.bind(&any.into()).unwrap();
    let port = other.local_addr().unwrap().as_socket().unwrap().port();
    let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
    let error = WebhookReceiver::start(WebhookConfig { port, ..config() }, store)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    let message = error.to_string();
    assert!(message.contains(&port.to_string()), "{message}");
    assert!(message.contains("elige otro puerto"), "{message}");
}

#[tokio::test]
async fn two_receivers_cannot_share_a_port() {
    let (receiver, store) = start(config()).await;
    let config = WebhookConfig {
        port: receiver.port(),
        ..config()
    };
    let error = WebhookReceiver::start(config, store).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
    // El primero sigue funcionando.
    let received = send(v4(&receiver), &request("POST", "/", JSON, b"{}")).await;
    assert_eq!(status(&received), 200);
}

#[tokio::test]
async fn a_stalled_client_is_cut() {
    let (receiver, store) = start(WebhookConfig {
        read_timeout: Duration::from_millis(200),
        ..config()
    })
    .await;
    let mut events = store.subscribe();
    // A medias de las cabeceras no hay petición que capturar.
    for early in ["", "POST / HTTP/1.1\r\nHost:"] {
        let received = send(v4(&receiver), early.as_bytes()).await;
        assert!(!received.contains("200"), "{received}");
    }
    assert!(store.list_summaries().is_empty());

    let partial = format!("POST / HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 10\r\n\r\n[1,");
    let received = send(v4(&receiver), partial.as_bytes()).await;
    assert_eq!(status(&received), 408, "{received}");
    let summary = ended(&mut events).await;
    assert_eq!(summary.status, Some(408));
    assert!(matches!(summary.state, ExchangeState::Failed(_)));
    let body = store.get_detail(summary.id).unwrap().request_body;
    assert_eq!((body.preview(), body.is_truncated()), (&b"[1,"[..], true));
}

#[tokio::test]
async fn broken_clients_do_not_affect_the_rest() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
    let partial = format!("POST / HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 10\r\n\r\n[1,");
    client.write_all(partial.as_bytes()).await.unwrap();
    drop(client);
    let summary = ended(&mut events).await;
    assert!(matches!(summary.state, ExchangeState::Failed(_)));
    assert!(
        store
            .get_detail(summary.id)
            .unwrap()
            .request_body
            .is_truncated()
    );

    for garbage in [
        &b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03\r\n\r\n"[..],
        b"POST / HTTP/1.1\r\nContent-Length: -1\r\n\r\n",
        b"POST / HTTP/1.1\r\nContent-Length: 99999999999999999999999\r\n\r\n",
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
    ] {
        let received = send(v4(&receiver), garbage).await;
        // Con un prefacio de HTTP/2, hyper cierra sin responder.
        assert!(
            received.is_empty() || status(&received) == 400,
            "{received}"
        );
    }
    assert_eq!(store.list_summaries().len(), 1);
    let bad_chunk = format!(
        "POST / HTTP/1.1\r\nHost: a\r\n{JSON}Transfer-Encoding: chunked\r\n\r\nffffffffffffffffff\r\n"
    );
    assert_eq!(
        status(&send(v4(&receiver), bad_chunk.as_bytes()).await),
        400
    );
    assert!(matches!(
        ended(&mut events).await.state,
        ExchangeState::Failed(_)
    ));

    let received = send(v4(&receiver), &request("POST", "/", JSON, b"{}")).await;
    assert_eq!(status(&received), 200);
}

#[tokio::test]
async fn shutdown_cuts_what_hangs_and_frees_the_port() {
    let (receiver, store) = start(config()).await;
    let mut events = store.subscribe();
    let (addrs, port) = (receiver.local_addrs().to_vec(), receiver.port());
    let received = send(v4(&receiver), &request("POST", "/", JSON, b"{}")).await;
    assert_eq!(status(&received), 200);
    ended(&mut events).await;
    let _idle = TcpStream::connect(addrs[1]).await.unwrap();
    let mut hung = TcpStream::connect(addrs[0]).await.unwrap();
    let partial = format!("POST / HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 10\r\n\r\n[1,");
    hung.write_all(partial.as_bytes()).await.unwrap();
    while store.list_summaries().len() < 2 {
        timeout(LIMIT, events.recv()).await.unwrap().unwrap();
    }

    timeout(LIMIT, receiver.shutdown())
        .await
        .expect("el cierre no terminó")
        .unwrap();
    assert!(matches!(
        ended(&mut events).await.state,
        ExchangeState::Failed(_)
    ));
    for addr in addrs {
        drop(TcpListener::bind(addr).await.unwrap());
    }
    // Con conexiones recién cerradas, el puerto no puede parecer ocupado.
    let config = WebhookConfig { port, ..config() };
    let receiver = WebhookReceiver::start(config, store).await.unwrap();
    let received = send(v6(&receiver), &request("POST", "/", JSON, b"{}")).await;
    assert_eq!(status(&received), 200);
}
