//! Contrato del reenvío de webhooks.
//!
//! 1. Van solo al destino local que configuró el usuario, diga lo que diga la petición.
//! 2. El destino recibe el cuerpo y las cabeceras intactos: las firmas validan.
//! 3. Su respuesta llega al remitente y queda en la misma captura que la petición.
//! 4. Si está caído, el remitente recibe un 502; si no contesta a tiempo, un 504.
//!
//! El resto son casos límite: destinos que se paran o contestan mal, remitentes que se van y el cierre.

use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};

use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, ExchangeDetail, ExchangeState, ExchangeSummary,
    WebhookConfig, WebhookReceiver, WebhookTarget,
};
use ring::hmac;
use socket2::SockRef;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(10);
/// Plazo del destino en los tests que lo agotan. Conectar en local es inmediato.
const SHORT: Duration = Duration::from_millis(500);
const JSON: &str = "Content-Type: application/json\r\n";
const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

fn forwarding_to(target: &str) -> WebhookConfig {
    WebhookConfig {
        port: 0,
        forward_to: Some(target.parse().unwrap()),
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

/// Servidor que anota cada petición tal como le llega.
struct Destination {
    addr: SocketAddr,
    requests: mpsc::UnboundedReceiver<Vec<u8>>,
    server: JoinHandle<()>,
}

impl Destination {
    /// Contesta siempre `response`, tal cual, y cierra la conexión.
    async fn start(response: &str) -> Self {
        Self::slow(response, Duration::ZERO).await
    }

    async fn slow(response: &str, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::on(listener, response, delay)
    }

    fn on(listener: TcpListener, response: &str, delay: Duration) -> Self {
        let addr = listener.local_addr().unwrap();
        let (sender, requests) = mpsc::unbounded_channel();
        let response = response.as_bytes().to_vec();
        let server = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (sender, response) = (sender.clone(), response.clone());
                connections.spawn(async move {
                    let request = read_request(&mut stream).await;
                    let _ = sender.send(request);
                    sleep(delay).await;
                    let _ = stream.write_all(&response).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            addr,
            requests,
            server,
        }
    }

    async fn received(&mut self) -> Vec<u8> {
        timeout(LIMIT, self.requests.recv())
            .await
            .expect("no llegó nada al destino")
            .unwrap()
    }

    fn received_nothing_more(&mut self) -> bool {
        self.requests.try_recv().is_err()
    }
}

impl Drop for Destination {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Lee una petición entera, sin quitarle el `chunked`.
async fn read_request(stream: &mut TcpStream) -> Vec<u8> {
    let mut request = Vec::new();
    loop {
        if let Some((head, body)) = split(&request) {
            let head = head.to_lowercase();
            let length = head
                .split("\r\n")
                .find_map(|line| line.strip_prefix("content-length: "));
            let whole = match length {
                Some(length) => body.len() >= length.parse().unwrap(),
                None => !head.contains("chunked") || body.ends_with(b"0\r\n\r\n"),
            };
            if whole {
                return request;
            }
        }
        if stream.read_buf(&mut request).await.unwrap_or(0) == 0 {
            return request;
        }
    }
}

fn split(message: &[u8]) -> Option<(&str, &[u8])> {
    let end = message.windows(4).position(|part| part == b"\r\n\r\n")?;
    Some((
        str::from_utf8(&message[..end]).unwrap(),
        &message[end + 4..],
    ))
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

fn request(target: &str, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut request = format!(
        "POST {target} HTTP/1.1\r\nHost: hooks.example\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    request
}

fn webhook() -> Vec<u8> {
    request("/", JSON, br#"{"id":7}"#)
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

fn failure(summary: &ExchangeSummary) -> &str {
    match &summary.state {
        ExchangeState::Failed(reason) => reason,
        state => panic!("no falló: {state:?}"),
    }
}

fn response_header<'a>(detail: &'a ExchangeDetail, name: &str) -> Option<&'a str> {
    let found = detail.response_headers.iter().find(|h| h.name == name)?;
    Some(&found.value)
}

/// Puerto en el que no escucha nadie.
async fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

fn hmac_hex(key: &[u8], parts: &[&[u8]]) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    let tag = hmac::sign(&key, &parts.concat());
    tag.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Un JSON con todo lo que se perdería al interpretarlo y volver a escribirlo.
const TRICKY: &[u8] =
    "{ \"b\":1.0,\r\n\t\"a\" : \"\\u00f1 ñ \\/\",\"a\":1e2 , \"token\":\"s3cr3t\" }\n".as_bytes();

#[tokio::test]
async fn stripe_and_github_signatures_still_validate() {
    let secret = b"whsec_test";
    let mut destination = Destination::start(OK).await;
    let target = format!("{}/api/webhooks", destination.addr);
    let (receiver, store) = start(forwarding_to(&target)).await;
    let mut events = store.subscribe();
    // De un tamaño que no cabe en un solo paquete.
    let long = [b"[\"", "ñ".repeat(200_000).as_bytes(), b"\"]"].concat();
    for body in [TRICKY, &long] {
        let stripe = format!(
            "t=1767225600,v1={}",
            hmac_hex(secret, &[b"1767225600.", body])
        );
        let github = format!("sha256={}", hmac_hex(secret, &[body]));
        let headers = format!(
            "Content-Type: application/json; charset=utf-8\r\nStripe-Signature: {stripe}\r\n\
             X-Hub-Signature-256: {github}\r\nX-GitHub-Event: push\r\nX-Gitlab-Token: s3cr3t\r\n\
             Authorization: Bearer s3cr3t\r\nX-Twice: 1\r\nX-Twice: 2\r\nUser-Agent: Stripe/1.0\r\n"
        );
        let answer = send(
            v4(&receiver),
            &request("/any?x=1&token=s3cr3t", &headers, body),
        )
        .await;
        assert_eq!(status(&answer), 200);

        let received = destination.received().await;
        let (head, received_body) = split(&received).unwrap();
        assert!(received_body == body);
        let mut lines = head.split("\r\n");
        assert_eq!(
            lines.next(),
            Some("POST /api/webhooks?x=1&token=s3cr3t HTTP/1.1")
        );
        let lines: Vec<_> = lines.collect();
        // También con las mayúsculas del remitente.
        for sent in headers.trim_end().split("\r\n") {
            assert!(lines.contains(&sent), "falta {sent} en {head}");
        }
        assert!(lines.contains(&&*format!("Host: {}", destination.addr)));

        // La firma que calcularía el destino con lo que ha recibido.
        let value = |name: &str| {
            lines
                .iter()
                .find_map(|line| line.strip_prefix(name))
                .unwrap()
        };
        assert_eq!(
            value("Stripe-Signature: t=1767225600,v1="),
            hmac_hex(secret, &[b"1767225600.", received_body])
        );
        assert_eq!(
            value("X-Hub-Signature-256: sha256="),
            hmac_hex(secret, &[received_body])
        );

        // La captura sigue tapando los secretos que el destino sí recibe.
        let detail = store.get_detail(ended(&mut events).await.id).unwrap();
        assert_eq!(detail.summary.request_size, body.len() as u64);
        assert!(!detail.request_body.is_truncated());
        assert!(!format!("{detail:?}").contains("s3cr3t"), "{detail:?}");
    }
}

/// Si el remitente pudiera elegir el destino, cualquiera que llegue al receptor llegaría también al
/// resto de servicios locales.
#[tokio::test]
async fn the_request_cannot_choose_the_destination() {
    let mut trap = Destination::start(OK).await;
    let evil = trap.addr;
    // Tampoco puede elegirlo el destino con una redirección.
    let redirect = format!(
        "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{evil}/\r\nContent-Length: 0\r\n\r\n"
    );
    let mut destination = Destination::start(&redirect).await;
    let (receiver, _) = start(forwarding_to(&format!("{}/hook", destination.addr))).await;
    for (target, headers, expected) in [
        (format!("http://{evil}/admin"), String::new(), "/hook"),
        (format!("//{evil}/admin"), String::new(), "/hook"),
        ("/../../admin".to_owned(), String::new(), "/hook"),
        (
            format!("/?url=http://{evil}/&path=/admin"),
            String::new(),
            &format!("/hook?url=http://{evil}/&path=/admin"),
        ),
        ("/?".to_owned(), String::new(), "/hook?"),
        (
            "/".to_owned(),
            format!(
                "X-Forwarded-Host: {evil}\r\nForwarded: host={evil}\r\nX-Original-URL: /admin\r\n"
            ),
            "/hook",
        ),
    ] {
        let sent = format!(
            "POST {target} HTTP/1.1\r\nHost: {evil}\r\nConnection: close\r\n{JSON}{headers}Content-Length: 2\r\n\r\n{{}}"
        );
        let answer = send(v4(&receiver), sent.as_bytes()).await;
        assert_eq!(status(&answer), 307, "{target}");
        assert!(answer.contains(&format!("http://{evil}/")), "{answer}");
        let received = destination.received().await;
        let (head, _) = split(&received).unwrap();
        assert!(
            head.starts_with(&format!("POST {expected} HTTP/1.1\r\n")),
            "{head}"
        );
        assert!(
            head.contains(&format!("\r\nHost: {}", destination.addr)),
            "{head}"
        );
    }
    assert!(trap.received_nothing_more());
}

#[tokio::test]
async fn the_answer_reaches_the_sender_and_the_same_capture() {
    let body = r#"{"error":"firma","token":"s3cr3t"}"#;
    let length = format!("Content-Length: {}\r\n\r\n{body}", body.len());
    let (first, rest) = body.split_at(10);
    let chunked = format!(
        "Transfer-Encoding: chunked\r\n\r\n{:x}\r\n{first}\r\n{:x}\r\n{rest}\r\n0\r\n\r\n",
        first.len(),
        rest.len()
    );
    // Sin longitud, el cuerpo acaba al cerrar la conexión.
    let until_close = format!("\r\n{body}");
    for framing in [length, chunked, until_close] {
        let destination = Destination::start(&format!(
            "HTTP/1.1 422 Nope\r\n{JSON}Set-Cookie: id=s3cr3t\r\nX-Handler: hooks\r\n\
             Connection: X-Hop\r\nX-Hop: 1\r\n{framing}"
        ))
        .await;
        let (receiver, store) = start(forwarding_to(&destination.addr.to_string())).await;
        let mut events = store.subscribe();
        let answer = send(v4(&receiver), &webhook()).await;
        assert_eq!(status(&answer), 422, "{answer}");
        assert!(answer.contains("\r\nSet-Cookie: id=s3cr3t\r\n"), "{answer}");
        assert!(answer.contains("\r\nX-Handler: hooks\r\n"), "{answer}");
        assert!(!answer.to_lowercase().contains("x-hop"), "{answer}");
        assert!(answer.contains(first) && answer.contains(rest), "{answer}");

        let summary = ended(&mut events).await;
        assert_eq!(summary.state, ExchangeState::Completed);
        assert_eq!(summary.status, Some(422));
        assert_eq!(summary.host, v4(&receiver).to_string());
        let detail = store.get_detail(summary.id).unwrap();
        assert_eq!(detail.request_body.preview(), br#"{"id":7}"#);
        assert_eq!(
            detail.response_body.preview(),
            body.replace("s3cr3t", "******").as_bytes()
        );
        assert!(!detail.response_body.is_truncated());
        assert_eq!(response_header(&detail, "x-handler"), Some("hooks"));
        assert!(!format!("{detail:?}").contains("s3cr3t"), "{detail:?}");
        assert_eq!(store.list_summaries().len(), 1);
    }
}

#[tokio::test]
async fn bodies_arrive_whole_however_they_are_sent() {
    let mut destination = Destination::start(OK).await;
    let (receiver, _) = start(forwarding_to(&destination.addr.to_string())).await;
    let head = format!("POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n{JSON}");
    let gzip = b"\x1f\x8b\x08\x00\xff\x00 binario";

    let mut sent = format!(
        "{head}Content-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
        gzip.len()
    )
    .into_bytes();
    sent.extend_from_slice(gzip);
    assert_eq!(status(&send(v4(&receiver), &sent).await), 200);
    let received = destination.received().await;
    let end = received.windows(4).position(|p| p == b"\r\n\r\n").unwrap();
    assert_eq!(&received[end + 4..], gzip);
    assert!(
        received
            .windows(22)
            .any(|part| part == b"Content-Encoding: gzip")
    );

    let sent =
        format!("{head}Transfer-Encoding: chunked\r\n\r\n3\r\n{{\"a\r\n5\r\n\":1 }}\r\n0\r\n\r\n");
    assert_eq!(status(&send(v4(&receiver), sent.as_bytes()).await), 200);
    let received = String::from_utf8(destination.received().await).unwrap();
    assert!(
        received.contains("\r\nTransfer-Encoding: chunked\r\n"),
        "{received}"
    );
    assert!(
        received.ends_with("\r\n\r\n8\r\n{\"a\":1 }\r\n0\r\n\r\n"),
        "{received}"
    );

    // Sin cuerpo, hay servidores que exigen que se diga (411).
    for framing in [
        "",
        "Content-Length: 0\r\n",
        "Transfer-Encoding: chunked\r\n",
    ] {
        let last = if framing.contains("chunked") {
            "0\r\n\r\n"
        } else {
            ""
        };
        let sent = format!("{head}{framing}\r\n{last}");
        assert_eq!(status(&send(v4(&receiver), sent.as_bytes()).await), 200);
        let received = String::from_utf8(destination.received().await).unwrap();
        let lower = received.to_lowercase();
        assert_eq!(
            lower.matches("content-length: 0\r\n").count(),
            1,
            "{received}"
        );
        assert!(!lower.contains("transfer-encoding"), "{received}");
    }

    // El `100 Continue` ya lo recibió el remitente: el destino no tiene nada que confirmar.
    let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
    let sent = format!("{head}Expect: 100-continue\r\nContent-Length: 2\r\n\r\n");
    client.write_all(sent.as_bytes()).await.unwrap();
    let mut informed = [0; 25];
    timeout(LIMIT, client.read_exact(&mut informed))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&informed, b"HTTP/1.1 100 Continue\r\n\r\n");
    client.write_all(b"{}").await.unwrap();
    assert_eq!(status(&read_all(&mut client).await), 200);
    let received = String::from_utf8(destination.received().await).unwrap();
    assert!(!received.to_lowercase().contains("expect"), "{received}");
}

/// Un servidor de desarrollo puede escuchar en una sola de las dos direcciones de `localhost`.
#[tokio::test]
async fn localhost_is_either_loopback_address() {
    for addr in [
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
    ] {
        let listener = TcpListener::bind(addr).await.unwrap();
        let mut destination = Destination::on(listener, OK, Duration::ZERO);
        let port = destination.addr.port();
        for host in ["localhost".to_owned(), destination.addr.ip().to_string()] {
            let host = if host.contains(':') {
                format!("[{host}]")
            } else {
                host
            };
            let (receiver, _) = start(forwarding_to(&format!("http://{host}:{port}/a"))).await;
            let began = Instant::now();
            assert_eq!(status(&send(v4(&receiver), &webhook()).await), 200);
            // Windows tarda 2 segundos en dar por cerrado un puerto: no se puede esperar a eso.
            assert!(began.elapsed() < Duration::from_secs(1), "{host}");
            let received = destination.received().await;
            let (head, _) = split(&received).unwrap();
            assert!(head.contains(&format!("Host: {host}:{port}")), "{head}");
        }
    }
}

/// El webhook no se pierde: está entero en la captura, para repetirlo cuando el destino vuelva.
#[tokio::test]
async fn a_destination_that_is_down_is_a_clear_502() {
    let port = closed_port().await;
    let (receiver, store) = start(forwarding_to(&format!("localhost:{port}/secret-path"))).await;
    let mut events = store.subscribe();
    let answer = send(v4(&receiver), &webhook()).await;
    assert_eq!(status(&answer), 502, "{answer}");
    assert!(answer.contains(&format!("localhost:{port}")), "{answer}");
    assert!(answer.contains("no se pudo conectar"), "{answer}");
    // El remitente está fuera de este equipo: no necesita saber más.
    assert!(!answer.contains("secret-path"), "{answer}");

    let summary = ended(&mut events).await;
    assert_eq!(summary.status, Some(502));
    assert!(
        failure(&summary).contains("no se pudo conectar"),
        "{summary:?}"
    );
    let detail = store.get_detail(summary.id).unwrap();
    assert_eq!(detail.request_body.preview(), br#"{"id":7}"#);
    assert!(!detail.request_body.is_truncated());
    let copy = String::from_utf8(detail.response_body.preview().to_vec()).unwrap();
    assert!(answer.ends_with(&copy) && !copy.is_empty(), "{copy}");

    // El siguiente llega en cuanto el destino arranca.
    let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let _destination = Destination::on(listener, OK, Duration::ZERO);
    assert_eq!(status(&send(v4(&receiver), &webhook()).await), 200);
}

#[tokio::test]
async fn a_slow_destination_is_a_504_and_does_not_block_the_rest() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (receiver, store) = start(WebhookConfig {
        forward_timeout: SHORT,
        ..forwarding_to(&addr.to_string())
    })
    .await;
    let mut events = store.subscribe();
    let hung = {
        let receiver = v4(&receiver);
        tokio::spawn(async move { send(receiver, &webhook()).await })
    };
    let (mut first, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    read_request(&mut first).await;

    let second = {
        let receiver = v4(&receiver);
        tokio::spawn(async move { send(receiver, &webhook()).await })
    };
    let (mut other, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    read_request(&mut other).await;
    other.write_all(OK.as_bytes()).await.unwrap();
    assert_eq!(status(&second.await.unwrap()), 200);
    assert_eq!(ended(&mut events).await.state, ExchangeState::Completed);

    let answer = hung.await.unwrap();
    assert_eq!(status(&answer), 504, "{answer}");
    let summary = ended(&mut events).await;
    assert_eq!(summary.status, Some(504));
    assert!(failure(&summary).contains("500ms"), "{summary:?}");
    let body = store.get_detail(summary.id).unwrap().request_body;
    assert_eq!(body.preview(), br#"{"id":7}"#);
    // No queda una conexión abierta por cada webhook sin contestar.
    let closed = timeout(LIMIT, first.read(&mut [0; 16])).await.unwrap();
    assert!(matches!(closed, Ok(0) | Err(_)), "{closed:?}");
}

/// El plazo es para la respuesta entera: ni callar ni enviarla a gotas lo evita.
#[tokio::test]
async fn an_answer_that_never_ends_is_cut() {
    for drip in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let destination = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_request(&mut stream).await;
            let head = "HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\nx";
            stream.write_all(head.as_bytes()).await.unwrap();
            while drip && stream.write_all(b"x").await.is_ok() {
                sleep(Duration::from_millis(20)).await;
            }
            // Termina cuando el receptor cierra la conexión.
            let _ = stream.read(&mut [0; 16]).await;
        });
        let (receiver, store) = start(WebhookConfig {
            forward_timeout: SHORT,
            ..forwarding_to(&addr.to_string())
        })
        .await;
        let mut events = store.subscribe();
        let answer = send(v4(&receiver), &webhook()).await;
        assert_eq!(status(&answer), 200);
        let summary = ended(&mut events).await;
        assert_eq!(summary.status, Some(200));
        assert!(failure(&summary).contains("500ms"), "{summary:?}");
        let body = store.get_detail(summary.id).unwrap().response_body;
        assert!(body.is_truncated() && body.preview().starts_with(b"x"));
        timeout(LIMIT, destination)
            .await
            .expect("sigue abierta")
            .unwrap();
    }
}

/// Con los búferes llenos no se puede terminar de enviar, y la conexión no puede quedarse así.
#[tokio::test]
async fn a_destination_that_does_not_read_is_cut() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (receiver, store) = start(WebhookConfig {
        forward_timeout: SHORT,
        max_body_size: 32 * 1024 * 1024,
        ..forwarding_to(&listener.local_addr().unwrap().to_string())
    })
    .await;
    let mut events = store.subscribe();
    let body = vec![b'1'; 32 * 1024 * 1024];
    let answer = send(v4(&receiver), &request("/", JSON, &body)).await;
    assert_eq!(status(&answer), 504, "{answer}");
    assert_eq!(ended(&mut events).await.request_size, body.len() as u64);
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut received = 0;
    let mut buffer = vec![0; 64 * 1024];
    while let Ok(read @ 1..) = timeout(LIMIT, stream.read(&mut buffer))
        .await
        .expect("la conexión sigue abierta")
    {
        received += read;
    }
    assert!(received < body.len());
}

#[tokio::test]
async fn an_invalid_answer_is_a_502() {
    for answer in [
        "",
        "hola\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Le",
        "HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n",
    ] {
        let destination = Destination::start(answer).await;
        let (receiver, store) = start(forwarding_to(&destination.addr.to_string())).await;
        let mut events = store.subscribe();
        let received = send(v4(&receiver), &webhook()).await;
        assert_eq!(status(&received), 502, "{answer:?}: {received}");
        assert!(
            received.contains(&destination.addr.to_string()),
            "{received}"
        );
        let summary = ended(&mut events).await;
        assert_eq!((summary.status, summary.stream), (Some(502), None));
        failure(&summary);
    }

    // Una respuesta provisional no es la definitiva.
    let destination = Destination::start(&format!("HTTP/1.1 103 Early Hints\r\n\r\n{OK}")).await;
    let (receiver, _) = start(forwarding_to(&destination.addr.to_string())).await;
    assert_eq!(status(&send(v4(&receiver), &webhook()).await), 200);
}

/// La conexión con el remitente sigue valiendo, conteste lo que conteste el destino.
#[tokio::test]
async fn the_connection_with_the_sender_is_reused() {
    let port = closed_port().await;
    let (receiver, store) = start(forwarding_to(&format!("127.0.0.1:{port}"))).await;
    let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
    let mut destination = None;
    for expected in [502, 200, 200] {
        let sent = format!("POST / HTTP/1.1\r\nHost: a\r\n{JSON}Content-Length: 2\r\n\r\n{{}}");
        client.write_all(sent.as_bytes()).await.unwrap();
        let mut answer = Vec::new();
        while !answer.ends_with(if expected == 200 {
            b"\r\n\r\nok"
        } else {
            b"os error 10061)\n"
        }) {
            let read = timeout(LIMIT, client.read_buf(&mut answer)).await;
            let answer = String::from_utf8_lossy(&answer);
            assert_ne!(read.expect(&answer).unwrap(), 0, "{answer}");
        }
        assert_eq!(status(&String::from_utf8(answer).unwrap()), expected);
        if destination.is_none() {
            let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
            destination = Some(Destination::on(listener, OK, Duration::ZERO));
        }
    }
    assert_eq!(store.list_summaries().len(), 3);
}

/// Lo que se rechaza no es un webhook, o no está entero.
#[tokio::test]
async fn rejected_requests_are_not_forwarded() {
    let mut destination = Destination::start(OK).await;
    let (receiver, _) = start(WebhookConfig {
        max_body_size: 10,
        read_timeout: SHORT,
        ..forwarding_to(&destination.addr.to_string())
    })
    .await;
    let head = "HTTP/1.1\r\nHost: a\r\nConnection: close\r\n";
    for (sent, expected) in [
        (format!("GET / {head}\r\n"), 405),
        (format!("HEAD / {head}\r\n"), 405),
        (format!("POST / {head}Content-Length: 2\r\n\r\n{{}}"), 415),
        (
            format!("POST / {head}{JSON}Content-Length: 11\r\n\r\n12345678901"),
            413,
        ),
        (
            format!(
                "POST / {head}{JSON}Transfer-Encoding: chunked\r\n\r\nb\r\n12345678901\r\n0\r\n\r\n"
            ),
            413,
        ),
        (
            format!("POST / {head}{JSON}Content-Length: 5\r\n\r\n12"),
            408,
        ),
        (
            format!("POST / {head}{JSON}Transfer-Encoding: chunked\r\n\r\n2\r\n12\r\nx\r\n"),
            400,
        ),
    ] {
        assert_eq!(
            status(&send(v4(&receiver), sent.as_bytes()).await),
            expected,
            "{sent}"
        );
    }
    assert!(destination.received_nothing_more());
    // El límite sigue incluido.
    let answer = send(v4(&receiver), &request("/", JSON, b"1234567890")).await;
    assert_eq!(status(&answer), 200);
    let received = destination.received().await;
    assert!(received.ends_with(b"\r\n\r\n1234567890"));
    assert!(destination.received_nothing_more());
}

/// El destino ya está trabajando con el webhook, y quien mire la captura quiere ver qué contestó.
#[tokio::test]
async fn a_sender_that_leaves_does_not_cancel_the_delivery() {
    let mut destination = Destination::slow(OK, SHORT).await;
    let (receiver, store) = start(forwarding_to(&destination.addr.to_string())).await;
    let mut events = store.subscribe();
    for reset in [false, true] {
        let mut client = TcpStream::connect(v4(&receiver)).await.unwrap();
        client.write_all(&webhook()).await.unwrap();
        destination.received().await;
        if reset {
            let socket = SockRef::from(&client);
            socket.set_linger(Some(Duration::ZERO)).unwrap();
        }
        drop(client);
        let summary = ended(&mut events).await;
        assert_eq!(summary.status, Some(200), "{summary:?}");
    }
}

/// Los plazos del remitente no cuentan mientras trabaja el destino, y el mayor posible no es un problema.
#[tokio::test]
async fn the_destination_has_its_own_timeout() {
    let destination = Destination::slow(OK, SHORT * 2).await;
    let (receiver, _) = start(WebhookConfig {
        read_timeout: SHORT / 2,
        forward_timeout: Duration::from_secs(24 * 60 * 60),
        ..forwarding_to(&destination.addr.to_string())
    })
    .await;
    assert_eq!(status(&send(v4(&receiver), &webhook()).await), 200);
}

#[tokio::test]
async fn simultaneous_webhooks_get_their_own_answer() {
    const WEBHOOKS: usize = 100;
    // Contesta a cada uno con su propio cuerpo.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let echo = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            connections.spawn(async move {
                let request = read_request(&mut stream).await;
                let (_, body) = split(&request).unwrap();
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                stream
                    .write_all(&[head.as_bytes(), body].concat())
                    .await
                    .unwrap();
            });
        }
    });
    let (receiver, store) = start(WebhookConfig {
        max_connections: 16,
        ..forwarding_to(&addr.to_string())
    })
    .await;
    let mut clients = JoinSet::new();
    for index in 0..WEBHOOKS {
        let receiver = v4(&receiver);
        clients.spawn(async move {
            let body = format!("[{}]", vec![index.to_string(); 5000].join(","));
            let answer = send(
                receiver,
                &request(&format!("/{index}"), JSON, body.as_bytes()),
            )
            .await;
            assert_eq!(status(&answer), 200);
            assert!(answer.ends_with(&body), "{index}");
        });
    }
    timeout(LIMIT * 3, clients.join_all()).await.unwrap();
    receiver.shutdown().await.unwrap();
    echo.abort();
    let summaries = store.list_summaries();
    assert_eq!(summaries.len(), WEBHOOKS);
    for summary in summaries {
        assert_eq!(summary.state, ExchangeState::Completed);
        let detail = store.get_detail(summary.id).unwrap();
        let sent = detail.request_body.read(0, usize::MAX).await.unwrap();
        assert!(sent.starts_with(format!("[{},", &summary.path[1..]).as_bytes()));
        assert!(sent == detail.response_body.read(0, usize::MAX).await.unwrap());
    }
}

/// Al cerrar la aplicación, lo que está a punto de terminar termina y lo que cuelga se corta.
#[tokio::test]
async fn shutdown_with_webhooks_in_flight() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (receiver, store) = start(forwarding_to(&addr.to_string())).await;
    let mut events = store.subscribe();
    let mut senders = Vec::new();
    let mut destinations = Vec::new();
    for _ in 0..2 {
        let mut sender = TcpStream::connect(v4(&receiver)).await.unwrap();
        sender.write_all(&webhook()).await.unwrap();
        senders.push(sender);
        let (mut destination, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
        read_request(&mut destination).await;
        destinations.push(destination);
    }

    let port = receiver.port();
    let closing = tokio::spawn(receiver.shutdown());
    sleep(Duration::from_millis(200)).await;
    destinations[0].write_all(OK.as_bytes()).await.unwrap();
    assert_eq!(status(&read_all(&mut senders[0]).await), 200);
    assert_eq!(ended(&mut events).await.state, ExchangeState::Completed);

    timeout(LIMIT, closing)
        .await
        .expect("el cierre no terminó")
        .unwrap()
        .unwrap();
    let summary = ended(&mut events).await;
    failure(&summary);
    let body = store.get_detail(summary.id).unwrap().request_body;
    assert_eq!(body.preview(), br#"{"id":7}"#);
    let closed = timeout(LIMIT, destinations[1].read(&mut [0; 16])).await;
    assert!(matches!(closed.expect("sigue abierta"), Ok(0) | Err(_)));
    drop(TcpListener::bind(("127.0.0.1", port)).await.unwrap());
}

/// Sin llamar a `shutdown`, como cuando se descarta a medio cerrar la aplicación.
#[tokio::test]
async fn dropping_the_receiver_also_cuts_what_hangs() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (receiver, store) = start(forwarding_to(&addr.to_string())).await;
    let mut events = store.subscribe();
    let mut sender = TcpStream::connect(v4(&receiver)).await.unwrap();
    sender.write_all(&webhook()).await.unwrap();
    let (mut destination, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    read_request(&mut destination).await;
    drop(receiver);
    failure(&ended(&mut events).await);
    let closed = timeout(LIMIT, destination.read(&mut [0; 16])).await;
    assert!(matches!(closed.expect("sigue abierta"), Ok(0) | Err(_)));
}

/// Cada webhook se reenviaría a sí mismo hasta ocupar todos los huecos.
#[tokio::test]
async fn the_receiver_cannot_be_its_own_destination() {
    let port = closed_port().await;
    for host in ["localhost", "127.0.0.1", "[::1]"] {
        let config = WebhookConfig {
            port,
            ..forwarding_to(&format!("{host}:{port}/hooks"))
        };
        let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
        let error = WebhookReceiver::start(config, store).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{host}");
        assert!(error.to_string().contains("destino"), "{error}");
        // No se queda con el puerto.
        drop(TcpListener::bind(("127.0.0.1", port)).await.unwrap());
    }
}

#[test]
fn only_local_targets_are_valid() {
    for (text, url) in [
        (
            "localhost:3000/api/webhooks",
            "http://localhost:3000/api/webhooks",
        ),
        (" http://localhost:3000 ", "http://localhost:3000/"),
        ("HTTP://LocalHost:3000/A", "http://LocalHost:3000/A"),
        ("localhost", "http://localhost/"),
        ("127.0.0.1:8080/", "http://127.0.0.1:8080/"),
        ("127.1.2.3:8080", "http://127.1.2.3:8080/"),
        ("[::1]:65535/a%20b", "http://[::1]:65535/a%20b"),
    ] {
        assert_eq!(text.parse::<WebhookTarget>().unwrap().to_string(), url);
    }
    for text in [
        "",
        "/api/webhooks",
        "3000",
        "http://",
        "example.com/hook",
        "https://localhost:3000",
        "ws://localhost:3000",
        "0.0.0.0:3000",
        "[::]:3000",
        "[::ffff:127.0.0.1]:3000",
        "192.168.1.10:3000",
        "169.254.169.254",
        "localhost.example.com:3000",
        "localhost.:3000",
        "127.0.0.1.nip.io:3000",
        "127.1:3000",
        "2130706433:3000",
        "localhost:3000@example.com/",
        "s3cr3t@localhost:3000",
        "example.com#@localhost:3000",
        "localhost:3000/hook?a=1",
        "localhost:3000/hook#a",
        "[::1]extra:3000",
        "[::1]3000",
        "[::1]:",
        "[::1]:0",
        "[127.0.0.1]:3000",
        "[localhost]:3000",
        "::1",
        "localhost:+3000",
        "localhost:",
        "localhost:0",
        "localhost:99999",
        "localhost:3000/a b",
        "localhost:3000/a\r\nX: 1",
    ] {
        let error = text.parse::<WebhookTarget>().expect_err(text).to_string();
        assert!(error.contains("destino"), "{error}");
        assert!(!error.contains("s3cr3t"), "{error}");
    }
}

/// `Connection` puede nombrar cualquier cabecera. Al remitente no le llega, pero la captura la necesita
/// para saber qué tapar.
#[tokio::test]
async fn a_hop_by_hop_content_type_does_not_reveal_secrets() {
    let body = r#"{"token":"s3cr3t"}"#;
    let destination = Destination::start(&format!(
        "HTTP/1.1 200 OK\r\nConnection: Content-Type\r\n{JSON}Content-Length: {}\r\n\r\n{body}",
        body.len()
    ))
    .await;
    let (receiver, store) = start(forwarding_to(&destination.addr.to_string())).await;
    let mut events = store.subscribe();
    let answer = send(v4(&receiver), &webhook()).await;
    assert!(answer.ends_with(body), "{answer}");
    assert!(!answer.to_lowercase().contains("content-type"), "{answer}");
    let detail = store.get_detail(ended(&mut events).await.id).unwrap();
    assert_eq!(detail.response_body.preview(), br#"{"token":"******"}"#);
}

/// Corta la conexión con un reset en vez de cerrarla.
fn reset(client: TcpStream) {
    SockRef::from(&client)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
}

/// Un webhook que ya está en el destino, sin contestar: el remitente y la conexión con el destino.
async fn in_flight(receiver: &WebhookReceiver, listener: &TcpListener) -> (TcpStream, TcpStream) {
    let mut sender = TcpStream::connect(v4(receiver)).await.unwrap();
    sender.write_all(&webhook()).await.unwrap();
    let (mut destination, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    destination.set_nodelay(true).unwrap();
    read_request(&mut destination).await;
    (sender, destination)
}

async fn is_closed(stream: &mut TcpStream) -> bool {
    let read = timeout(LIMIT, stream.read(&mut [0; 16])).await;
    matches!(read, Ok(Ok(0) | Err(_)))
}

/// Las cabeceras ya no se pueden entregar cuando llega el cuerpo, y aun así tiene que capturarse.
#[tokio::test]
async fn an_answer_is_captured_whole_after_the_sender_resets() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (receiver, store) = start(WebhookConfig {
        forward_timeout: SHORT * 3,
        ..forwarding_to(&listener.local_addr().unwrap().to_string())
    })
    .await;
    let mut events = store.subscribe();
    let part = vec![b'x'; 100_000];
    for finishes in [true, false] {
        let (sender, mut destination) = in_flight(&receiver, &listener).await;
        reset(sender);
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
            part.len() * 3
        );
        destination.write_all(head.as_bytes()).await.unwrap();
        for _ in 0..if finishes { 3 } else { 2 } {
            sleep(Duration::from_millis(100)).await;
            destination.write_all(&part).await.unwrap();
        }
        let summary = ended(&mut events).await;
        assert_eq!(summary.status, Some(200));
        let body = store.get_detail(summary.id).unwrap().response_body;
        assert_eq!(body.is_truncated(), !finishes);
        let expected = part.len() * if finishes { 3 } else { 2 };
        assert_eq!(body.read(0, usize::MAX).await.unwrap().len(), expected);
        if finishes {
            assert_eq!(summary.state, ExchangeState::Completed);
        } else {
            assert!(failure(&summary).contains("1.5s"), "{summary:?}");
        }
        assert!(is_closed(&mut destination).await);
    }
}

/// Sin remitente, la entrega sigue siendo del receptor: ocupa su hueco y termina con él.
#[tokio::test]
async fn shutdown_also_waits_for_deliveries_without_a_sender() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (receiver, store) = start(forwarding_to(&listener.local_addr().unwrap().to_string())).await;
    let head = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n";
    let mut destinations = Vec::new();
    for _ in 0..2 {
        let (sender, mut destination) = in_flight(&receiver, &listener).await;
        reset(sender);
        destination.write_all(head.as_bytes()).await.unwrap();
        destinations.push(destination);
    }
    sleep(Duration::from_millis(200)).await;
    let closing = tokio::spawn(receiver.shutdown());
    sleep(Duration::from_millis(200)).await;
    destinations[0].write_all(b"ok").await.unwrap();
    timeout(LIMIT, closing).await.unwrap().unwrap().unwrap();

    // Al volver no queda nada a medias.
    let summaries = store.list_summaries();
    assert_eq!(summaries[0].state, ExchangeState::Completed);
    failure(&summaries[1]);
    assert!(is_closed(&mut destinations[1]).await);
}

/// Mientras el remitente no lee, nadie pide más respuesta. El plazo tiene que vencer igual.
#[tokio::test]
async fn a_sender_that_does_not_read_does_not_extend_the_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (receiver, store) = start(WebhookConfig {
        max_connections: 1,
        forward_timeout: SHORT,
        ..forwarding_to(&listener.local_addr().unwrap().to_string())
    })
    .await;
    let mut events = store.subscribe();
    let (sender, mut destination) = in_flight(&receiver, &listener).await;
    let began = Instant::now();
    let endless = tokio::spawn(async move {
        let head = "HTTP/1.1 200 OK\r\nContent-Length: 1000000000000\r\n\r\n";
        destination.write_all(head.as_bytes()).await.unwrap();
        while destination.write_all(&[b'x'; 64 * 1024]).await.is_ok() {}
    });
    let summary = ended(&mut events).await;
    assert!(failure(&summary).contains("500ms"), "{summary:?}");
    timeout(LIMIT, endless)
        .await
        .expect("sigue abierta")
        .unwrap();

    // El único hueco queda libre, sin esperar a los 30 segundos de `read_timeout`.
    let next = {
        let receiver = v4(&receiver);
        tokio::spawn(async move { send(receiver, &webhook()).await })
    };
    let (mut destination, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    read_request(&mut destination).await;
    destination.write_all(OK.as_bytes()).await.unwrap();
    assert_eq!(status(&next.await.unwrap()), 200);
    assert!(began.elapsed() < Duration::from_secs(5));
    drop(sender);
}

/// El plazo es del destino: si contestó a tiempo, el remitente puede leer a su ritmo.
#[tokio::test]
async fn a_slow_sender_gets_an_answer_that_arrived_in_time() {
    let body = "x".repeat(300_000);
    let answer = format!("HTTP/1.1 200 OK\r\nContent-Length: 300000\r\n\r\n{body}");
    let destination = Destination::start(&answer).await;
    let (receiver, _) = start(WebhookConfig {
        forward_timeout: SHORT,
        ..forwarding_to(&destination.addr.to_string())
    })
    .await;
    let mut sender = TcpStream::connect(v4(&receiver)).await.unwrap();
    sender.write_all(&webhook()).await.unwrap();
    sleep(SHORT * 2).await;
    assert!(read_all(&mut sender).await.ends_with(&body));
}

/// Con `chunked` hay un final explícito, y el remitente creería que tiene la respuesta entera.
#[tokio::test]
async fn a_cut_chunked_answer_does_not_look_complete() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (receiver, _) = start(WebhookConfig {
        forward_timeout: SHORT,
        ..forwarding_to(&listener.local_addr().unwrap().to_string())
    })
    .await;
    let (mut sender, mut destination) = in_flight(&receiver, &listener).await;
    let part = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n";
    destination.write_all(part.as_bytes()).await.unwrap();
    let answer = read_all(&mut sender).await;
    assert!(answer.ends_with("2\r\nab\r\n"), "{answer:?}");
}

/// No cabe en los búferes de Windows: si el destino no lee, no se puede terminar de enviar.
const LARGE: usize = 32 * 1024 * 1024;

/// Un webhook de tamaño `LARGE` del que el destino solo ha leído las cabeceras y quizá algo más. Devuelve
/// la respuesta que recibirá el remitente, la conexión con el destino y cuánto cuerpo ha leído.
async fn large_in_flight(
    receiver: &WebhookReceiver,
    listener: &TcpListener,
) -> (JoinHandle<Vec<u8>>, TcpStream, usize) {
    let addr = v4(receiver);
    let sender = tokio::spawn(async move {
        let mut client = TcpStream::connect(addr).await.unwrap();
        let body = vec![b'1'; LARGE];
        client.write_all(&request("/", JSON, &body)).await.unwrap();
        let mut answer = Vec::new();
        // Si se corta, puede ser con un error.
        let _ = client.read_to_end(&mut answer).await;
        answer
    });
    let (mut destination, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    let mut received = Vec::new();
    while split(&received).is_none() {
        assert_ne!(destination.read_buf(&mut received).await.unwrap(), 0);
    }
    let read = split(&received).unwrap().1.len();
    (sender, destination, read)
}

async fn start_large(limit: Duration) -> (WebhookReceiver, CaptureStore, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (receiver, store) = start(WebhookConfig {
        max_body_size: LARGE as u64,
        forward_timeout: limit,
        ..forwarding_to(&listener.local_addr().unwrap().to_string())
    })
    .await;
    (receiver, store, listener)
}

/// Contestan que lo aceptan antes de leerlo.
const EARLY: [&str; 4] = [
    "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n",
    "HTTP/1.1 202 Accepted\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n",
];

/// El remitente no volvería a enviar un webhook aceptado: antes tiene que estar entero en el destino.
#[tokio::test]
async fn an_early_success_waits_for_the_whole_webhook() {
    let (receiver, store, listener) = start_large(LIMIT * 3).await;
    let mut events = store.subscribe();
    for early in EARLY {
        let (sender, mut destination, mut read) = large_in_flight(&receiver, &listener).await;
        destination.write_all(early.as_bytes()).await.unwrap();
        sleep(Duration::from_millis(300)).await;
        assert!(!sender.is_finished(), "{early}");
        let mut buffer = vec![0; 1024 * 1024];
        while read < LARGE {
            let more = timeout(LIMIT, destination.read(&mut buffer)).await;
            let more = more.unwrap().unwrap_or(0);
            assert_ne!(more, 0, "{early}: solo llegaron {read} bytes");
            assert!(buffer[..more].iter().all(|&byte| byte == b'1'));
            read += more;
        }
        assert_eq!(read, LARGE);
        let answer = String::from_utf8(sender.await.unwrap()).unwrap();
        assert_eq!(status(&answer), status(early), "{answer}");
        assert_eq!(answer.contains("ok"), early.contains("ok"), "{answer}");
        let summary = ended(&mut events).await;
        assert_eq!(summary.state, ExchangeState::Completed);
        assert_eq!(summary.status, Some(status(early)));
        assert_eq!(summary.request_size, LARGE as u64);
    }
}

#[tokio::test]
async fn an_early_success_without_the_whole_webhook_is_a_failure() {
    for (hangs, expected) in [(false, 502), (true, 504)] {
        let limit = if hangs { SHORT } else { LIMIT };
        let (receiver, store, listener) = start_large(limit).await;
        let mut events = store.subscribe();
        for early in EARLY {
            let (sender, mut destination, _) = large_in_flight(&receiver, &listener).await;
            destination.write_all(early.as_bytes()).await.unwrap();
            if !hangs {
                sleep(Duration::from_millis(100)).await;
                drop(destination);
            }
            let answer = String::from_utf8(sender.await.unwrap()).unwrap();
            assert_eq!(status(&answer), expected, "{early}: {answer}");
            let summary = ended(&mut events).await;
            assert_eq!(summary.status, Some(expected));
            failure(&summary);
        }
    }

    // Un rechazo no promete nada, y quien rechaza no suele leer el resto.
    let (receiver, store, listener) = start_large(LIMIT).await;
    let mut events = store.subscribe();
    let (sender, mut destination, _) = large_in_flight(&receiver, &listener).await;
    let rejected = "HTTP/1.1 413 Nope\r\nContent-Length: 2\r\n\r\nno";
    destination.write_all(rejected.as_bytes()).await.unwrap();
    let answer = String::from_utf8(sender.await.unwrap()).unwrap();
    assert!(status(&answer) == 413 && answer.ends_with("no"), "{answer}");
    assert_eq!(ended(&mut events).await.state, ExchangeState::Completed);
}

/// Si no se leyera la respuesta hasta terminar de enviar, los dos se esperarían para siempre.
#[tokio::test]
async fn a_destination_can_answer_while_it_reads() {
    let (receiver, store, listener) = start_large(LIMIT * 3).await;
    let mut events = store.subscribe();
    for whole in [true, false] {
        let (sender, mut destination, read) = large_in_flight(&receiver, &listener).await;
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {LARGE}\r\n\r\n");
        destination.write_all(head.as_bytes()).await.unwrap();
        // El destino devuelve lo mismo que recibe, según le llega.
        let mut echoed = read;
        destination.write_all(&vec![b'1'; read]).await.unwrap();
        let mut buffer = vec![0; 256 * 1024];
        while echoed < if whole { LARGE } else { LARGE / 2 } {
            let more = destination.read(&mut buffer).await.unwrap();
            assert_ne!(more, 0);
            let echo = timeout(LIMIT, destination.write_all(&buffer[..more])).await;
            echo.expect("nadie lee la respuesta").unwrap();
            echoed += more;
        }
        drop(destination);
        let answer = sender.await.unwrap();
        let (_, body) = split(&answer).unwrap();
        assert_eq!(body.len() == LARGE, whole);
        let summary = ended(&mut events).await;
        assert_eq!(summary.state == ExchangeState::Completed, whole);
    }
}

/// hyper las acepta repetidas al recibirlas, pero no al enviarlas.
#[tokio::test]
async fn the_sender_gets_a_single_content_length() {
    for lengths in [
        "Content-Length: 2, 2\r\n",
        "Content-Length: 2\r\nContent-Length: 2\r\n",
        "Content-Length: 02\r\n",
        // Manda el `chunked` (RFC 9112 §6.3).
        "Content-Length: 9\r\nTransfer-Encoding: chunked\r\n",
    ] {
        let chunked = lengths.contains("chunked");
        let body = if chunked {
            "2\r\nok\r\n0\r\n\r\n"
        } else {
            "ok"
        };
        let destination =
            Destination::start(&format!("HTTP/1.1 200 OK\r\n{lengths}\r\n{body}")).await;
        let (receiver, store) = start(forwarding_to(&destination.addr.to_string())).await;
        let mut events = store.subscribe();
        let answer = send(v4(&receiver), &webhook()).await;
        assert_eq!(status(&answer), 200, "{lengths}");
        assert!(answer.ends_with(&format!("\r\n\r\n{body}")), "{answer}");
        let found: Vec<_> = answer
            .split("\r\n")
            .filter_map(|line| line.strip_prefix("Content-Length: "))
            .collect();
        assert_eq!(found, if chunked { vec![] } else { vec!["2"] }, "{answer}");
        assert_eq!(ended(&mut events).await.state, ExchangeState::Completed);
    }
}

/// En el proxy, un SSE que se corta ha terminado bien. Aquí lo ha cortado el receptor.
#[tokio::test]
async fn shutdown_does_not_complete_a_cut_event_stream() {
    for framing in ["Content-Length: 100\r\n", ""] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (receiver, store) =
            start(forwarding_to(&listener.local_addr().unwrap().to_string())).await;
        let mut events = store.subscribe();
        let (mut sender, mut destination) = in_flight(&receiver, &listener).await;
        let head = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n{framing}\r\n");
        destination.write_all(head.as_bytes()).await.unwrap();
        // Cada parte llega en cuanto la envía el destino, y no al terminar.
        let mut answer = Vec::new();
        for (part, end) in [("", "\r\n\r\n"), ("data: 1\n\n", "data: 1\n\n")] {
            destination.write_all(part.as_bytes()).await.unwrap();
            while !String::from_utf8_lossy(&answer).contains(end) {
                let read = timeout(LIMIT, sender.read_buf(&mut answer)).await;
                assert_ne!(read.expect("no llegó").unwrap(), 0);
            }
        }
        timeout(LIMIT, receiver.shutdown()).await.unwrap().unwrap();
        let summary = ended(&mut events).await;
        assert_eq!(summary.status, Some(200));
        failure(&summary);
        assert!(is_closed(&mut destination).await);
    }
}

/// Los campos finales no se reenvían, así que tampoco se pueden anunciar.
#[tokio::test]
async fn trailers_are_not_announced() {
    let mut destination = Destination::start(OK).await;
    let (receiver, _) = start(forwarding_to(&destination.addr.to_string())).await;
    for (chunks, expected) in [
        ("2\r\n{}\r\n", "\r\n\r\n2\r\n{}\r\n0\r\n\r\n"),
        ("", "\r\n\r\n"),
    ] {
        let sent = format!(
            "POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n{JSON}Trailer: X-Suma\r\n\
             Transfer-Encoding: chunked\r\n\r\n{chunks}0\r\nX-Suma: 1\r\n\r\n"
        );
        assert_eq!(status(&send(v4(&receiver), sent.as_bytes()).await), 200);
        let received = String::from_utf8(destination.received().await).unwrap();
        assert!(received.ends_with(expected), "{received}");
        let lower = received.to_lowercase();
        assert!(
            !lower.contains("trailer") && !lower.contains("x-suma"),
            "{received}"
        );
    }
}
