//! Un webhook que llega al receptor a través del proxy deja dos filas: la del proxy y la del receptor.
//! Lo que se tapa de la respuesta lo deciden en las dos las cabeceras que envió el destino, también las
//! que nombra `Connection`, que el receptor quita antes de contestar al proxy.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use proxy_core::{
    CaptureConfig, CaptureStore, ExchangeState, Proxy, ProxyConfig, WebhookConfig, WebhookReceiver,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(10);
const LOOPBACK: &str = "127.0.0.1:0";
const JSON: &str = r#"{"token":"s3cr3t"}"#;
const HIDDEN: &str = r#"{"token":"******"}"#;

async fn within<T>(what: &str, action: impl Future<Output = T>) -> T {
    let result = timeout(LIMIT, action).await;
    result.unwrap_or_else(|_| panic!("no terminó: {what}"))
}

/// Un proxy y un receptor con la misma captura.
struct Running {
    store: CaptureStore,
    proxy: Proxy,
    receiver: WebhookReceiver,
}

impl Running {
    async fn start(destination: SocketAddr) -> Self {
        let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
        let config = WebhookConfig {
            port: 0,
            forward_to: Some(destination.to_string().parse().unwrap()),
            ..WebhookConfig::default()
        };
        let receiver = WebhookReceiver::start(config, store.clone()).await.unwrap();
        let proxy = Proxy::start_with(
            LOOPBACK.parse().unwrap(),
            ProxyConfig::default(),
            store.clone(),
        )
        .await
        .unwrap();
        Self {
            store,
            proxy,
            receiver,
        }
    }

    async fn connect(&self) -> TcpStream {
        TcpStream::connect(self.proxy.local_addr()).await.unwrap()
    }

    /// Envía un webhook por el proxy y devuelve las cabeceras y el cuerpo de la respuesta.
    async fn send(&self, client: &mut TcpStream, method: &str) -> (String, String) {
        let request = format!(
            "{method} http://127.0.0.1:{}/pagos HTTP/1.1\r\nHost: a\r\n\
             Content-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}",
            self.receiver.port()
        );
        client.write_all(request.as_bytes()).await.unwrap();
        read_message(client).await
    }

    /// Lo que guardan de la respuesta la fila del proxy y la del receptor.
    async fn captured(&self) -> [String; 2] {
        within("las capturas", async {
            while self
                .store
                .list_summaries()
                .iter()
                .any(|row| row.state == ExchangeState::InProgress)
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        let rows = self.store.list_summaries();
        assert_eq!(rows.len(), 2, "{rows:?}");
        [false, true].map(|webhook| {
            let row = rows.iter().find(|row| row.webhook == webhook).unwrap();
            assert_eq!(row.state, ExchangeState::Completed);
            let body = self.store.get_detail(row.id).unwrap().response_body;
            String::from_utf8(body.preview().to_vec()).unwrap()
        })
    }

    async fn shutdown(self) {
        within("el proxy", self.proxy.shutdown()).await.unwrap();
        within("el receptor", self.receiver.shutdown())
            .await
            .unwrap();
    }
}

async fn read_message(stream: &mut TcpStream) -> (String, String) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(within("las cabeceras", stream.read_u8()).await.unwrap());
    }
    let head = String::from_utf8(head).unwrap().to_lowercase();
    let size = head.split("content-length: ").nth(1).unwrap();
    let mut body = vec![0; size.lines().next().unwrap().parse().unwrap()];
    within("el cuerpo", stream.read_exact(&mut body))
        .await
        .unwrap();
    (head, String::from_utf8(body).unwrap())
}

/// Un destino que contesta a cada webhook con lo siguiente que se le pase.
async fn destination() -> (SocketAddr, mpsc::UnboundedSender<String>) {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (answers, mut next) = mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        while let Some(answer) = next.recv().await {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_message(&mut stream).await;
            stream.write_all(answer.as_bytes()).await.unwrap();
        }
    });
    (addr, answers)
}

fn response(headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\n{headers}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn a_token_is_hidden_when_connection_names_its_content_type() {
    let (addr, answers) = destination().await;
    let running = Running::start(addr).await;
    let headers = "Connection: Content-Type\r\nContent-Type: application/json";
    answers.send(response(headers, JSON)).unwrap();

    let (head, body) = running.send(&mut running.connect().await, "POST").await;
    // El cliente recibe el cuerpo tal cual y sin la cabecera, que era solo para el receptor.
    assert_eq!(body, JSON);
    assert!(!head.contains("content-type"), "{head}");

    assert_eq!(running.captured().await, [HIDDEN, HIDDEN]);
    // La fila enseña las cabeceras que recibió el proxy.
    for row in running.store.list_summaries() {
        let detail = running.store.get_detail(row.id).unwrap();
        let shown = detail
            .response_headers
            .iter()
            .any(|header| header.name == "content-type");
        assert_eq!(shown, row.webhook, "{row:?}");
    }
    running.shutdown().await;
}

/// Cada respuesta se tapa por sus cabeceras, y no por las de otra que haya pasado antes entre el proxy y
/// el mismo receptor.
#[tokio::test]
async fn each_response_is_hidden_by_its_own_headers() {
    let (addr, answers) = destination().await;
    let running = Running::start(addr).await;
    let mut client = running.connect().await;
    let events = format!("data: {JSON}\n\n");
    let hidden_events = format!("data: {HIDDEN}\n\n");
    let form = "application/x-www-form-urlencoded";
    for (headers, body, expected) in [
        ("Content-Type: text/plain", JSON, JSON),
        ("Content-Type: application/json", JSON, HIDDEN),
        (
            &format!("Content-Type: {form}"),
            "token=s3cr3t&a=1",
            "token=******&a=1",
        ),
        ("Content-Type: text/event-stream", &events, &hidden_events),
        // Está comprimido y no se puede leer: no se guarda.
        (
            "Content-Type: application/json\r\nContent-Encoding: x",
            JSON,
            "",
        ),
        ("X-Otra: 1", JSON, JSON),
        ("Content-Type: application/json", JSON, HIDDEN),
    ] {
        running.store.clear();
        let headers = format!("Connection: Content-Type, Content-Encoding\r\n{headers}");
        answers.send(response(&headers, body)).unwrap();
        let (_, received) = running.send(&mut client, "POST").await;
        assert_eq!(received, body);
        assert_eq!(running.captured().await, [expected, expected], "{headers}");
    }

    // Las respuestas propias del receptor siguen llegando después de una del destino.
    running.store.clear();
    let (head, body) = running.send(&mut client, "PUT").await;
    assert!(head.starts_with("http/1.1 405"), "{head}");
    assert_eq!(running.captured().await, [body.as_str(), &body]);
    running.shutdown().await;
}

/// A la vez, cada fila se queda con el formato de su respuesta.
#[tokio::test(flavor = "multi_thread")]
async fn simultaneous_responses_do_not_share_their_format() {
    const WEBHOOKS: usize = 40;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let running = Running::start(listener.local_addr().unwrap()).await;
    tokio::spawn(async move {
        for turn in 0..WEBHOOKS {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (kind, body) = if turn % 2 == 0 {
                ("application/json", JSON)
            } else {
                ("application/x-www-form-urlencoded", "token=s3cr3t")
            };
            let headers = format!("Connection: Content-Type\r\nContent-Type: {kind}");
            tokio::spawn(async move {
                read_message(&mut stream).await;
                let answer = response(&headers, body);
                stream.write_all(answer.as_bytes()).await.unwrap();
            });
        }
    });
    let running = Arc::new(running);
    let clients: Vec<_> = (0..4)
        .map(|_| {
            let running = running.clone();
            tokio::spawn(async move {
                let mut client = running.connect().await;
                for _ in 0..WEBHOOKS / 4 {
                    running.send(&mut client, "POST").await;
                }
            })
        })
        .collect();
    for client in clients {
        within("un cliente", client).await.unwrap();
    }
    let running = Arc::into_inner(running).unwrap();
    let store = running.store.clone();
    running.shutdown().await;

    let rows = store.list_summaries();
    assert_eq!(rows.len(), 2 * WEBHOOKS);
    for row in rows {
        let body = store.get_detail(row.id).unwrap().response_body;
        let body = str::from_utf8(body.preview()).unwrap();
        assert!([HIDDEN, "token=******"].contains(&body), "{body}: {row:?}");
    }
}
