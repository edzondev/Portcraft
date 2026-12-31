//! Tráfico sintético determinista. Los cuerpos solo se generan al abrir el detalle.
use std::time::{Duration, Instant, SystemTime};

use crate::traffic::{
    BODY_LIMIT, Changes, Content, ContentFuture, DetailFuture, Direction, Exchange, ExchangeState,
    MessageKind, MessagesFuture, StreamKind, StreamMessage, StreamMessages, TrafficSource, UiBody,
    UiExchangeDetail, UiExchangeSummary, UiMessage,
};

/// Filas iniciales.
pub const ROWS: usize = 10_000;

#[derive(Default)]
pub struct Fixture {
    next: u64,
    last_poll: Option<Instant>,
}

const ROUTES: &[(&str, &str, &str, u16)] = &[
    ("GET", "localhost:3000", "/dashboard", 200),
    ("GET", "localhost:3000", "/_next/webpack-hmr", 101),
    ("GET", "api.clerk.com", "/v1/sessions", 200),
    ("GET", "localhost:8787", "/v1/projects?limit=20", 200),
    ("GET", "localhost:3000", "/api/avatar", 404),
    ("POST", "api.openai.com", "/v1/chat/completions", 200),
    ("POST", "oauth2.googleapis.com", "/token", 200),
    ("POST", "localhost:8787", "/v1/orders", 422),
    ("POST", "localhost:3000", "/api/webhooks/stripe", 200),
    ("GET", "api.stripe.com", "/v1/payment_intents", 200),
    ("POST", "localhost:8787", "/hooks/github", 202),
    ("PATCH", "api.github.com", "/repos/studio/issues", 503),
    ("DELETE", "localhost:3000", "/api/sessions", 403),
    ("PUT", "localhost:5173", "/assets/catalog", 201),
    ("GET", "api.github.com", "/users/portcraft", 200),
    ("POST", "localhost:8787", "/v1/orders", 201),
    ("GET", "localhost:3000", "/api/metrics", 500),
    ("GET", "localhost:6006", "/stories/index.json", 304),
    ("GET", "api.deepgram.com", "/v1/listen", 200),
];

fn order(paid: bool) -> String {
    let (status, quantity, total, outcome) = if paid {
        (
            "paid",
            1,
            2400,
            "\"payment\": \"pi_3QxK\",\n  \"receipt_sent\": true",
        )
    } else {
        (
            "rejected",
            0,
            0,
            "\"error\": \"invalid_quantity\",\n  \"retryable\": false",
        )
    };
    format!(
        r#"{{
  "id": "ord_9fA2x7",
  "status": "{status}",
  "customer": "cus_Qx81Lm",
  "currency": "usd",
  "plan": {{
    "sku": "plan-pro",
    "quantity": {quantity},
    "unit_price": 2400
  }},
  "total": {total},
  {outcome},
  "livemode": false
}}"#
    )
}

/// Respuesta de un modelo, palabra a palabra.
fn completion(id: u64) -> String {
    let answer = "A webhook is an HTTP request that a service sends to your server when \
        something happens, so you do not have to keep asking for changes.";
    let mut body = String::new();
    for word in answer.split_inclusive(' ') {
        body.push_str(&format!(
            "data: {{\"id\":\"chatcmpl-{id:06}\",\"choices\":[{{\"delta\":{{\"content\":\"{word}\"}}}}]}}\n\n"
        ));
    }
    body.push_str("data: [DONE]\n\n");
    body
}

impl TrafficSource for Fixture {
    /// Todas las filas iniciales de una vez y después una por segundo.
    fn poll(&mut self) -> Changes {
        let count = match self.last_poll {
            None => ROWS,
            Some(last) if last.elapsed() >= Duration::from_secs(1) => 1,
            Some(_) => return Changes::default(),
        };
        self.last_poll = Some(Instant::now());
        Changes {
            rows: self.take_batch(count),
            gone: Vec::new(),
        }
    }

    fn detail(&self, row: &UiExchangeSummary) -> DetailFuture {
        let row = row.clone();
        Box::pin(async move {
            let [request, response] = Fixture::messages(&row).map(|(headers, body)| {
                let start = &body.as_bytes()[..body.len().min(BODY_LIMIT)];
                UiMessage {
                    headers,
                    body: UiBody::new(start, body.len(), false),
                }
            });
            Some(UiExchangeDetail { request, response })
        })
    }

    fn content(&self, row: &UiExchangeSummary) -> ContentFuture {
        let row = row.clone();
        Box::pin(async move {
            let content = Fixture::messages(&row).map(|(headers, body)| Content {
                headers,
                size: body.len(),
                body: body.into_bytes(),
                incomplete: false,
            });
            Some(Exchange { row, content })
        })
    }

    fn stream_messages(&self, row: &UiExchangeSummary, from: u64) -> MessagesFuture {
        let row = row.clone();
        Box::pin(async move {
            let mut messages = Fixture::stream(&row);
            messages.retain(|message| message.index >= from);
            Some(StreamMessages {
                dropped: 0,
                messages,
            })
        })
    }

    fn clear(&mut self) {}
}

impl Fixture {
    /// Lo que un servidor de desarrollo habla con la página, o los eventos de una respuesta.
    fn stream(row: &UiExchangeSummary) -> Vec<StreamMessage> {
        use Direction::{Received, Sent};
        let messages: Vec<(Direction, MessageKind, String)> = match row.stream {
            Some(StreamKind::WebSocket) => (0..12)
                .flat_map(|build| {
                    let hash = (row.id + build) * 2_654_435_761 % 0xffff_ffff;
                    let latency = 40 + hash % 300;
                    let built = format!(r#"{{"action":"built","hash":"{hash:08x}","errors":[]}}"#);
                    let report = format!(r#"{{"event":"hmr-latency","latency":{latency}}}"#);
                    [
                        (
                            Received,
                            MessageKind::Text,
                            r#"{"action":"building"}"#.to_owned(),
                        ),
                        (Received, MessageKind::Text, built),
                        (Sent, MessageKind::Text, report),
                        (Received, MessageKind::Ping, String::new()),
                        (Sent, MessageKind::Pong, String::new()),
                    ]
                })
                .chain([
                    (
                        Received,
                        MessageKind::Close(Some(1001)),
                        "restarting".to_owned(),
                    ),
                    (Sent, MessageKind::Close(Some(1001)), String::new()),
                ])
                .collect(),
            Some(StreamKind::ServerSentEvents) => completion(row.id)
                .split("\n\n")
                .filter_map(|event| event.strip_prefix("data: "))
                .map(|data| {
                    let kind = MessageKind::Event {
                        name: None,
                        id: None,
                    };
                    (Received, kind, data.to_owned())
                })
                .collect(),
            None => Vec::new(),
        };
        // Repartidos en lo que duró el intercambio.
        let millis = row.millis.unwrap_or_default();
        let count = messages.len() as u64;
        (0..)
            .zip(messages)
            .map(|(index, (direction, kind, data))| StreamMessage {
                index,
                at: row.started_at + Duration::from_millis(millis * index / count),
                direction,
                kind,
                size: data.len() as u64,
                data: data.into(),
            })
            .collect()
    }

    pub fn take_batch(&mut self, limit: usize) -> Vec<UiExchangeSummary> {
        (0..limit)
            .map(|_| {
                let (method, host, path, status) = ROUTES[self.next as usize % ROUTES.len()];
                self.next += 1;
                let id = self.next;
                let path = match path {
                    "/api/avatar" | "/v1/sessions" | "/v1/payment_intents" => {
                        format!("{path}/{id:06}")
                    }
                    _ => path.to_owned(),
                };
                let stream = match path.as_str() {
                    "/_next/webpack-hmr" => Some(StreamKind::WebSocket),
                    "/v1/chat/completions" => Some(StreamKind::ServerSentEvents),
                    _ => None,
                };
                let bytes = if matches!(status, 101 | 304) {
                    0
                } else if stream.is_some() {
                    completion(id).len()
                } else if id.is_multiple_of(97) {
                    2_097_152
                } else if path == "/v1/orders" {
                    order(status == 201).len()
                } else {
                    256 + (id * 197 % 3600) as usize
                };
                UiExchangeSummary {
                    id,
                    started_at: SystemTime::UNIX_EPOCH,
                    status: Some(status),
                    bytes,
                    stream,
                    app: Some(
                        match id % 11 {
                            0 => "curl.exe",
                            1..=3 => "chrome.exe",
                            _ => "node.exe",
                        }
                        .into(),
                    ),
                    scheme: if stream == Some(StreamKind::WebSocket) {
                        "ws"
                    } else if host.starts_with("localhost:") {
                        "http"
                    } else {
                        "https"
                    }
                    .into(),
                    host: host.into(),
                    method: method.into(),
                    millis: Some(12 + id * 47 % 601),
                    state: ExchangeState::Completed,
                    // El pedido que se aceptó repite el que se rechazó ocho filas antes.
                    replay_of: (path == "/v1/orders" && status == 201).then(|| id - 8),
                    from_webhook: matches!(path.as_str(), "/api/webhooks/stripe" | "/hooks/github"),
                    path,
                }
            })
            .collect()
    }

    /// Cabeceras y cuerpo enteros de la petición y de la respuesta.
    pub fn messages(row: &UiExchangeSummary) -> [(String, String); 2] {
        let id = row.id;
        let host = &row.host;
        let status = row.status.unwrap_or_default();
        let millis = row.millis.unwrap_or_default();
        let body = if matches!(row.method.as_str(), "POST" | "PATCH" | "PUT") {
            format!(
                r#"{{
  "customer": "cus_Qx81Lm",
  "currency": "usd",
  "plan": {{
    "sku": "plan-pro",
    "quantity": {},
    "unit_price": 2400
  }},
  "coupon": "WINTER26",
  "metadata": {{
    "source": "dashboard",
    "trial": false
  }},
  "confirm": true
}}"#,
                u8::from(status != 422)
            )
        } else {
            String::new()
        };
        let request = (
            format!(
                "content-type: application/json\nauthorization: Bearer test-••••4f2a\nidempotency-key: 7c1e-{id:04}-ord\nhost: {host}\naccept: application/json\ncontent-length: {}\nuser-agent: Portcraft/Studio\nx-request-id: req_{id:06}\ncache-control: no-cache",
                body.len()
            ),
            body,
        );
        let result = match status {
            422 => "invalid_quantity",
            403 => "forbidden",
            404 => "not_found",
            500.. => "service_unavailable",
            _ => "success",
        };
        let mut body = String::new();
        let mut content_type = "application/json";
        if row.stream == Some(StreamKind::ServerSentEvents) {
            content_type = "text/event-stream";
            body = completion(id);
        } else if row.path == "/v1/orders" && row.bytes < 1024 {
            body = order(status == 201);
        } else if row.bytes > 0 {
            body = format!(
                r#"{{
  "id": "req_{id:06}",
  "status": {},
  "result": "{result}",
  "duration_ms": {},
  "meta": {{
    "region": "local",
    "cached": false
  }},
  "events": ["#,
                status, millis
            );
            let end = "\n  ]\n}";
            let event = "\n    {\"stage\": \"dispatch\", \"attempt\": 1},";
            let tail = "\n    {\"stage\": \"complete\"}";
            let remaining = row
                .bytes
                .saturating_sub(body.len() + tail.len() + end.len());
            body.reserve(remaining + tail.len() + end.len());
            for _ in 0..remaining / event.len() {
                body.push_str(event);
            }
            body.push_str(tail);
            body.extend(std::iter::repeat_n(' ', remaining % event.len()));
            body.push_str(end);
        }
        let response = (
            format!(
                "content-type: {content_type}\ncontent-length: {}\nserver: studio-fixture\nx-request-id: req_{id:06}\nx-runtime: {} ms\nconnection: keep-alive",
                row.bytes, millis
            ),
            body,
        );
        [request, response]
    }
}
