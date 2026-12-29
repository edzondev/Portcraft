//! Tráfico sintético determinista. Los cuerpos solo se generan al abrir el detalle.
use std::time::{Duration, Instant};

use crate::traffic::{
    BODY_LIMIT, DetailFuture, ExchangeState, TrafficSource, UiBody, UiExchangeDetail,
    UiExchangeSummary, UiMessage,
};

/// Filas iniciales, y también las que conserva la interfaz.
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

impl TrafficSource for Fixture {
    /// Todas las filas iniciales de una vez y después una por segundo.
    fn poll(&mut self) -> Vec<UiExchangeSummary> {
        let count = match self.last_poll {
            None => ROWS,
            Some(last) if last.elapsed() >= Duration::from_secs(1) => 1,
            Some(_) => return Vec::new(),
        };
        self.last_poll = Some(Instant::now());
        self.take_batch(count)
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

    fn clear(&mut self) {}
}

impl Fixture {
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
                let bytes = if matches!(status, 101 | 304) {
                    0
                } else if id.is_multiple_of(97) {
                    2_097_152
                } else if path == "/v1/orders" {
                    order(status == 201).len()
                } else {
                    256 + (id * 197 % 3600) as usize
                };
                UiExchangeSummary {
                    id,
                    status: Some(status),
                    bytes,
                    stream: match path.as_str() {
                        "/_next/webpack-hmr" => Some("WS"),
                        "/v1/chat/completions" => Some("SSE"),
                        _ => None,
                    },
                    path,
                    app: Some(
                        match id % 11 {
                            0 => "curl.exe",
                            1..=3 => "chrome.exe",
                            _ => "node.exe",
                        }
                        .into(),
                    ),
                    scheme: if host.starts_with("localhost:") {
                        "http"
                    } else {
                        "https"
                    }
                    .into(),
                    host: host.into(),
                    method: method.into(),
                    millis: Some(12 + id * 47 % 601),
                    state: ExchangeState::Completed,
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
        if row.path == "/v1/orders" && row.bytes < 1024 {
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
                "content-type: application/json\ncontent-length: {}\nserver: studio-fixture\nx-request-id: req_{id:06}\nx-runtime: {} ms\nconnection: keep-alive",
                row.bytes, millis
            ),
            body,
        );
        [request, response]
    }
}
