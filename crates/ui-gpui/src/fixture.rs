//! Tráfico sintético determinista. Los cuerpos solo se generan al abrir el detalle.
use crate::traffic::{TrafficSource, UiExchangeDetail, UiExchangeSummary, UiMessage};

#[derive(Default)]
pub struct Fixture {
    next: u64,
}

const ROUTES: &[(&str, &str, &str, u16)] = &[
    ("GET", "localhost:3000", "/dashboard", 200),
    ("GET", "localhost:5173", "/src/main.ts", 304),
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
];

impl TrafficSource for Fixture {
    fn take_batch(&mut self, limit: usize) -> Vec<UiExchangeSummary> {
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
                let bytes = if status == 304 {
                    0
                } else if id.is_multiple_of(97) {
                    2_097_152
                } else {
                    256 + (id * 197 % 3600) as usize
                };
                UiExchangeSummary {
                    id,
                    path,
                    status,
                    bytes,
                    scheme: if host.starts_with("localhost:") {
                        "http"
                    } else {
                        "https"
                    }
                    .into(),
                    host: host.into(),
                    method: method.into(),
                    millis: 12 + id * 47 % 601,
                }
            })
            .collect()
    }

    fn detail(&self, row: &UiExchangeSummary) -> UiExchangeDetail {
        let id = row.id;
        let host = &row.host;
        let body = if matches!(row.method.as_str(), "POST" | "PATCH" | "PUT") {
            format!(
                r#"{{
  "customer": "cus_{id:06}",
  "currency": "usd",
  "plan": {{
    "sku": "plan-pro",
    "quantity": {},
    "unit_price": 2400
  }},
  "source": "dashboard"
}}"#,
                u8::from(row.status != 422)
            )
        } else {
            String::new()
        };
        let request = UiMessage {
            headers: format!(
                "host: {host}\naccept: application/json\ncontent-type: application/json\ncontent-length: {}\nuser-agent: Portcraft/Studio\nx-request-id: req_{id:06}\ncache-control: no-cache",
                body.len()
            ),
            body,
        };
        let result = match row.status {
            422 => "invalid_quantity",
            403 => "forbidden",
            404 => "not_found",
            500.. => "service_unavailable",
            _ => "success",
        };
        let mut body = String::new();
        if row.bytes > 0 {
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
                row.status, row.millis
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
        let response = UiMessage {
            headers: format!(
                "content-type: application/json\ncontent-length: {}\nserver: studio-fixture\nx-request-id: req_{id:06}\nx-runtime: {} ms\nconnection: keep-alive",
                row.bytes, row.millis
            ),
            body,
        };
        UiExchangeDetail { request, response }
    }
}
