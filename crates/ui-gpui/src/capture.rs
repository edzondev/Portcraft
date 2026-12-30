//! Adaptador entre la captura de `proxy-core` y el modelo de la interfaz.
#[cfg(test)]
mod tests;

use std::mem;

use proxy_core::{CaptureEvent, CaptureStore, CapturedBody, ExchangeId, ExchangeSummary, Header};
use tokio::sync::broadcast::{Receiver, error::TryRecvError};

use crate::traffic::{
    BODY_LIMIT, DetailFuture, TrafficSource, UiBody, UiExchangeDetail, UiExchangeSummary, UiMessage,
};

/// Eventos que se procesan de una vez, para que una ráfaga no detenga el hilo de UI.
const BATCH: usize = 1024;

pub struct Capture {
    store: CaptureStore,
    events: Receiver<CaptureEvent>,
    /// Lo que ya estaba en el store al suscribirse y aún no se ha entregado.
    snapshot: Vec<UiExchangeSummary>,
    /// Los intercambios desde este id todavía no han llegado a la interfaz.
    next_id: u64,
}

impl Capture {
    pub fn new(store: CaptureStore) -> Self {
        let mut capture = Self {
            events: store.subscribe(),
            store,
            snapshot: Vec::new(),
            next_id: 0,
        };
        capture.resync();
        capture
    }
}

impl TrafficSource for Capture {
    /// Vuelve a empezar desde el contenido del store. Se suscribe antes de leerlo: un cambio
    /// entre los dos pasos llega repetido, pero no se pierde.
    fn resync(&mut self) {
        self.events = self.store.subscribe();
        self.snapshot = self.store.list_summaries().into_iter().map(row).collect();
        if let Some(last) = self.snapshot.last() {
            self.next_id = self.next_id.max(last.id.saturating_add(1));
        }
    }

    fn poll(&mut self) -> Vec<UiExchangeSummary> {
        let mut rows = mem::take(&mut self.snapshot);
        for _ in 0..BATCH {
            match self.events.try_recv() {
                Ok(CaptureEvent::Started(summary)) => {
                    self.next_id = self.next_id.max(summary.id.0.saturating_add(1));
                    rows.push(row(summary));
                }
                Ok(CaptureEvent::Completed(summary) | CaptureEvent::Failed(summary)) => {
                    // Si no se entregó su `Started`, es de antes de limpiar y no debe reaparecer.
                    if summary.id.0 < self.next_id {
                        rows.push(row(summary));
                    }
                }
                Err(TryRecvError::Lagged(_)) => {
                    self.resync();
                    rows.append(&mut self.snapshot);
                }
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            }
        }
        rows
    }

    fn detail(&self, row: &UiExchangeSummary) -> DetailFuture {
        let store = self.store.clone();
        let id = ExchangeId(row.id);
        Box::pin(async move {
            let detail = store.get_detail(id)?;
            Some(UiExchangeDetail {
                request: message(&detail.request_headers, &detail.request_body).await,
                response: message(&detail.response_headers, &detail.response_body).await,
            })
        })
    }

    fn clear(&mut self) {
        self.store.clear();
        // Descarta también los eventos pendientes de lo que se acaba de borrar.
        self.resync();
    }
}

fn scheme(protocol: &str) -> &'static str {
    let name = protocol.split('/').next().unwrap_or_default();
    if name.eq_ignore_ascii_case("https") {
        "https"
    } else {
        "http"
    }
}

fn row(summary: ExchangeSummary) -> UiExchangeSummary {
    UiExchangeSummary {
        id: summary.id.0,
        // Hoy protocol solo expresa la versión HTTP. Al integrar MITM usar
        // summary.scheme.to_string() aquí: la versión por sí sola no indica TLS.
        scheme: scheme(&summary.protocol.to_string()).to_owned(),
        // El proxy no averigua qué programa hizo la petición ni distingue los streams.
        app: None,
        stream: None,
        method: summary.method,
        host: summary.host,
        path: summary.path,
        status: summary.status,
        bytes: to_usize(summary.response_size),
        millis: summary.duration_ms,
        state: summary.state,
    }
}

async fn message(headers: &[Header], body: &CapturedBody) -> UiMessage {
    let start = match body.read(0, BODY_LIMIT).await {
        Ok(start) => start,
        // Se descartó mientras se leía o SQLite no pudo guardarlo: queda lo que hay en memoria.
        Err(_) => body.preview().to_vec(),
    };
    UiMessage {
        headers: headers
            .iter()
            .map(|header| format!("{}: {}", header.name, header.value))
            .collect::<Vec<_>>()
            .join("\n"),
        body: UiBody::new(&start, to_usize(body.size()), body.is_truncated()),
    }
}

fn to_usize(size: u64) -> usize {
    usize::try_from(size).unwrap_or(usize::MAX)
}
