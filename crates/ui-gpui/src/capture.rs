//! Adaptador entre la captura de `proxy-core` y el modelo de la interfaz.
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
};

use proxy_core::{
    CaptureEvent, CaptureStore, CapturedBody, ExchangeId, ExchangeSummary, Header, Scheme,
};
use tokio::sync::broadcast::{Receiver, error::TryRecvError};

use crate::traffic::{
    BODY_LIMIT, Changes, Content, ContentFuture, DetailFuture, Discarded, Exchange, ExchangeState,
    MessagesFuture, StreamKind, TrafficSource, UiBody, UiExchangeDetail, UiExchangeSummary,
    UiMessage,
};

/// Eventos que se procesan de una vez, para que una ráfaga no detenga el hilo de UI.
const BATCH: usize = 1024;

pub struct Capture {
    store: CaptureStore,
    events: Receiver<CaptureEvent>,
    /// Lo que ya estaba en el store al suscribirse y aún no se ha entregado.
    snapshot: Changes,
    /// Ids de los que se han entregado y siguen en el store, para saber cuáles faltan en una lista
    /// nueva si se pierde el aviso de que se descartaron.
    listed: BTreeSet<u64>,
    /// Los anteriores se descartaron al limpiar.
    first_id: ExchangeId,
    /// Lo último que se entregó de los que siguen en curso, por id. El store no avisa de que ha
    /// empezado una respuesta ni de cada mensaje de un stream.
    open: BTreeMap<u64, UiExchangeSummary>,
}

impl Capture {
    pub fn new(store: CaptureStore) -> Self {
        let mut capture = Self {
            events: store.subscribe(),
            store,
            snapshot: Changes::default(),
            listed: BTreeSet::new(),
            first_id: ExchangeId(0),
            open: BTreeMap::new(),
        };
        capture.resync();
        capture
    }

    /// Añade a `rows` los intercambios en curso que han cambiado desde que se entregaron.
    fn follow(&mut self, rows: &mut Vec<UiExchangeSummary>) {
        for row in rows.iter() {
            if row.in_progress() {
                self.open.insert(row.id, row.clone());
            } else {
                self.open.remove(&row.id);
            }
        }
        self.open.retain(|&id, delivered| {
            let Some(summary) = self.store.get_summary(ExchangeId(id)) else {
                return false;
            };
            let current = row(summary);
            if current != *delivered {
                rows.push(current.clone());
                *delivered = current;
            }
            delivered.in_progress()
        });
    }
}

impl TrafficSource for Capture {
    /// Vuelve a empezar desde el contenido del store. Se suscribe antes de leerlo: un cambio
    /// entre los dos pasos llega repetido, pero no se pierde.
    fn resync(&mut self) {
        self.events = self.store.subscribe();
        self.open.clear();
        let rows: Vec<_> = self.store.list_summaries().into_iter().map(row).collect();
        let kept = rows.iter().map(|row| row.id).collect();
        let before = mem::replace(&mut self.listed, kept);
        // Lo que faltaba por entregar se sustituye, pero lo que ya se sabía descartado no.
        self.snapshot.gone.extend(before.difference(&self.listed));
        self.snapshot.rows = rows;
    }

    fn poll(&mut self) -> Changes {
        let mut changes = mem::take(&mut self.snapshot);
        for _ in 0..BATCH {
            match self.events.try_recv() {
                Ok(
                    CaptureEvent::Started(summary)
                    | CaptureEvent::Completed(summary)
                    | CaptureEvent::Failed(summary),
                ) => {
                    // Los que estaban en curso al limpiar todavía avisan de que han terminado.
                    if summary.id >= self.first_id {
                        self.listed.insert(summary.id.0);
                        changes.rows.push(row(summary));
                    }
                }
                Ok(CaptureEvent::Discarded(ids)) => {
                    for ExchangeId(id) in ids {
                        self.listed.remove(&id);
                        changes.gone.push(id);
                    }
                }
                Err(TryRecvError::Lagged(_)) => {
                    self.resync();
                    changes.rows.append(&mut self.snapshot.rows);
                    changes.gone.append(&mut self.snapshot.gone);
                }
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            }
        }
        self.follow(&mut changes.rows);
        changes
    }

    fn protect(&self, ids: &[u64]) {
        let ids: Vec<_> = ids.iter().copied().map(ExchangeId).collect();
        self.store.protect(&ids);
    }

    fn discarded(&self) -> Discarded {
        self.store.discarded()
    }

    fn detail(&self, row: &UiExchangeSummary) -> DetailFuture {
        let store = self.store.clone();
        let id = ExchangeId(row.id);
        Box::pin(async move {
            let detail = store.load_detail(id).await?;
            Some(UiExchangeDetail {
                request: message(&detail.request_headers, &detail.request_body).await,
                response: message(&detail.response_headers, &detail.response_body).await,
            })
        })
    }

    fn content(&self, row: &UiExchangeSummary) -> ContentFuture {
        let store = self.store.clone();
        let id = ExchangeId(row.id);
        Box::pin(async move {
            let detail = store.load_detail(id).await?;
            let mut request = content(&detail.request_headers, &detail.request_body).await;
            // Todavía se está enviando. Que no haya una respuesta ya lo dice el estado.
            request.incomplete |= detail.request_body.is_pending();
            let mut response = content(&detail.response_headers, &detail.response_body).await;
            let summary = detail.summary;
            // Unos eventos no tienen otro final que dejar de escucharlos. Si no falló nada, lo que se
            // recibió es todo lo que hay.
            if summary.stream == Some(StreamKind::ServerSentEvents)
                && summary.state == ExchangeState::Completed
            {
                response.incomplete = response.body.len() < response.size;
            }
            Some(Exchange {
                row: self::row(summary),
                content: [request, response],
            })
        })
    }

    fn stream_messages(&self, row: &UiExchangeSummary, from: u64) -> MessagesFuture {
        let store = self.store.clone();
        let id = ExchangeId(row.id);
        // Copiar los mensajes de un stream con mucho tráfico puede llevar milisegundos, y leerlos de
        // disco, más.
        Box::pin(async move { store.load_messages(id, from).await })
    }

    fn clear(&mut self) {
        self.first_id = self.store.clear();
        // Descarta también los eventos pendientes de lo que se acaba de borrar.
        self.resync();
    }
}

pub fn row(summary: ExchangeSummary) -> UiExchangeSummary {
    UiExchangeSummary {
        id: summary.id.0,
        started_at: summary.started_at,
        scheme: match (summary.stream, summary.scheme) {
            (Some(StreamKind::WebSocket), Scheme::Http) => "ws".to_owned(),
            (Some(StreamKind::WebSocket), Scheme::Https) => "wss".to_owned(),
            (_, scheme) => scheme.to_string(),
        },
        // El proxy no averigua qué programa hizo la petición.
        app: None,
        stream: summary.stream,
        method: summary.method,
        host: summary.host,
        path: summary.path,
        status: summary.status,
        bytes: to_usize(summary.response_size),
        millis: summary.duration_ms,
        state: summary.state,
        replay_of: summary.replay_of.map(|id| id.0),
        from_webhook: summary.webhook,
    }
}

async fn message(headers: &[Header], body: &CapturedBody) -> UiMessage {
    let start = read(body, BODY_LIMIT).await;
    UiMessage {
        headers: header_lines(headers),
        body: UiBody::new(&start, to_usize(body.size()), body.is_truncated()),
    }
}

async fn content(headers: &[Header], body: &CapturedBody) -> Content {
    let size = to_usize(body.size());
    let bytes = read(body, usize::MAX).await;
    Content {
        headers: header_lines(headers),
        // La lectura también puede quedarse corta.
        incomplete: body.is_truncated() || bytes.len() < size,
        body: bytes,
        size,
    }
}

async fn read(body: &CapturedBody, limit: usize) -> Vec<u8> {
    match body.read(0, limit).await {
        Ok(start) => start,
        // Se descartó mientras se leía o SQLite no pudo guardarlo: queda lo que hay en memoria.
        Err(_) => body.preview().to_vec(),
    }
}

/// Una por línea.
pub fn header_lines(headers: &[Header]) -> String {
    let lines = headers.iter();
    lines
        .map(|header| format!("{}: {}", header.name, header.value))
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn to_usize(size: u64) -> usize {
    usize::try_from(size).unwrap_or(usize::MAX)
}
