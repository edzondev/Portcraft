//! Copia de un cuerpo mientras pasa por el proxy.

use std::{
    io, mem,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use hyper::{
    HeaderMap,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
};

use super::{
    BodyPolicy, Direction, Exchange, Side,
    redact::{self, BodyRedaction, Masker},
    sse::EventParser,
    storage::{BLOCK_SIZE, BodyKey, Storage},
};
use crate::error_chain;

/// Parte de un cuerpo guardado en SQLite que se queda en memoria.
const PREVIEW_SIZE: usize = 4 * 1024;

/// Cuerpo capturado. Clonarlo no copia los datos.
#[derive(Clone, Debug, Default)]
pub struct CapturedBody {
    size: u64,
    /// La transferencia se cortó antes del final.
    interrupted: bool,
    content: Content,
}

#[derive(Clone, Debug)]
enum Content {
    Memory(Bytes),
    Stored {
        preview: Bytes,
        len: u64,
        key: BodyKey,
        storage: Storage,
    },
}

impl Default for Content {
    fn default() -> Self {
        Self::Memory(Bytes::new())
    }
}

impl CapturedBody {
    /// Bytes que leyó el proxy, se guardaran o no.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Falta el final: la transferencia se cortó, el cuerpo superó el límite de captura, SQLite no
    /// daba abasto o [`BodyPolicy`] impidió guardarlo.
    pub fn is_truncated(&self) -> bool {
        self.interrupted || self.captured_len() < self.size
    }

    /// Principio del cuerpo, sin esperar al disco. Está entero si no pasa de 64 KB.
    pub fn preview(&self) -> &[u8] {
        match &self.content {
            Content::Memory(bytes) => bytes,
            Content::Stored { preview, .. } => preview,
        }
    }

    /// Lee hasta `limit` bytes desde `offset`. Devuelve menos si el cuerpo capturado acaba antes.
    ///
    /// Falla con `NotFound` si el intercambio se descartó o SQLite no pudo guardar el tramo.
    pub async fn read(&self, offset: u64, limit: usize) -> io::Result<Vec<u8>> {
        let start = offset.min(self.captured_len());
        let end = start.saturating_add(limit as u64).min(self.captured_len());
        match &self.content {
            Content::Memory(bytes) => {
                let range = to_usize(start)..to_usize(end);
                Ok(bytes.get(range).unwrap_or_default().to_vec())
            }
            Content::Stored { .. } if start == end => Ok(Vec::new()),
            Content::Stored {
                len, key, storage, ..
            } => {
                let block = BLOCK_SIZE as u64;
                let (first, last) = (start / block, (end - 1) / block);
                let first_byte = first * block;
                let expected = len.min(&((last + 1) * block)) - first_byte;
                let mut data = storage.read(*key, first..=last).await?;
                if data.len() as u64 != expected {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "el cuerpo ya no está en la captura",
                    ));
                }
                data.truncate(to_usize(end - first_byte));
                data.drain(..to_usize(start - first_byte));
                Ok(data)
            }
        }
    }

    fn captured_len(&self) -> u64 {
        match &self.content {
            Content::Memory(bytes) => bytes.len() as u64,
            Content::Stored { len, .. } => *len,
        }
    }
}

fn to_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

/// Reenvía un cuerpo tal cual y guarda una copia al terminar. Los eventos de una respuesta SSE se
/// guardan además según llegan.
#[derive(Debug)]
pub(crate) struct Tap {
    inner: Incoming,
    recorder: Recorder,
    /// Falta si no es SSE o si llega comprimido.
    events: Option<EventParser>,
    side: Side,
    exchange: Arc<Exchange>,
}

impl Tap {
    /// `headers` son las del mensaje: dicen si el cuerpo puede llevar secretos reconocibles.
    pub(crate) fn new(
        inner: Incoming,
        side: Side,
        headers: &HeaderMap,
        exchange: Arc<Exchange>,
    ) -> Self {
        let store = &exchange.store.0;
        let redaction = match store.bodies {
            BodyPolicy::Full => BodyRedaction::Unneeded,
            BodyPolicy::Omit => BodyRedaction::Impossible,
            BodyPolicy::RedactSecrets => redact::body(headers),
        };
        let (room, max_event, mut masker) = match redaction {
            BodyRedaction::Unneeded => (store.max_body_size, store.max_message_size(), None),
            BodyRedaction::Mask(masker) => {
                (store.max_body_size, store.max_message_size(), Some(masker))
            }
            BodyRedaction::Impossible => (0, 0, None),
        };
        let has_events = matches!(side, Side::Response)
            && redact::is_event_stream(headers)
            && !redact::is_compressed(headers);
        // Quien separa los eventos tapa también la copia del cuerpo: sabe qué partes son JSON.
        let events = has_events.then(|| EventParser::new(max_event, masker.take()));
        Self {
            inner,
            recorder: Recorder {
                key: BodyKey {
                    exchange: exchange.id,
                    side,
                },
                storage: store.storage.clone(),
                size: 0,
                room,
                masker,
                buffer: Vec::new(),
                blocks: 0,
                preview: Bytes::new(),
                ended: false,
            },
            events,
            side,
            exchange,
        }
    }

    fn record(&mut self, data: &[u8]) {
        self.exchange.grow(self.side, data.len() as u64);
        let Some(events) = &mut self.events else {
            return self.recorder.record(data);
        };
        let mut copy = data.to_vec();
        events.feed(&mut copy, |event| {
            self.exchange
                .push_message(Direction::Received, event.kind, event.data, event.size);
        });
        self.recorder.record(&copy);
    }

    /// El intercambio acaba con la respuesta. Si falla la petición, ya lo dirá quien la reenvía.
    fn ended(&mut self, outcome: Result<(), String>) {
        self.recorder.ended |= outcome.is_ok();
        if matches!(self.side, Side::Response) {
            self.exchange.finish(outcome);
        }
    }
}

impl Body for Tap {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => match frame.data_ref() {
                Some(data) => self.record(data),
                // Son los trailers. hyper no vuelve a leer el cuerpo después de recibirlos.
                None => self.ended(Ok(())),
            },
            Some(Err(error)) => self.ended(Err(error_chain(error))),
            None => self.ended(Ok(())),
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for Tap {
    fn drop(&mut self) {
        // Si se conoce la longitud, hyper suelta el cuerpo sin esperar al `None` final.
        if self.inner.is_end_stream() {
            self.ended(Ok(()));
        }
        self.exchange.set_body(self.side, self.recorder.finish());
    }
}

/// Acumula como mucho un bloque: si llegan más datos, lo pasa al hilo de SQLite.
#[derive(Debug)]
struct Recorder {
    key: BodyKey,
    storage: Storage,
    size: u64,
    /// Bytes que aún se pueden guardar. A 0, el resto del cuerpo pasa sin copiarse.
    room: u64,
    /// Tapa los secretos antes de copiar nada, para que no lleguen tampoco a SQLite.
    masker: Option<Masker>,
    buffer: Vec<u8>,
    blocks: u64,
    preview: Bytes,
    /// Se recibió el cuerpo entero.
    ended: bool,
}

impl Recorder {
    fn record(&mut self, data: &[u8]) {
        self.size = self.size.saturating_add(data.len() as u64);
        let mut data = data.get(..to_usize(self.room)).unwrap_or(data);
        let mut masked;
        if let Some(masker) = &mut self.masker {
            masked = data.to_vec();
            masker.mask(&mut masked);
            data = &masked;
        }
        while !data.is_empty() {
            if self.buffer.len() >= BLOCK_SIZE && !self.flush() {
                // Se guarda un prefijo del cuerpo, nunca un cuerpo con huecos.
                self.room = 0;
                return;
            }
            let fits = data.len().min(BLOCK_SIZE.saturating_sub(self.buffer.len()));
            let (head, rest) = data.split_at(fits);
            self.buffer.extend_from_slice(head);
            self.room = self.room.saturating_sub(head.len() as u64);
            data = rest;
        }
    }

    /// Devuelve `false` si la cola de SQLite está llena. No espera: el tráfico va primero.
    fn flush(&mut self) -> bool {
        if self.blocks == 0 {
            let preview = self.buffer.get(..PREVIEW_SIZE).unwrap_or(&self.buffer);
            self.preview = Bytes::copy_from_slice(preview);
        }
        let block = mem::take(&mut self.buffer);
        if let Err(block) = self.storage.append(self.key, self.blocks, block) {
            self.buffer = block;
            return false;
        }
        self.blocks = self.blocks.saturating_add(1);
        true
    }

    fn finish(&mut self) -> CapturedBody {
        let content = if self.blocks == 0 {
            let mut buffer = mem::take(&mut self.buffer);
            buffer.shrink_to_fit();
            Content::Memory(buffer.into())
        } else {
            let mut len = self.blocks.saturating_mul(BLOCK_SIZE as u64);
            let last = self.buffer.len() as u64;
            if self.flush() {
                len = len.saturating_add(last);
            }
            Content::Stored {
                preview: mem::take(&mut self.preview),
                len,
                key: self.key,
                storage: self.storage.clone(),
            }
        };
        CapturedBody {
            size: self.size,
            interrupted: !self.ended,
            content,
        }
    }
}
