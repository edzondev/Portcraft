//! Copia de un cuerpo mientras pasa por el proxy.

use std::{
    error::Error,
    io, mem,
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use http_body_util::Either;
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};

use super::{
    BodyPolicy, Cause, Direction, Exchange, Side, lock,
    redact::{BodyFormat, BodyRedaction, Masker},
    sse::EventParser,
    storage::{BLOCK_SIZE, BodyKey, Storage},
};
use crate::{error_chain, replay::Chunks};

/// Parte de un cuerpo guardado en SQLite que se queda en memoria.
const PREVIEW_SIZE: usize = 4 * 1024;

/// Cuerpo capturado. Clonarlo no copia los datos.
#[derive(Clone, Debug, Default)]
pub struct CapturedBody {
    size: u64,
    /// La transferencia se cortó antes del final.
    interrupted: bool,
    content: Content,
    /// Falta si son demasiados para anotarlos.
    hidden: Option<Arc<[Range<u64>]>>,
}

#[derive(Clone, Debug, Default)]
enum Content {
    /// Todavía no ha terminado de pasar.
    #[default]
    Pending,
    Memory(Bytes),
    Stored {
        preview: Bytes,
        len: u64,
        key: BodyKey,
        storage: Storage,
    },
}

impl CapturedBody {
    /// Bytes que leyó el proxy, se guardaran o no.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Falta el final: la transferencia se cortó, el cuerpo superó el límite de captura, SQLite no
    /// daba abasto, hubo que liberar su memoria o [`BodyPolicy`] impidió guardarlo.
    pub fn is_truncated(&self) -> bool {
        self.interrupted || self.captured_len() < self.size
    }

    /// Principio del cuerpo, sin esperar al disco. Está entero si no pasa de 64 KB.
    pub fn preview(&self) -> &[u8] {
        match &self.content {
            Content::Pending => &[],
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
            Content::Pending => Ok(Vec::new()),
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

    /// Todavía no ha terminado de pasar, que no es lo mismo que estar vacío. Se queda así el de una
    /// respuesta que no llegó.
    pub fn is_pending(&self) -> bool {
        matches!(self.content, Content::Pending)
    }

    /// Tramos de la copia que se taparon, en orden. `None` si son demasiados para saber dónde están
    /// todos. Los de una respuesta SSE no se anotan.
    pub(crate) fn hidden(&self) -> Option<&[Range<u64>]> {
        self.hidden.as_deref()
    }

    /// Descuenta de `free` lo que ocupa la copia en memoria. Si no cabe, la suelta y no deja sitio
    /// para ninguna más.
    pub(super) fn keep_within(&mut self, free: &mut u64) {
        if let Content::Memory(bytes) = &self.content {
            match free.checked_sub(bytes.len() as u64) {
                Some(rest) => *free = rest,
                None => {
                    *free = 0;
                    self.content = Content::Memory(Bytes::new());
                }
            }
        }
    }

    /// Bytes que tiene en SQLite.
    pub(super) fn stored_len(&self) -> u64 {
        match &self.content {
            Content::Pending | Content::Memory(_) => 0,
            Content::Stored { len, .. } => *len,
        }
    }

    /// Lo que ocupan los tramos anotados.
    pub(super) fn hidden_memory(&self) -> usize {
        self.hidden.as_deref().map_or(0, size_of_val)
    }

    /// El mismo cuerpo sin nada en memoria, y lo que hay que escribir antes en su primer bloque.
    pub(super) fn spill(&self, key: BodyKey, storage: &Storage) -> (Self, Option<Bytes>) {
        let (content, bytes) = match &self.content {
            Content::Memory(bytes) if !bytes.is_empty() => {
                let len = bytes.len() as u64;
                (Some(len), Some(bytes.clone()))
            }
            Content::Stored { len, .. } => (Some(*len), None),
            Content::Pending | Content::Memory(_) => (None, None),
        };
        let content = match content {
            Some(len) => Content::Stored {
                preview: Bytes::new(),
                len,
                key,
                storage: storage.clone(),
            },
            None => self.content.clone(),
        };
        let hidden = self.hidden.clone();
        (
            Self {
                content,
                hidden,
                ..*self
            },
            bytes,
        )
    }

    /// Recupera lo que quitó [`CapturedBody::spill`]. Falla con `NotFound` si el intercambio se descartó.
    pub(super) async fn load(mut self) -> io::Result<Self> {
        let Content::Stored { len, .. } = &self.content else {
            return Ok(self);
        };
        if *len <= BLOCK_SIZE as u64 {
            self.content = Content::Memory(self.read(0, BLOCK_SIZE).await?.into());
            return Ok(self);
        }
        // Uno grande puede no estar, si SQLite no pudo guardarlo: lo dirá al leerlo.
        let start = self.read(0, PREVIEW_SIZE).await.unwrap_or_default();
        if let Content::Stored { preview, .. } = &mut self.content {
            *preview = start.into();
        }
        Ok(self)
    }

    fn captured_len(&self) -> u64 {
        match &self.content {
            Content::Pending => 0,
            Content::Memory(bytes) => bytes.len() as u64,
            Content::Stored { len, .. } => *len,
        }
    }
}

pub(crate) fn to_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

/// De dónde sale un cuerpo: de la red o de una repetición.
pub(crate) type Source = Either<Incoming, Chunks>;

/// Reenvía un cuerpo tal cual y guarda una copia al terminar. Los eventos de una respuesta SSE se
/// guardan además según llegan.
#[derive(Debug)]
pub(crate) struct Tap<B: Body = Source> {
    inner: B,
    recorder: Recorder,
    /// Falta si no es SSE o si llega comprimido.
    events: Option<EventParser>,
    side: Side,
    exchange: Arc<Exchange>,
}

impl<B: Body> Tap<B> {
    /// `format` dice si el cuerpo puede llevar secretos reconocibles. El de una petición se conserva para
    /// cuando se repita.
    pub(crate) fn new(inner: B, side: Side, format: BodyFormat, exchange: Arc<Exchange>) -> Self {
        if matches!(side, Side::Request) {
            lock(&exchange.entry).request_format = format;
        }
        let store = &exchange.store.0;
        let redaction = match store.bodies {
            // Nadie va a ver la copia.
            _ if exchange.cause == Cause::Unlisted => BodyRedaction::Impossible,
            BodyPolicy::Full => BodyRedaction::Unneeded,
            BodyPolicy::Omit => BodyRedaction::Impossible,
            BodyPolicy::RedactSecrets => format.redaction(),
        };
        let (room, max_event, mut masker) = match redaction {
            BodyRedaction::Unneeded => (store.max_body_size, store.max_message_size(), None),
            BodyRedaction::Mask(masker) => {
                (store.max_body_size, store.max_message_size(), Some(masker))
            }
            BodyRedaction::Impossible => (0, 0, None),
        };
        let has_events = matches!(side, Side::Response) && format.has_readable_events();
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
                // Lo que el usuario complete en una repetición puede volver en la respuesta, y no
                // debe llegar al disco.
                max_buffer: match exchange.cause {
                    Cause::Client => BLOCK_SIZE,
                    Cause::Replay | Cause::Unlisted => usize::MAX,
                },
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

impl<B> Body for Tap<B>
where
    B: Body<Data = Bytes, Error = Box<dyn Error + Send + Sync>> + Unpin,
{
    type Data = Bytes;
    type Error = Box<dyn Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = ready!(Pin::new(&mut self.inner).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => match frame.data_ref() {
                Some(data) => self.record(data),
                // Son los trailers. hyper no vuelve a leer el cuerpo después de recibirlos.
                None => self.ended(Ok(())),
            },
            Some(Err(error)) => self.ended(Err(error_chain(&**error))),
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

impl<B: Body> Drop for Tap<B> {
    fn drop(&mut self) {
        // Si se conoce la longitud, hyper suelta el cuerpo sin esperar al `None` final. En HTTP/2, el
        // aviso de que no hay más puede venir en otro frame, y ni siquiera haber llegado.
        if self.inner.is_end_stream() || self.inner.size_hint().exact() == Some(0) {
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
    /// Bytes a partir de los que un bloque va a SQLite. Sin límite, la copia no sale de la memoria.
    max_buffer: usize,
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
            if self.buffer.len() >= self.max_buffer && !self.flush() {
                // Se guarda un prefijo del cuerpo, nunca un cuerpo con huecos.
                self.room = 0;
                return;
            }
            let fits = data
                .len()
                .min(self.max_buffer.saturating_sub(self.buffer.len()));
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
        let hidden = match self.masker.take() {
            Some(masker) => masker.into_hidden(),
            None => Some(Vec::new()),
        };
        CapturedBody {
            size: self.size,
            interrupted: !self.ended,
            content,
            hidden: hidden.map(Arc::from),
        }
    }
}
