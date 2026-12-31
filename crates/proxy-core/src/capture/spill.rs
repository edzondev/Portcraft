//! Qué intercambios siguen en memoria, cuáles pasan a SQLite y cuáles se descartan.
//!
//! De los que están en SQLite, en memoria queda solo su fila. Los que siguen en curso no salen: el
//! intercambio existe mientras tenga algo que recibir, esté en la lista o no.

use std::{
    mem,
    sync::{Arc, Mutex, Weak},
};

use rusqlite::Connection;

use super::{
    BodyFormat, CaptureEvent, CaptureStore, CapturedBody, Entry, ExchangeDetail, ExchangeId,
    ExchangeState, ExchangeSummary, Header, Inner, Recent, Side, StreamMessages, lock,
    storage::{self, BodyKey, Record},
};

/// Un store que puede haberse cerrado ya.
pub(super) type WeakStore = Weak<Inner>;

/// Intercambios que salieron de la captura sin que nadie la vaciara. Se cuentan desde la última vez que
/// se vació.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Discarded {
    /// No cabían en los límites de [`CaptureConfig`](super::CaptureConfig).
    pub over_limit: u64,
    /// No se pudieron escribir, casi siempre porque el disco está lleno.
    pub unwritten: u64,
}

/// Un intercambio que está en memoria.
#[derive(Debug)]
pub(super) struct Slot {
    pub(super) id: ExchangeId,
    pub(super) entry: Arc<Mutex<Entry>>,
    pub(super) place: Place,
    /// Bytes de sus cuerpos que ya están en SQLite. Es 0 hasta que termina.
    disk: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
    /// Sigue en curso.
    Open,
    /// Terminó y puede pasar a SQLite.
    Saveable,
    /// Terminó y no puede salir de la memoria: es una repetición, no se pudo escribir o no hay sitio
    /// en disco para ninguno.
    MemoryOnly,
    /// Espera a que lo escriban. Mientras, se lee de la memoria.
    Saving,
}

/// Intercambios que se acaban de descartar.
#[derive(Default)]
struct Gone {
    ids: Vec<ExchangeId>,
    /// Los que tienen algo que borrar en SQLite.
    stored: Vec<ExchangeId>,
}

impl Gone {
    /// Añade uno que estaba en memoria. En SQLite solo puede tener cuerpos grandes.
    fn push(&mut self, slot: &Slot) {
        self.ids.push(slot.id);
        if slot.disk > 0 {
            self.stored.push(slot.id);
        }
    }
}

/// Lo que queda en memoria de un intercambio que está en SQLite.
#[derive(Debug)]
pub(super) struct Spilled {
    pub(super) summary: ExchangeSummary,
    pub(super) to_receiver: bool,
    pub(super) request_format: BodyFormat,
    bodies: [CapturedBody; 2],
    /// Mensajes que se descartaron antes de escribir el resto.
    dropped: u64,
    /// Posición siguiente a la del último mensaje.
    next_message: u64,
    /// Bytes que ocupa en SQLite.
    disk: u64,
}

impl Spilled {
    fn memory(&self) -> usize {
        let summary = &self.summary;
        let reason = match &summary.state {
            ExchangeState::Failed(reason) => reason.len(),
            _ => 0,
        };
        let strings = [&summary.method, &summary.host, &summary.path];
        let texts: usize = strings.into_iter().map(String::len).sum();
        let hidden: usize = self.bodies.iter().map(CapturedBody::hidden_memory).sum();
        // Con lo que ocupa su sitio en el árbol.
        mem::size_of::<Self>()
            .saturating_add(4 * mem::size_of::<usize>())
            .saturating_add(texts)
            .saturating_add(reason)
            .saturating_add(hidden)
    }
}

impl Slot {
    pub(super) fn new(id: ExchangeId, entry: Arc<Mutex<Entry>>) -> Self {
        Self {
            id,
            entry,
            place: Place::Open,
            disk: 0,
        }
    }
}

impl Recent {
    fn position(&self, id: ExchangeId) -> Option<usize> {
        self.entries.binary_search_by_key(&id, |slot| slot.id).ok()
    }

    pub(super) fn entry(&self, id: ExchangeId) -> Option<Arc<Mutex<Entry>>> {
        let slot = self.entries.get(self.position(id)?)?;
        Some(Arc::clone(&slot.entry))
    }

    /// Lee algo que tienen todos, estén donde estén. `None` si ya se descartó.
    pub(super) fn read<T>(
        &self,
        id: ExchangeId,
        in_memory: impl FnOnce(&Entry) -> T,
        on_disk: impl FnOnce(&Spilled) -> T,
    ) -> Option<T> {
        match self.entry(id) {
            Some(entry) => Some(in_memory(&lock(&entry))),
            None => self.spilled.get(&id).map(|spilled| on_disk(spilled)),
        }
    }
}

impl CaptureStore {
    pub(super) fn upgrade(store: &WeakStore) -> Option<Self> {
        store.upgrade().map(Self)
    }

    /// Como [`CaptureStore::get_detail`], pero también busca en disco los que ya no están en memoria.
    /// `None` si el intercambio se descartó o si no se puede leer.
    ///
    /// No lo devuelve a la memoria: la copia es de quien la pide.
    pub async fn load_detail(&self, id: ExchangeId) -> Option<ExchangeDetail> {
        let (summary, [request, response]) = {
            let recent = lock(&self.0.recent);
            if let Some(entry) = recent.entry(id) {
                return Some(lock(&entry).detail.clone());
            }
            let spilled = recent.spilled.get(&id)?;
            (spilled.summary.clone(), spilled.bodies.clone())
        };
        let headers = self.0.storage.read_headers(id).await.ok()??;
        let [request_headers, response_headers] = headers.map(|lines| parse_headers(&lines));
        Some(ExchangeDetail {
            summary,
            request_headers,
            response_headers,
            request_body: request.load().await.ok()?,
            response_body: response.load().await.ok()?,
        })
    }

    /// Como [`CaptureStore::get_messages`], pero también busca en disco los de los intercambios que ya no
    /// están en memoria. `None` si el intercambio se descartó o si no se pueden leer.
    pub async fn load_messages(&self, id: ExchangeId, from: u64) -> Option<StreamMessages> {
        let dropped = {
            let recent = lock(&self.0.recent);
            if let Some(entry) = recent.entry(id) {
                return Some(lock(&entry).messages.as_ref()?.since(from));
            }
            let spilled = recent.spilled.get(&id)?;
            if from.max(spilled.dropped) >= spilled.next_message {
                // Ha terminado: no va a haber más, y quien lo muestra pregunta a menudo.
                return Some(StreamMessages {
                    dropped: spilled.dropped,
                    messages: Vec::new(),
                });
            }
            spilled.dropped
        };
        let messages = self.0.storage.read_messages(id, from).await.ok()?;
        // El primero que falta se borró al descartar el intercambio mientras tanto.
        let first = messages.first().map(|message| message.index);
        (first == Some(from.max(dropped))).then_some(StreamMessages { dropped, messages })
    }

    /// Estos intercambios no se descartan aunque no quepan, porque alguien los está mirando. Sustituye a
    /// los que se protegieran antes.
    pub fn protect(&self, ids: &[ExchangeId]) {
        let mut recent = lock(&self.0.recent);
        recent.protected = ids.to_vec();
        self.make_room(&mut recent);
    }

    /// Cuántos intercambios se han descartado para no pasar de los límites o por no poder escribirlos.
    pub fn discarded(&self) -> Discarded {
        lock(&self.0.recent).discarded
    }

    /// Anota que un intercambio ha terminado: desde ahora puede salir de la memoria.
    pub(super) fn ended(&self, recent: &mut Recent, id: ExchangeId, is_replay: bool) {
        // Falta si se vació la captura.
        let Some(slot) = recent
            .position(id)
            .and_then(|index| recent.entries.get_mut(index))
        else {
            return;
        };
        // Lo que el usuario complete en una repetición puede volver en la respuesta, y no debe llegar
        // al disco.
        slot.place = if is_replay || self.0.max_disk_size == 0 {
            Place::MemoryOnly
        } else {
            Place::Saveable
        };
        let detail = &lock(&slot.entry).detail;
        let bodies = [&detail.request_body, &detail.response_body];
        slot.disk = bodies.map(CapturedBody::stored_len).iter().sum();
        recent.disk = recent.disk.saturating_add(slot.disk);
    }

    /// Pasa a SQLite los más antiguos que no caben en memoria y descarta los más antiguos que no caben en
    /// disco. No espera a SQLite.
    pub(super) fn make_room(&self, recent: &mut Recent) {
        let inner = &self.0;
        let mut gone = Gone::default();
        let in_memory = recent.entries.iter();
        let staying = in_memory.filter(|slot| slot.place != Place::Saving).count();
        for _ in inner.max_entries..staying {
            let mut entries = recent.entries.iter_mut();
            if let Some(slot) = entries.find(|slot| slot.place == Place::Saveable) {
                if inner.storage.save(Arc::downgrade(inner), slot.id) {
                    slot.place = Place::Saving;
                    continue;
                }
                // SQLite no da abasto. Se quedan en memoria hasta que pueda, si no son demasiados.
                if recent.entries.len() <= inner.max_entries.saturating_mul(2) {
                    break;
                }
            }
            let protected = &recent.protected;
            let Some(index) = recent.entries.iter().position(|slot| {
                matches!(slot.place, Place::Saveable | Place::MemoryOnly)
                    && !protected.contains(&slot.id)
            }) else {
                break;
            };
            if let Some(slot) = self.remove(recent, index) {
                gone.push(&slot);
            }
        }
        while recent.disk > inner.max_disk_size || recent.index_memory > inner.max_index_memory {
            let protected = &recent.protected;
            let mut ids = recent.spilled.keys().copied();
            let Some(id) = ids.find(|id| !protected.contains(id)) else {
                break;
            };
            if let Some(spilled) = recent.spilled.remove(&id) {
                recent.disk = recent.disk.saturating_sub(spilled.disk);
                recent.index_memory = recent.index_memory.saturating_sub(spilled.memory());
            }
            gone.ids.push(id);
            gone.stored.push(id);
        }
        let count = gone.ids.len() as u64;
        recent.discarded.over_limit = recent.discarded.over_limit.saturating_add(count);
        self.announce(gone);
    }

    /// Quita de la lista un intercambio que está en memoria.
    fn remove(&self, recent: &mut Recent, index: usize) -> Option<Slot> {
        let slot = recent.entries.remove(index)?;
        self.0.discard(&slot.entry);
        recent.disk = recent.disk.saturating_sub(slot.disk);
        Some(slot)
    }

    /// Borra de SQLite lo que tuvieran los que se acaban de descartar y avisa a los suscriptores.
    fn announce(&self, gone: Gone) {
        if !gone.stored.is_empty() {
            self.0.storage.forget(gone.stored);
        }
        if !gone.ids.is_empty() {
            self.emit(CaptureEvent::Discarded(gone.ids));
        }
    }

    /// Escribe un intercambio que estaba en memoria y lo saca de ella. Lo llama el hilo de SQLite.
    pub(super) fn write(&self, id: ExchangeId, db: &Connection) {
        // Falta si se vació la captura. Si se vacía mientras se escribe, lo borra la próxima operación.
        let Some(entry) = lock(&self.0.recent).entry(id) else {
            return;
        };
        let (record, mut spilled) = self.record(id, &entry);
        let written = storage::save(db, id, &record);

        let mut recent = lock(&self.0.recent);
        let Some(index) = recent.position(id) else {
            return;
        };
        if written.is_ok() {
            if let Some(slot) = recent.entries.get(index) {
                spilled.disk = slot.disk.saturating_add(record.size());
            }
            self.remove(&mut recent, index);
            recent.disk = recent.disk.saturating_add(spilled.disk);
            recent.index_memory = recent.index_memory.saturating_add(spilled.memory());
            recent.spilled.insert(id, Box::new(spilled));
        } else if recent.protected.contains(&id) {
            if let Some(slot) = recent.entries.get_mut(index) {
                slot.place = Place::MemoryOnly;
            }
        } else if let Some(slot) = self.remove(&mut recent, index) {
            let mut gone = Gone::default();
            gone.push(&slot);
            recent.discarded.unwritten = recent.discarded.unwritten.saturating_add(1);
            self.announce(gone);
        }
        self.make_room(&mut recent);
    }

    /// Lo que hay que escribir de un intercambio terminado y lo que queda en memoria.
    fn record(&self, id: ExchangeId, entry: &Mutex<Entry>) -> (Record, Spilled) {
        let entry = lock(entry);
        let detail = &entry.detail;
        let messages = entry.messages.as_ref().map(|log| log.since(0));
        let messages = messages.unwrap_or_default();
        let spill =
            |body: &CapturedBody, side| body.spill(BodyKey { exchange: id, side }, &self.0.storage);
        let (request, request_bytes) = spill(&detail.request_body, Side::Request);
        let (response, response_bytes) = spill(&detail.response_body, Side::Response);
        let spilled = Spilled {
            summary: detail.summary.clone(),
            to_receiver: entry.to_receiver,
            request_format: entry.request_format,
            bodies: [request, response],
            dropped: messages.dropped,
            next_message: messages
                .dropped
                .saturating_add(messages.messages.len() as u64),
            disk: 0,
        };
        let headers = [&detail.request_headers, &detail.response_headers];
        let record = Record {
            headers: headers.map(|headers| format_headers(headers)),
            bodies: [request_bytes, response_bytes],
            messages: messages.messages,
        };
        (record, spilled)
    }
}

/// Una por línea. Ni el nombre puede llevar dos puntos ni el valor un salto: vienen de un `HeaderMap`.
fn format_headers(headers: &[Header]) -> String {
    let mut lines = String::new();
    for Header { name, value } in headers {
        lines.extend([name, ":", value, "\n"]);
    }
    lines
}

fn parse_headers(lines: &str) -> Vec<Header> {
    let headers = lines.split_terminator('\n');
    headers
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| Header {
            name: name.to_owned(),
            value: value.to_owned(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::{thread, time::Duration};

    use http_body_util::{BodyExt, Full};
    use hyper::{HeaderMap, Request, StatusCode, body::Bytes, header::HeaderValue};

    use super::{
        super::{Tap, storage::QUEUE_WRITES},
        *,
    };
    use crate::{BodyPolicy, CaptureConfig, Direction, MessageKind, Scheme};

    async fn store(max_entries: usize) -> CaptureStore {
        let config = CaptureConfig {
            max_entries,
            ..CaptureConfig::default()
        };
        CaptureStore::open(config).await.unwrap()
    }

    /// Un intercambio que ya ha terminado.
    fn finished(store: &CaptureStore) -> ExchangeId {
        let host = HeaderValue::from_static("a.example");
        let exchange = store.begin(&Request::new(()), Scheme::Http, &host, None);
        exchange.finish(Ok(()));
        exchange.id()
    }

    fn places(store: &CaptureStore) -> Vec<(u64, Place)> {
        let recent = lock(&store.0.recent);
        let slots = recent.entries.iter();
        slots.map(|slot| (slot.id.0, slot.place)).collect()
    }

    /// Espera a que SQLite termine lo que tiene pendiente, también lo que le pida al hacerlo.
    async fn idle(store: &CaptureStore) {
        while places(store)
            .iter()
            .any(|(_, place)| *place == Place::Saving)
        {
            store.0.storage.read_headers(ExchangeId(0)).await.unwrap();
        }
        store.0.storage.read_headers(ExchangeId(0)).await.unwrap();
    }

    fn ids(store: &CaptureStore) -> Vec<u64> {
        store.list_summaries().iter().map(|row| row.id.0).collect()
    }

    /// Lo que ya estaba escrito se conserva, y lo que se está mirando también, aunque sea en memoria.
    #[tokio::test]
    async fn a_full_disk_discards_only_what_nobody_looks_at() {
        let store = store(2).await;
        for _ in 0..3 {
            finished(&store);
        }
        idle(&store).await;
        store.0.storage.fill();
        store.protect(&[ExchangeId(1)]);
        let mut events = store.subscribe();
        // El 1 no se puede escribir, pero se queda en memoria con el último.
        for _ in 0..3 {
            finished(&store);
            idle(&store).await;
        }
        let kept = ids(&store);
        assert_eq!(kept, [0, 1, 5]);
        let expected = Discarded {
            over_limit: 0,
            unwritten: 3,
        };
        assert_eq!(store.discarded(), expected);
        let mut gone = Vec::new();
        while let Ok(event) = events.try_recv() {
            if let CaptureEvent::Discarded(ids) = event {
                gone.extend(ids.iter().map(|id| id.0));
            }
        }
        assert!(gone.iter().all(|id| !kept.contains(id)) && gone.len() == 3);
        for id in &kept {
            assert!(store.load_detail(ExchangeId(*id)).await.is_some(), "{id}");
        }
    }

    /// Al dejar de mirarlo no se queda en memoria para siempre.
    #[tokio::test]
    async fn what_could_not_be_written_leaves_when_nothing_else_can() {
        let store = store(1).await;
        store.0.storage.fill();
        store.protect(&[ExchangeId(0)]);
        for _ in 0..2 {
            finished(&store);
            idle(&store).await;
        }
        assert!(places(&store).contains(&(0, Place::MemoryOnly)));
        store.protect(&[]);
        for _ in 0..3 {
            finished(&store);
            idle(&store).await;
        }
        assert!(places(&store).len() <= 1);
    }

    /// Con el disco lleno tampoco se puede borrar: si se apuntara todo lo que no se escribió, la lista
    /// crecería con cada petición.
    #[tokio::test]
    async fn a_full_disk_only_owes_the_deletions_of_what_it_has() {
        let config = CaptureConfig {
            max_entries: 1,
            bodies: BodyPolicy::Full,
            ..CaptureConfig::default()
        };
        let store = CaptureStore::open(config).await.unwrap();
        // El primero está entero en disco. Del segundo, solo el cuerpo.
        finished(&store);
        let large = async || {
            let host = HeaderValue::from_static("a.example");
            let exchange = store.begin(&Request::new(()), Scheme::Http, &host, None);
            let body = Full::new(Bytes::from(vec![b'x'; 100_000])).map_err(|never| match never {});
            let tap = Tap::new(body, Side::Response, BodyFormat::default(), exchange);
            tap.collect().await.unwrap();
        };
        large().await;
        idle(&store).await;
        assert_eq!(places(&store), [(1, Place::Saveable)]);
        store.0.storage.fill();
        for _ in 0..50 {
            finished(&store);
            idle(&store).await;
        }
        assert_eq!(store.discarded().unwritten, 50);
        assert_eq!(ids(&store), [0, 51]);
        assert_eq!(store.0.storage.pending().await, 1);
        assert!(store.load_detail(ExchangeId(0)).await.is_some());

        // Tampoco cuentan los cuerpos grandes que no se llegaron a guardar.
        for _ in 0..5 {
            large().await;
            idle(&store).await;
        }
        finished(&store);
        idle(&store).await;
        store.0.storage.prune();
        assert_eq!(store.0.storage.pending().await, 1);
    }

    /// Un disco lento no frena a nadie ni llena la memoria.
    #[tokio::test]
    async fn a_stuck_disk_does_not_fill_the_memory() {
        const MAX: usize = 100;
        let store = store(MAX).await;
        // Lo que se está escribiendo espera a este bloqueo; el tráfico no necesita esa entrada.
        let first = finished(&store);
        let entry = store.entry(first).unwrap();
        let (locked, waiting) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = thread::spawn(move || {
            let _guard = lock(&entry);
            locked.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(10));
        });
        waiting.recv().unwrap();
        for _ in 1..1000 {
            finished(&store);
        }
        let in_memory = places(&store).len();
        assert!(in_memory <= MAX * 2 + QUEUE_WRITES, "{in_memory}");
        let discarded = store.discarded().over_limit;
        assert!(discarded > 0);
        release.send(()).unwrap();
        holder.join().unwrap();
        idle(&store).await;
        assert_eq!(places(&store).len(), MAX);
        assert_eq!(ids(&store).len() as u64, 1000 - discarded);
        assert_eq!(store.discarded().over_limit, discarded);
    }

    /// Si las cuentas se desviaran, se descartarían intercambios que caben o no se descartaría ninguno.
    #[tokio::test]
    async fn what_is_counted_is_what_there_is() {
        let store = store(2).await;
        for messages in 0..6 {
            let host = HeaderValue::from_static("a.example");
            let exchange = store.begin(&Request::new(()), Scheme::Http, &host, None);
            let (status, format) = (StatusCode::SWITCHING_PROTOCOLS, BodyFormat::default());
            exchange.respond(status, &HeaderMap::new(), format);
            for _ in 0..messages {
                exchange.record(Direction::Sent, MessageKind::Text, b"hola");
            }
        }
        idle(&store).await;
        {
            let recent = lock(&store.0.recent);
            let spilled = recent.spilled.values();
            let memory: usize = spilled.clone().map(|spilled| spilled.memory()).sum();
            assert_eq!((recent.spilled.len(), recent.index_memory), (4, memory));
            assert_eq!(
                recent.disk,
                spilled.map(|spilled| spilled.disk).sum::<u64>()
            );
            assert!(recent.disk > 0);
        }
        // Los mensajes que pasan a disco dejan sitio para otros en memoria.
        let in_memory = store.get_messages(ExchangeId(4), 0).unwrap().messages;
        let in_memory = in_memory
            .iter()
            .chain(&store.get_messages(ExchangeId(5), 0).unwrap().messages)
            .map(crate::StreamMessage::memory)
            .sum::<usize>();
        let counted = store
            .0
            .stream_memory
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(counted, in_memory);
        store.clear();
        let recent = lock(&store.0.recent);
        assert_eq!((recent.disk, recent.index_memory), (0, 0));
    }

    #[test]
    fn headers_are_read_as_they_were() {
        let headers: Vec<_> = [
            ("a", "b: c"),
            ("a", " con espacios "),
            ("vacia", ""),
            ("x", "\t�"),
        ]
        .map(|(name, value)| Header {
            name: name.to_owned(),
            value: value.to_owned(),
        })
        .into();
        assert_eq!(parse_headers(&format_headers(&headers)), headers);
        assert_eq!(parse_headers(&format_headers(&[])), []);
    }
}
