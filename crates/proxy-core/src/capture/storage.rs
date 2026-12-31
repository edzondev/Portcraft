//! Base de datos SQLite temporal, atendida por un hilo propio: los cuerpos grandes y todo lo de los
//! intercambios que ya no están en memoria.

use std::{
    fs, io,
    ops::RangeInclusive,
    path::{Path, PathBuf},
    process,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime},
};

use hyper::body::Bytes;
use rusqlite::{Connection, OptionalExtension, Row, params};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

use super::{CaptureStore, Direction, ExchangeId, MessageKind, Side, StreamMessage, WeakStore};

/// Un cuerpo que no pasa de aquí se queda en memoria; los demás se guardan en bloques así.
pub(super) const BLOCK_SIZE: usize = 64 * 1024;
/// Escrituras que esperan a SQLite. Si son bloques de un cuerpo, 16 MB como máximo; los intercambios se
/// quedan donde estaban hasta que se escriben.
pub(super) const QUEUE_WRITES: usize = 256;

/// Espera antes de volver a borrar si no se pudo: con el disco lleno cada intento repite todo el trabajo
/// para nada, y mientras no se atiende a quien lee.
const DELETE_RETRY: Duration = Duration::from_secs(5);

const SCHEMA: &str = "
    CREATE TABLE body_block (
        exchange INTEGER NOT NULL,
        side INTEGER NOT NULL,
        block INTEGER NOT NULL,
        data BLOB NOT NULL,
        PRIMARY KEY (exchange, side, block)
    );
    CREATE TABLE exchange (
        id INTEGER PRIMARY KEY,
        request_headers TEXT NOT NULL,
        response_headers TEXT NOT NULL
    );
    CREATE TABLE message (
        exchange INTEGER NOT NULL,
        position INTEGER NOT NULL,
        at INTEGER NOT NULL,
        sent INTEGER NOT NULL,
        kind INTEGER NOT NULL,
        code INTEGER,
        event_name TEXT,
        event_id TEXT,
        size INTEGER NOT NULL,
        data BLOB NOT NULL,
        PRIMARY KEY (exchange, position)
    );";

const FILE_PREFIX: &str = "portcraft-capture-";
static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug)]
pub(super) struct BodyKey {
    pub(super) exchange: ExchangeId,
    pub(super) side: Side,
}

/// Acceso al hilo de SQLite, que termina y borra el archivo cuando se suelta la última copia.
#[derive(Clone, Debug)]
pub(super) struct Storage {
    /// Sin límite, para que nunca falte sitio para borrar: las escrituras necesitan antes un permiso.
    commands: mpsc::UnboundedSender<Command>,
    writes: Arc<Semaphore>,
    /// Todo lo de los intercambios anteriores a este id sobra: se vació la captura.
    oldest: Arc<AtomicU64>,
}

#[derive(Debug)]
enum Command {
    Append {
        key: BodyKey,
        block: u64,
        data: Vec<u8>,
        permit: OwnedSemaphorePermit,
    },
    /// Escribe un intercambio que sale de la memoria: ver [`CaptureStore::write`].
    Save {
        store: WeakStore,
        id: ExchangeId,
        permit: OwnedSemaphorePermit,
    },
    Read {
        key: BodyKey,
        blocks: RangeInclusive<u64>,
        reply: oneshot::Sender<rusqlite::Result<Vec<u8>>>,
    },
    ReadHeaders {
        id: ExchangeId,
        reply: oneshot::Sender<rusqlite::Result<Option<[String; 2]>>>,
    },
    ReadMessages {
        id: ExchangeId,
        from: u64,
        reply: oneshot::Sender<rusqlite::Result<Vec<StreamMessage>>>,
    },
    /// Borra todo lo de unos intercambios. Llega después de sus escrituras.
    Forget(Vec<ExchangeId>),
    /// Borra ya lo que sobra, sin esperar a la siguiente operación.
    Prune,
    /// Como si no quedara sitio en el disco: tampoco se puede borrar, que también necesita escribir.
    #[cfg(test)]
    Fill,
    /// Cuántos intercambios faltan por borrar.
    #[cfg(test)]
    Pending(oneshot::Sender<rusqlite::Result<usize>>),
}

/// Lo que se escribe de un intercambio que sale de la memoria.
#[derive(Debug)]
pub(super) struct Record {
    /// Las de la petición y las de la respuesta, como las deja [`super::spill`].
    pub(super) headers: [String; 2],
    /// Los cuerpos que solo estaban en memoria. Ninguno pasa de un bloque.
    pub(super) bodies: [Option<Bytes>; 2],
    pub(super) messages: Vec<StreamMessage>,
}

impl Record {
    pub(super) fn size(&self) -> u64 {
        let headers = self.headers.iter().map(String::len);
        let bodies = self.bodies.iter().flatten().map(Bytes::len);
        let messages = self.messages.iter().map(StreamMessage::memory);
        headers.chain(bodies).chain(messages).sum::<usize>() as u64
    }
}

impl Storage {
    pub(super) async fn open(directory: PathBuf) -> io::Result<Self> {
        let (commands, queue) = mpsc::unbounded_channel();
        let (ready, opened) = oneshot::channel();
        let oldest = Arc::new(AtomicU64::new(0));
        let storage = Self {
            commands,
            writes: Arc::new(Semaphore::new(QUEUE_WRITES)),
            oldest: Arc::clone(&oldest),
        };
        thread::Builder::new()
            .name("portcraft-capture".to_owned())
            .spawn(move || {
                let number = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
                let path = directory.join(format!("{FILE_PREFIX}{}-{number}.db", process::id()));
                match create(&directory, &path) {
                    Ok(db) => {
                        let _ = ready.send(Ok(()));
                        run(&db, queue, &oldest);
                        drop(db);
                        // Si falla, lo borra el siguiente arranque.
                        let _ = fs::remove_file(&path);
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                }
            })?;
        opened.await.map_err(io::Error::other)??;
        Ok(storage)
    }

    /// Devuelve los datos si la cola está llena.
    pub(super) fn append(&self, key: BodyKey, block: u64, data: Vec<u8>) -> Result<(), Vec<u8>> {
        let Ok(permit) = Arc::clone(&self.writes).try_acquire_owned() else {
            return Err(data);
        };
        self.commands
            .send(Command::Append {
                key,
                block,
                data,
                permit,
            })
            .map_err(|error| match error.0 {
                Command::Append { data, .. } => data,
                _ => Vec::new(),
            })
    }

    /// Pide que se escriba un intercambio. Devuelve `false` si la cola está llena.
    pub(super) fn save(&self, store: WeakStore, id: ExchangeId) -> bool {
        let Ok(permit) = Arc::clone(&self.writes).try_acquire_owned() else {
            return false;
        };
        let command = Command::Save { store, id, permit };
        self.commands.send(command).is_ok()
    }

    /// Devuelve seguidos los bloques que encuentre; quien llama comprueba que no falte ninguno.
    pub(super) async fn read(
        &self,
        key: BodyKey,
        blocks: RangeInclusive<u64>,
    ) -> io::Result<Vec<u8>> {
        self.ask(|reply| Command::Read { key, blocks, reply }).await
    }

    /// `None` si el intercambio no está en SQLite.
    pub(super) async fn read_headers(&self, id: ExchangeId) -> io::Result<Option<[String; 2]>> {
        self.ask(|reply| Command::ReadHeaders { id, reply }).await
    }

    /// Mensajes a partir de la posición `from`.
    pub(super) async fn read_messages(
        &self,
        id: ExchangeId,
        from: u64,
    ) -> io::Result<Vec<StreamMessage>> {
        self.ask(|reply| Command::ReadMessages { id, from, reply })
            .await
    }

    async fn ask<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<rusqlite::Result<T>>) -> Command,
    ) -> io::Result<T> {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(command(reply))
            .map_err(|_| io::Error::other("el hilo de SQLite se detuvo"))?;
        answer
            .await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)
    }

    /// Borra todo lo de unos intercambios que ya han terminado.
    pub(super) fn forget(&self, ids: Vec<ExchangeId>) {
        // Solo falla si el hilo se detuvo, y entonces tampoco queda archivo.
        let _ = self.commands.send(Command::Forget(ids));
    }

    pub(super) fn forget_before(&self, id: ExchangeId) {
        self.oldest.fetch_max(id.0, Ordering::Relaxed);
    }

    pub(super) fn prune(&self) {
        let _ = self.commands.send(Command::Prune);
    }

    #[cfg(test)]
    pub(super) fn fill(&self) {
        let _ = self.commands.send(Command::Fill);
    }

    #[cfg(test)]
    pub(super) async fn pending(&self) -> usize {
        self.ask(Command::Pending).await.unwrap()
    }
}

fn create(directory: &Path, path: &Path) -> io::Result<Connection> {
    fs::create_dir_all(directory)?;
    remove_abandoned(directory)?;
    let db = Connection::open(path).map_err(io::Error::other)?;
    // Sin `synchronous`: tras un corte de luz este archivo ya no le sirve a nadie.
    db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;")
        .and_then(|()| db.execute_batch(SCHEMA))
        .map_err(io::Error::other)?;
    Ok(db)
}

/// Borra lo que dejaron procesos que murieron sin cerrar: contiene tráfico del usuario.
fn remove_abandoned(directory: &Path) -> io::Result<()> {
    let ours: Vec<PathBuf> = fs::read_dir(directory)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| is_ours(path))
        .collect();
    // Primero las bases de datos. Windows no deja borrar la que otro Portcraft tiene abierta.
    for path in &ours {
        if path.extension().is_some_and(|extension| extension == "db") {
            let _ = fs::remove_file(path);
        }
    }
    // Un `-wal` sin su base de datos no lo usa nadie, y también contiene cuerpos.
    for path in &ours {
        if !path.with_extension("db").exists() {
            let _ = fs::remove_file(path);
        }
    }
    Ok(())
}

/// Reconoce solo los nombres que genera [`Storage::open`]: `<prefijo><pid>-<número>.db[-wal|-shm]`.
fn is_ours(path: &Path) -> bool {
    let is_number = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    path.file_name()
        .and_then(|name| name.to_str()?.strip_prefix(FILE_PREFIX)?.split_once('.'))
        .is_some_and(|(id, extension)| {
            matches!(extension, "db" | "db-wal" | "db-shm")
                && id
                    .split_once('-')
                    .is_some_and(|(pid, number)| is_number(pid) && is_number(number))
        })
}

fn run(db: &Connection, mut queue: mpsc::UnboundedReceiver<Command>, oldest: &AtomicU64) {
    let mut cleanup = Cleanup::default();
    while let Some(command) = queue.blocking_recv() {
        // Los permisos se sueltan después de escribir.
        match command {
            Command::Append {
                key,
                block,
                data,
                permit: _permit,
            } => {
                if key.exchange.0 >= oldest.load(Ordering::Relaxed) {
                    // Si falla (disco lleno), `CapturedBody::read` nota que falta el bloque.
                    let _ = insert_block(db, key, block, &data);
                }
            }
            Command::Save {
                store,
                id,
                permit: _permit,
            } => {
                // Si ya no hay store, nadie lo va a leer.
                if let Some(store) = CaptureStore::upgrade(&store) {
                    store.write(id, db);
                }
            }
            // Quien pregunta puede haberse ido.
            Command::Read { key, blocks, reply } => {
                let _ = reply.send(read(db, key, &blocks));
            }
            Command::ReadHeaders { id, reply } => {
                let _ = reply.send(read_headers(db, id));
            }
            Command::ReadMessages { id, from, reply } => {
                let _ = reply.send(read_messages(db, id, from));
            }
            Command::Forget(ids) => cleanup.forgotten.extend(ids),
            // Lo pide quien vacía la captura, y ahora puede haber sitio.
            Command::Prune => cleanup.retry_at = None,
            #[cfg(test)]
            Command::Fill => {
                db.execute_batch("PRAGMA query_only = ON").unwrap();
            }
            #[cfg(test)]
            Command::Pending(reply) => {
                let _ = reply.send(Ok(cleanup.forgotten.len()));
            }
        }
        cleanup.run(db, oldest.load(Ordering::Relaxed), Instant::now());
    }
}

/// Lo que falta por borrar.
#[derive(Default)]
struct Cleanup {
    /// Ya no queda nada de los anteriores a este id.
    pruned: u64,
    forgotten: Vec<ExchangeId>,
    /// Falta si no ha fallado el último intento.
    retry_at: Option<Instant>,
}

impl Cleanup {
    /// Borra lo pendiente y lo de los intercambios anteriores a `live`, todo o nada.
    fn run(&mut self, db: &Connection, live: u64, now: Instant) {
        if live == self.pruned && self.forgotten.is_empty()
            || self.retry_at.is_some_and(|retry_at| now < retry_at)
        {
            return;
        }
        // Estos se borran con los demás anteriores a `live`.
        self.forgotten.retain(|id| id.0 >= live);
        if delete(db, live, &self.forgotten).is_ok() {
            *self = Self {
                pruned: live,
                ..Self::default()
            };
        } else {
            self.retry_at = now.checked_add(DELETE_RETRY);
            // Con el disco lleno llegan también los que no se pudieron escribir, y serían cada vez más.
            self.forgotten
                .retain(|id| is_stored(db, *id).unwrap_or(true));
        }
    }
}

/// Si queda algo de un intercambio. Sus mensajes no están nunca sin sus cabeceras.
fn is_stored(db: &Connection, id: ExchangeId) -> rusqlite::Result<bool> {
    db.prepare(
        "SELECT EXISTS (SELECT 1 FROM body_block WHERE exchange = ?1)
             OR EXISTS (SELECT 1 FROM exchange WHERE id = ?1)",
    )?
    .query_row([id.0.cast_signed()], |row| row.get(0))
}

fn delete(db: &Connection, live: u64, ids: &[ExchangeId]) -> rusqlite::Result<()> {
    let transaction = db.unchecked_transaction()?;
    for query in [
        "DELETE FROM body_block WHERE exchange < ?1",
        "DELETE FROM message WHERE exchange < ?1",
        "DELETE FROM exchange WHERE id < ?1",
    ] {
        transaction.execute(query, [live.cast_signed()])?;
    }
    for query in [
        "DELETE FROM body_block WHERE exchange = ?1",
        "DELETE FROM message WHERE exchange = ?1",
        "DELETE FROM exchange WHERE id = ?1",
    ] {
        let mut query = transaction.prepare(query)?;
        for id in ids {
            query.execute([id.0.cast_signed()])?;
        }
    }
    transaction.commit()
}

fn insert_block(db: &Connection, key: BodyKey, block: u64, data: &[u8]) -> rusqlite::Result<()> {
    db.prepare("INSERT INTO body_block (exchange, side, block, data) VALUES (?1, ?2, ?3, ?4)")?
        .execute(params![
            key.exchange.0.cast_signed(),
            key.side as i64,
            block.cast_signed(),
            data
        ])?;
    Ok(())
}

/// Escribe un intercambio entero o nada.
pub(super) fn save(db: &Connection, id: ExchangeId, record: &Record) -> rusqlite::Result<()> {
    let transaction = db.unchecked_transaction()?;
    let [request, response] = &record.headers;
    transaction
        .prepare(
            "INSERT INTO exchange (id, request_headers, response_headers) VALUES (?1, ?2, ?3)",
        )?
        .execute(params![id.0.cast_signed(), request, response])?;
    for (side, body) in [Side::Request, Side::Response]
        .into_iter()
        .zip(&record.bodies)
    {
        if let Some(body) = body {
            let key = BodyKey { exchange: id, side };
            insert_block(&transaction, key, 0, body)?;
        }
    }
    {
        let mut insert = transaction.prepare(
            "INSERT INTO message
                 (exchange, position, at, sent, kind, code, event_name, event_id, size, data)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        )?;
        for message in &record.messages {
            let (kind, code, name, event) = match &message.kind {
                MessageKind::Text => (0, None, None, None),
                MessageKind::Binary => (1, None, None, None),
                MessageKind::Ping => (2, None, None, None),
                MessageKind::Pong => (3, None, None, None),
                MessageKind::Close(code) => (4, *code, None, None),
                MessageKind::Event { name, id } => (5, None, name.as_ref(), id.as_ref()),
            };
            insert.execute(params![
                id.0.cast_signed(),
                message.index.cast_signed(),
                to_nanos(message.at),
                message.direction == Direction::Sent,
                kind,
                code,
                name,
                event,
                message.size.cast_signed(),
                &message.data[..],
            ])?;
        }
    }
    transaction.commit()
}

fn read_headers(db: &Connection, id: ExchangeId) -> rusqlite::Result<Option<[String; 2]>> {
    db.prepare("SELECT request_headers, response_headers FROM exchange WHERE id = ?1")?
        .query_row([id.0.cast_signed()], |row| Ok([row.get(0)?, row.get(1)?]))
        .optional()
}

fn read_messages(
    db: &Connection,
    id: ExchangeId,
    from: u64,
) -> rusqlite::Result<Vec<StreamMessage>> {
    // Una posición que no cabe en SQLite no la tiene ningún mensaje.
    let from = i64::try_from(from).unwrap_or(i64::MAX);
    db.prepare(
        "SELECT position, at, sent, kind, code, event_name, event_id, size, data FROM message
         WHERE exchange = ?1 AND position >= ?2
         ORDER BY position",
    )?
    .query_map([id.0.cast_signed(), from], read_message)?
    .collect()
}

fn read_message(row: &Row<'_>) -> rusqlite::Result<StreamMessage> {
    Ok(StreamMessage {
        index: row.get::<_, i64>(0)?.cast_unsigned(),
        at: from_nanos(row.get(1)?),
        direction: if row.get(2)? {
            Direction::Sent
        } else {
            Direction::Received
        },
        kind: match row.get(3)? {
            0 => MessageKind::Text,
            1 => MessageKind::Binary,
            2 => MessageKind::Ping,
            3 => MessageKind::Pong,
            4 => MessageKind::Close(row.get(4)?),
            5 => MessageKind::Event {
                name: row.get(5)?,
                id: row.get(6)?,
            },
            other => return Err(rusqlite::Error::IntegralValueOutOfRange(3, other)),
        },
        size: row.get::<_, i64>(7)?.cast_unsigned(),
        data: row.get::<_, Vec<u8>>(8)?.into(),
    })
}

/// Nanosegundos desde 1970, negativos si es anterior: el reloj del sistema puede decir cualquier cosa.
fn to_nanos(time: SystemTime) -> i64 {
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_nanos()).unwrap_or(i64::MAX),
        Err(before) => i64::try_from(before.duration().as_nanos()).map_or(i64::MIN, |nanos| -nanos),
    }
}

fn from_nanos(nanos: i64) -> SystemTime {
    let epoch = SystemTime::UNIX_EPOCH;
    let distance = Duration::from_nanos(nanos.unsigned_abs());
    let time = if nanos < 0 {
        epoch.checked_sub(distance)
    } else {
        epoch.checked_add(distance)
    };
    time.unwrap_or(epoch)
}

fn read(db: &Connection, key: BodyKey, blocks: &RangeInclusive<u64>) -> rusqlite::Result<Vec<u8>> {
    let mut query = db.prepare(
        "SELECT data FROM body_block
         WHERE exchange = ?1 AND side = ?2 AND block BETWEEN ?3 AND ?4
         ORDER BY block",
    )?;
    let mut rows = query.query(params![
        key.exchange.0.cast_signed(),
        key.side as i64,
        blocks.start().cast_signed(),
        blocks.end().cast_signed(),
    ])?;
    let mut data = Vec::new();
    while let Some(row) = rows.next()? {
        data.extend_from_slice(row.get_ref(0)?.as_blob()?);
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reintentar en cada orden repetiría todo el trabajo cada vez, también antes de cada lectura.
    #[test]
    fn a_failed_deletion_waits_before_trying_again() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let left = || -> Vec<i64> {
            let mut query = db.prepare("SELECT exchange FROM body_block").unwrap();
            let rows = query.query_map([], |row| row.get(0)).unwrap();
            rows.collect::<Result<_, _>>().unwrap()
        };
        for id in 0..5 {
            let key = BodyKey {
                exchange: ExchangeId(id),
                side: Side::Request,
            };
            insert_block(&db, key, 0, b"hola").unwrap();
        }
        let writable = |yes: bool| db.pragma_update(None, "query_only", !yes).unwrap();
        let start = Instant::now();
        let mut cleanup = Cleanup::default();

        writable(false);
        cleanup.forgotten = [0, 1, 3, 9].map(ExchangeId).into();
        cleanup.run(&db, 2, start);
        // Los dos primeros caen al vaciar la captura, y del último no hay nada que borrar.
        assert_eq!(cleanup.forgotten, [ExchangeId(3)]);
        writable(true);
        cleanup.run(&db, 2, start + DELETE_RETRY / 2);
        assert_eq!(left(), [0, 1, 2, 3, 4]);
        cleanup.run(&db, 2, start + DELETE_RETRY);
        assert_eq!(left(), [2, 4]);
        assert!(cleanup.forgotten.is_empty());

        // Después de conseguirlo no hay que esperar.
        cleanup.forgotten.push(ExchangeId(4));
        cleanup.run(&db, 2, start + DELETE_RETRY);
        assert_eq!(left(), [2]);
    }

    #[test]
    fn times_survive_whatever_the_clock_says() {
        let epoch = SystemTime::UNIX_EPOCH;
        // Windows cuenta el tiempo de 100 en 100 ns.
        let distance = Duration::from_nanos(1_234_567_800);
        for time in [epoch, epoch + distance, epoch - distance] {
            assert_eq!(from_nanos(to_nanos(time)), time);
        }
        // Dentro de cinco siglos no cabe, pero no hace panic.
        let far = epoch + Duration::from_secs(500 * 366 * 24 * 60 * 60);
        assert_eq!(to_nanos(far), i64::MAX);
        from_nanos(i64::MAX);
        from_nanos(i64::MIN);
    }
}
