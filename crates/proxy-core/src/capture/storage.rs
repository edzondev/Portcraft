//! Cuerpos grandes en una base de datos SQLite temporal, atendida por un hilo propio.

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
};

use rusqlite::{Connection, params};
use tokio::sync::{mpsc, oneshot};

use super::{ExchangeId, Side};

/// Un cuerpo que no pasa de aquí se queda en memoria; los demás se guardan en bloques así.
pub(super) const BLOCK_SIZE: usize = 64 * 1024;
/// Bloques que esperan a SQLite: 16 MB como máximo.
const QUEUE_BLOCKS: usize = 256;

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
    commands: mpsc::Sender<Command>,
    /// Los intercambios anteriores a este id ya no están en memoria y sus cuerpos sobran.
    oldest: Arc<AtomicU64>,
}

#[derive(Debug)]
enum Command {
    Append {
        key: BodyKey,
        block: u64,
        data: Vec<u8>,
    },
    Read {
        key: BodyKey,
        blocks: RangeInclusive<u64>,
        reply: oneshot::Sender<rusqlite::Result<Vec<u8>>>,
    },
    /// Borra ya los cuerpos que sobran, sin esperar a la siguiente operación.
    Prune,
}

impl Storage {
    pub(super) async fn open(directory: PathBuf) -> io::Result<Self> {
        let (commands, queue) = mpsc::channel(QUEUE_BLOCKS);
        let (ready, opened) = oneshot::channel();
        let oldest = Arc::new(AtomicU64::new(0));
        let storage = Self {
            commands,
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
        self.commands
            .try_send(Command::Append { key, block, data })
            .map_err(|error| match error.into_inner() {
                Command::Append { data, .. } => data,
                Command::Read { .. } | Command::Prune => Vec::new(),
            })
    }

    /// Devuelve seguidos los bloques que encuentre; quien llama comprueba que no falte ninguno.
    pub(super) async fn read(
        &self,
        key: BodyKey,
        blocks: RangeInclusive<u64>,
    ) -> io::Result<Vec<u8>> {
        let (reply, data) = oneshot::channel();
        self.commands
            .send(Command::Read { key, blocks, reply })
            .await
            .map_err(io::Error::other)?;
        data.await
            .map_err(io::Error::other)?
            .map_err(io::Error::other)
    }

    pub(super) fn forget_before(&self, id: ExchangeId) {
        self.oldest.fetch_max(id.0, Ordering::Relaxed);
    }

    pub(super) fn prune(&self) {
        // Con la cola llena no hace falta: cualquier operación pendiente borra antes lo que sobra.
        let _ = self.commands.try_send(Command::Prune);
    }
}

fn create(directory: &Path, path: &Path) -> io::Result<Connection> {
    fs::create_dir_all(directory)?;
    remove_abandoned(directory)?;
    let db = Connection::open(path).map_err(io::Error::other)?;
    // Sin `synchronous`: tras un corte de luz este archivo ya no le sirve a nadie.
    db.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = OFF;
         CREATE TABLE body_block (
             exchange INTEGER NOT NULL,
             side INTEGER NOT NULL,
             block INTEGER NOT NULL,
             data BLOB NOT NULL,
             PRIMARY KEY (exchange, side, block)
         );",
    )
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

fn run(db: &Connection, mut queue: mpsc::Receiver<Command>, oldest: &AtomicU64) {
    let mut pruned = 0;
    while let Some(command) = queue.blocking_recv() {
        let live = oldest.load(Ordering::Relaxed);
        if live != pruned
            && db
                .execute(
                    "DELETE FROM body_block WHERE exchange < ?1",
                    [live.cast_signed()],
                )
                .is_ok()
        {
            pruned = live;
        }
        match command {
            Command::Append { key, block, data } => {
                if key.exchange.0 >= live {
                    // Si falla (disco lleno), `CapturedBody::read` nota que falta el bloque.
                    let _ = db.execute(
                        "INSERT INTO body_block (exchange, side, block, data) VALUES (?1, ?2, ?3, ?4)",
                        params![key.exchange.0.cast_signed(), key.side as i64, block.cast_signed(), data],
                    );
                }
            }
            Command::Read { key, blocks, reply } => {
                // Quien preguntó puede haberse ido.
                let _ = reply.send(read(db, key, &blocks));
            }
            Command::Prune => {}
        }
    }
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
