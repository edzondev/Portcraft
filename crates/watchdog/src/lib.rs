//! Copia transaccional del proxy por usuario. El bloqueo pertenece al proceso de
//! Portcraft y Windows lo libera incluso si el proceso muere sin ejecutar Drop.
#![cfg(any(windows, test))]

#[cfg(windows)]
mod registry;
#[cfg(test)]
mod tests;
#[cfg(windows)]
mod wininet;
#[cfg(windows)]
#[doc(hidden)]
pub use registry::use_test_key;
#[cfg(windows)]
pub use wininet::{SystemProxy, recover, watch_parent};

use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

const SNAPSHOT: &str = "wininet.json";

// Conservar el tipo y los bytes evita normalizar cadenas, NUL finales o DWORD.
// Los cuatro campos son obligatorios incluso si el valor no existía en el registro.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum Value {
    #[default]
    Missing,
    Present {
        kind: u32,
        bytes: Vec<u8>,
    },
}

impl Value {
    fn text(s: &str) -> Self {
        Self::Present {
            kind: 1, // REG_SZ
            bytes: s
                .encode_utf16()
                .chain([0])
                .flat_map(u16::to_le_bytes)
                .collect(),
        }
    }

    fn dword(n: u32) -> Self {
        Self::Present {
            kind: 4, // REG_DWORD
            bytes: n.to_le_bytes().into(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Settings {
    proxy_enable: Value,
    proxy_server: Value,
    #[serde(rename = "AutoConfigURL")]
    auto_config_url: Value,
    proxy_override: Value,
}

trait Backend {
    fn read(&self) -> io::Result<Settings>;
    fn write(&mut self, settings: &Settings) -> io::Result<()>;
    fn notify(&mut self) -> io::Result<()>;
}

struct Session<B> {
    backend: B,
    path: PathBuf,
    _lock: File,
}

impl<B: Backend> Session<B> {
    /// None si otra instancia tiene el proxy activo o está restaurándolo.
    fn open(directory: &Path, backend: B) -> io::Result<Option<Self>> {
        fs::create_dir_all(directory)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(directory.join("wininet.lock"))?;
        match lock.try_lock() {
            Ok(()) => Ok(Some(Self {
                backend,
                path: directory.join(SNAPSHOT),
                _lock: lock,
            })),
            Err(fs::TryLockError::WouldBlock) => Ok(None),
            Err(fs::TryLockError::Error(e)) => Err(e),
        }
    }

    fn enable(&mut self, port: u16) -> io::Result<()> {
        let before = self.backend.read()?;
        let mut temp = NamedTempFile::new_in(self.path.parent().unwrap_or(Path::new(".")))?;
        serde_json::to_writer(&mut temp, &before)?;
        temp.flush()?;
        temp.as_file().sync_all()?;
        // En el mismo volumen, sin sustituir nunca una copia sin restaurar.
        temp.persist_noclobber(&self.path).map_err(|e| e.error)?;

        let settings = Settings {
            proxy_enable: Value::dword(1),
            proxy_server: Value::text(&format!("127.0.0.1:{port}")),
            ..Settings::default()
        };
        if let Err(error) = self.apply(&settings) {
            self.restore()?;
            return Err(error);
        }
        Ok(())
    }

    fn apply(&mut self, settings: &Settings) -> io::Result<()> {
        // También se notifica si Windows aceptó solo parte de los cambios.
        self.backend.write(settings).and(self.backend.notify())
    }

    fn restore(&mut self) -> io::Result<()> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        self.apply(&serde_json::from_slice(&bytes)?)?;
        // Si la escritura o las notificaciones fallan, el próximo intento aún tiene la copia.
        fs::remove_file(&self.path)
    }
}
