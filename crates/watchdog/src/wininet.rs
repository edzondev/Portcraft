use std::{
    env,
    io::{self, Read, Write},
    os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    path::PathBuf,
    process::{self, Child, Command, Stdio},
};

use windows_sys::Win32::{
    Foundation::{ERROR_INVALID_PARAMETER, WAIT_OBJECT_0},
    System::Threading::{
        CREATE_NO_WINDOW, INFINITE, OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
    },
};

use super::{SNAPSHOT, Session, registry::Registry};

fn directory() -> io::Result<PathBuf> {
    env::var_os("LOCALAPPDATA")
        .filter(|path| !path.is_empty())
        .map(|path| PathBuf::from(path).join("Portcraft"))
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "LOCALAPPDATA is unavailable"))
}

/// Al arrancar y al morir el padre. Otra instancia con el bloqueo conserva su configuración.
pub fn recover() -> io::Result<()> {
    let dir = directory()?;
    if dir.join(SNAPSHOT).try_exists()?
        && let Some(mut session) = Session::open(&dir, Registry)?
    {
        session.restore()?;
    }
    Ok(())
}

/// Mantiene el bloqueo hasta restaurar. Un fallo deja la copia para el watchdog
/// o, si Windows también terminó ese proceso, para el siguiente arranque.
pub struct SystemProxy {
    session: Session<Registry>,
    watcher: Child,
}

impl SystemProxy {
    pub fn enable(port: u16) -> io::Result<Self> {
        let mut session = Session::open(&directory()?, Registry)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "Another Portcraft instance owns the system proxy",
            )
        })?;
        session.restore()?;
        let mut guard = Self {
            session,
            watcher: spawn_watcher()?,
        };
        guard.session.enable(port)?;
        Ok(guard)
    }

    pub fn restore(&mut self) -> io::Result<()> {
        self.session.restore()
    }
}

impl Drop for SystemProxy {
    fn drop(&mut self) {
        if self.restore().is_ok() {
            // Ya no hay copia pendiente. No acumular vigilantes al alternar el proxy.
            let _ = self.watcher.kill();
            let _ = self.watcher.wait();
        }
    }
}

fn spawn_watcher() -> io::Result<Child> {
    let app = env::current_exe()?;
    let companion = app.with_file_name("watchdog.exe");
    // cargo run -p ui-gpui no compila el binario auxiliar. La propia aplicación
    // ofrece el mismo punto de entrada antes de inicializar GPUI.
    let mut command = if companion.is_file() {
        Command::new(companion)
    } else {
        let mut command = Command::new(app);
        command.arg("--watch-parent");
        command
    };
    let mut child = command
        .arg(process::id().to_string())
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut ready = [0];
    if let Some(mut pipe) = child.stdout.take()
        && pipe.read_exact(&mut ready).is_ok()
        && ready == [1]
    {
        return Ok(child);
    }
    let _ = child.kill();
    let _ = child.wait();
    Err(io::Error::other(
        "Could not start the system proxy watchdog",
    ))
}

/// Se abre el proceso antes de autorizar el primer cambio en el registro. El
/// handle sigue identificando al mismo proceso aunque se reutilice su PID.
pub fn watch_parent(pid: &str) -> io::Result<()> {
    let pid = pid
        .parse::<u32>()
        .ok()
        .filter(|pid| *pid != 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Expected a parent PID"))?;
    // SAFETY: solo solicitamos sincronización, sin herencia ni punteros de entrada.
    let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
    if handle.is_null() {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
            return recover();
        }
        return Err(error);
    }
    // SAFETY: OpenProcess devolvió un handle válido y somos su único propietario.
    let parent = unsafe { OwnedHandle::from_raw_handle(handle) };
    let mut pipe = io::stdout().lock();
    pipe.write_all(&[1])?;
    pipe.flush()?;
    // SAFETY: parent permanece abierto durante la espera y tiene permiso SYNCHRONIZE.
    if unsafe { WaitForSingleObject(parent.as_raw_handle(), INFINITE) } != WAIT_OBJECT_0 {
        return Err(io::Error::last_os_error());
    }
    recover()
}
