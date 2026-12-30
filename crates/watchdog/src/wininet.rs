use std::{
    env,
    io::{self, Read, Write},
    os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    path::PathBuf,
    process::{self, Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

use windows_sys::Win32::{
    Foundation::{ERROR_INVALID_PARAMETER, WAIT_OBJECT_0},
    System::Threading::{
        CREATE_NO_WINDOW, INFINITE, OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
    },
};

use super::{SNAPSHOT, Session, registry::Registry};

const START_TIMEOUT: Duration = Duration::from_secs(3);
// El primer arranque de la UI también carga las dependencias gráficas.
const UI_START_TIMEOUT: Duration = Duration::from_secs(10);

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
    watcher: Option<Child>,
}

impl SystemProxy {
    pub fn enable(port: u16, cancelled: impl Fn() -> bool) -> io::Result<Self> {
        let mut session = Session::open(&directory()?, Registry)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "Another Portcraft instance owns the system proxy",
            )
        })?;
        session.restore()?;
        let mut guard = Self {
            session,
            watcher: Some(spawn_watcher()?),
        };
        // El usuario pudo cerrar la app mientras el hijo arrancaba.
        if cancelled() {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }
        guard.session.enable(port)?;
        Ok(guard)
    }

    pub fn restore(&mut self) -> io::Result<()> {
        if self.watcher.is_some() {
            self.session.restore()?;
            // Ya no queda copia pendiente. Windows libera el handle al soltar Child.
            if let Some(mut child) = self.watcher.take() {
                let _ = child.kill();
            }
        }
        Ok(())
    }
}

impl Drop for SystemProxy {
    fn drop(&mut self) {
        // Si falla, el vigilante sigue vivo y conserva la oportunidad de recuperar.
        let _ = self.restore();
    }
}

fn spawn_watcher() -> io::Result<Child> {
    let app = env::current_exe()?;
    let companion = app.with_file_name("watchdog.exe");
    // cargo run -p ui-gpui no compila el binario auxiliar. La propia aplicación
    // ofrece el mismo punto de entrada antes de inicializar GPUI.
    let (mut command, timeout) = if companion.is_file() {
        (Command::new(companion), START_TIMEOUT)
    } else {
        let mut command = Command::new(app);
        command.arg("--watch-parent");
        (command, UI_START_TIMEOUT)
    };
    let mut child = command
        .arg(process::id().to_string())
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()?;
    wait_for_ready(&mut child, timeout)?;
    Ok(child)
}

fn wait_for_ready(child: &mut Child, timeout: Duration) -> io::Result<()> {
    let result = read_ready(child, timeout);
    if result.is_err() {
        let _ = child.kill();
        // Esperar la salida sin depender de que el hijo cierre stdout o de un wait infinito.
        // SAFETY: Child conserva el handle de proceso durante toda la espera.
        unsafe { WaitForSingleObject(child.as_raw_handle(), 500) };
    }
    result
}

fn read_ready(child: &mut Child, timeout: Duration) -> io::Result<()> {
    let mut pipe = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("Missing watchdog pipe"))?;
    let (send, receive) = mpsc::channel();
    // Solo el lector posee la tubería. Al terminar el hijo, read_exact recibe EOF.
    thread::Builder::new()
        .name("watchdog-ready".into())
        .spawn(move || {
            let mut ready = [0];
            let _ = send.send(pipe.read_exact(&mut ready).map(|()| ready));
        })?;
    match receive.recv_timeout(timeout) {
        Ok(Ok([1])) => Ok(()),
        Ok(Err(error)) => Err(error),
        Err(mpsc::RecvTimeoutError::Timeout) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "System proxy watchdog did not start in time",
        )),
        _ => Err(io::Error::other("Invalid system proxy watchdog response")),
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn silent_watcher_times_out_and_is_reaped() {
        let mut child = Command::new("powershell.exe")
            .args([
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "Start-Sleep -Seconds 10",
            ])
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();

        let start = Instant::now();
        let error = wait_for_ready(&mut child, Duration::from_millis(100)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(start.elapsed() < Duration::from_secs(5));
        assert!(child.try_wait().unwrap().is_some());
        assert!(!child.wait().unwrap().success());
    }
}
