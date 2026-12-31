use std::{
    env,
    io::{self, Read, Write},
    os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    path::PathBuf,
    process::{self, Child, ChildStdin, Command, Stdio},
    ptr::null_mut,
    sync::mpsc,
    thread,
    time::Duration,
};

use windows_sys::Win32::{
    Foundation::{ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER, WAIT_OBJECT_0},
    System::{
        JobObjects::IsProcessInJob,
        Threading::{
            CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW, GetCurrentProcess, INFINITE, OpenProcess,
            PROCESS_SYNCHRONIZE, WaitForSingleObject,
        },
    },
};

use super::{SNAPSHOT, Session, registry::Registry};

// Dos arranques: el proceso intermedio y el watchdog.
const START_TIMEOUT: Duration = Duration::from_secs(6);
// El primer arranque de la UI también carga las dependencias gráficas.
const UI_START_TIMEOUT: Duration = Duration::from_secs(20);
const EXIT_TIMEOUT: Duration = Duration::from_secs(2);

const DETACH: &str = "--detach";
// Lo escribe el watchdog cuando ya vigila, seguido de si sigue dentro de un job (1) o no (0).
const READY: u8 = 1;
// Lo único que lee.
const STOP: u8 = 0;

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
    watcher: Option<Watcher>,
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

    /// Si el job en el que se abrió Portcraft no dejó salir al watchdog. Lo que termine ese job
    /// los cierra a los dos, y el proxy no se restaura hasta el siguiente arranque.
    pub fn confined(&self) -> bool {
        self.watcher.as_ref().is_some_and(|w| w.confined)
    }

    pub fn restore(&mut self) -> io::Result<()> {
        if self.watcher.is_some() {
            self.session.restore()?;
            // Ya no queda copia pendiente.
            if let Some(watcher) = self.watcher.take() {
                watcher.stop();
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

/// No es hijo de Portcraft, así que solo se le puede hablar por su entrada estándar. Soltarla sin
/// dar la orden no lo detiene: es lo que ocurre cuando Portcraft muere.
struct Watcher {
    orders: ChildStdin,
    confined: bool,
}

impl Watcher {
    fn stop(mut self) {
        // Si no la recibe es que ya terminó. Y si sigue vivo, terminará con Portcraft.
        let _ = self.orders.write_all(&[STOP]);
    }
}

fn spawn_watcher() -> io::Result<Watcher> {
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
    let mut launcher = command
        .arg(process::id().to_string())
        .arg(DETACH)
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut watcher = Watcher {
        orders: launcher
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("Missing watchdog pipe"))?,
        confined: true,
    };
    match wait_for_ready(&mut launcher, timeout) {
        Ok(confined) => {
            watcher.confined = confined;
            Ok(watcher)
        }
        Err(error) => {
            // El watchdog pudo arrancar aunque no contestara a tiempo.
            watcher.stop();
            Err(error)
        }
    }
}

/// Termina cuando el watchdog vigila y el proceso intermedio ya no existe. Devuelve si el watchdog
/// sigue dentro de un job.
fn wait_for_ready(launcher: &mut Child, timeout: Duration) -> io::Result<bool> {
    let result = read_ready(launcher, timeout).and_then(|confined| {
        // Mientras exista, une al watchdog con el árbol de procesos de Portcraft.
        if exited(launcher, EXIT_TIMEOUT) {
            Ok(confined)
        } else {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "System proxy watchdog launcher did not exit in time",
            ))
        }
    });
    if result.is_err() {
        let _ = launcher.kill();
        // Esperar la salida sin depender de que el hijo cierre stdout o de un wait infinito.
        exited(launcher, EXIT_TIMEOUT);
    }
    result
}

fn exited(child: &Child, timeout: Duration) -> bool {
    // SAFETY: Child conserva el handle de proceso durante toda la espera.
    let wait = unsafe { WaitForSingleObject(child.as_raw_handle(), timeout.as_millis() as u32) };
    wait == WAIT_OBJECT_0
}

fn read_ready(child: &mut Child, timeout: Duration) -> io::Result<bool> {
    let mut pipe = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("Missing watchdog pipe"))?;
    let (send, receive) = mpsc::channel();
    // Solo el lector posee la tubería. Al terminar el hijo, read_exact recibe EOF.
    thread::Builder::new()
        .name("watchdog-ready".into())
        .spawn(move || {
            let mut ready = [0; 2];
            let _ = send.send(pipe.read_exact(&mut ready).map(|()| ready));
        })?;
    match receive.recv_timeout(timeout) {
        Ok(Ok([READY, confined])) => Ok(confined != 0),
        Ok(Err(error)) => Err(error),
        Err(mpsc::RecvTimeoutError::Timeout) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "System proxy watchdog did not start in time",
        )),
        _ => Err(io::Error::other("Invalid system proxy watchdog response")),
    }
}

/// Lanza otra vez este ejecutable, sin `DETACH`, y termina. Al quedarse sin su padre, el watchdog ya
/// no está en el árbol de procesos de Portcraft. Hereda las dos tuberías que lo unen a él.
fn detach() -> io::Result<()> {
    let mut args: Vec<_> = env::args_os().skip(1).collect();
    args.pop();
    let mut command = Command::new(env::current_exe()?);
    command.args(args);
    let spawned = command
        .creation_flags(CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB)
        .spawn();
    match spawned {
        // El job no permite salir, como el de cargo. Dentro aún protege si solo muere Portcraft.
        Err(error) if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) => {
            command.creation_flags(CREATE_NO_WINDOW).spawn()
        }
        spawned => spawned,
    }
    .map(drop)
}

/// Windows saca al proceso de los jobs anidados solo hasta el primero que no lo permite: que
/// CREATE_BREAKAWAY_FROM_JOB funcione no significa que esté fuera de todos.
fn confined() -> bool {
    let mut inside = 0;
    // SAFETY: el pseudohandle del proceso actual siempre es válido; sin job pregunta por cualquiera.
    let known = unsafe { IsProcessInJob(GetCurrentProcess(), null_mut(), &mut inside) } != 0;
    // Ante la duda, avisar.
    !known || inside != 0
}

/// Se abre el proceso antes de autorizar el primer cambio en el registro. El
/// handle sigue identificando al mismo proceso aunque se reutilice su PID.
///
/// Con `--detach` como último argumento solo lanza al watchdog fuera del árbol y del job.
pub fn watch_parent(pid: &str) -> io::Result<()> {
    if env::args_os().next_back().is_some_and(|arg| arg == DETACH) {
        return detach();
    }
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

    let (stop, end) = mpsc::channel();
    let died = stop.clone();
    thread::Builder::new()
        .name("watchdog-orders".into())
        .spawn(move || {
            let mut order = [0];
            // Al morir Portcraft la tubería se cierra sin la orden: de eso avisa el otro hilo.
            if io::stdin().read_exact(&mut order).is_ok() && order == [STOP] {
                let _ = stop.send(Ok(End::Stopped));
            }
        })?;
    thread::Builder::new()
        .name("watchdog-parent".into())
        .spawn(move || {
            // SAFETY: parent permanece abierto durante la espera y tiene permiso SYNCHRONIZE.
            let wait = unsafe { WaitForSingleObject(parent.as_raw_handle(), INFINITE) };
            let _ = died.send(match wait {
                WAIT_OBJECT_0 => Ok(End::ParentDied),
                _ => Err(io::Error::last_os_error()),
            });
        })?;

    let mut pipe = io::stdout().lock();
    pipe.write_all(&[READY, u8::from(confined())])?;
    pipe.flush()?;
    match end.recv().map_err(io::Error::other)?? {
        End::Stopped => Ok(()),
        End::ParentDied => recover(),
    }
}

/// Por qué termina el watchdog.
enum End {
    /// Portcraft ya restauró el proxy o no llegó a cambiarlo.
    Stopped,
    ParentDied,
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
