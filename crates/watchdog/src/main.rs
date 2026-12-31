//! Uso: watchdog.exe <pid de Portcraft> [--detach].
#[cfg(windows)]
fn main() -> std::io::Result<()> {
    watchdog::watch_parent(&std::env::args().nth(1).unwrap_or_default())
}

#[cfg(not(windows))]
fn main() {}
