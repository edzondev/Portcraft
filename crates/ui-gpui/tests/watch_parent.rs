//! El modo auxiliar del ejecutable de la UI debe funcionar sin ventana ni watchdog.exe.
#![cfg(windows)]

use std::{
    io::Read,
    os::windows::process::CommandExt,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

#[test]
fn ui_watch_parent_acknowledges_and_exits_with_its_parent() {
    let profile = tempfile::tempdir().unwrap();
    let mut parent = Command::new("cmd.exe")
        .args(["/d", "/q"])
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut watcher = Command::new(env!("CARGO_BIN_EXE_ui-gpui"))
        .arg("--watch-parent")
        .arg(parent.id().to_string())
        .env("LOCALAPPDATA", profile.path())
        .creation_flags(CREATE_NO_WINDOW)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = watcher.stdout.take().unwrap();
    let (send, ready) = mpsc::channel();
    thread::spawn(move || {
        let mut byte = [0];
        let _ = send.send(stdout.read_exact(&mut byte).map(|()| byte));
    });
    // Dejar margen a la primera carga del binario de GPUI en CI.
    let ack = ready.recv_timeout(Duration::from_secs(15));
    let waiting = watcher.try_wait().unwrap().is_none();
    parent.kill().unwrap();
    parent.wait().unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while watcher.try_wait().unwrap().is_none() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    if watcher.try_wait().unwrap().is_none() {
        watcher.kill().unwrap();
    }
    let status = watcher.wait().unwrap();
    assert_eq!(ack.unwrap().unwrap(), [1]);
    assert!(waiting);
    assert!(status.success());
    assert!(!profile.path().join("Portcraft/wininet.json").exists());
}
