//! El binario real espera a un PID real. No existe snapshot en este perfil
//! temporal, por lo que nunca se abre la clave de Internet Settings.
#![cfg(windows)]

use std::{
    io::Read,
    os::windows::process::CommandExt,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

#[test]
fn watcher_waits_for_the_parent_and_exits_after_forced_termination() {
    let profile = tempfile::tempdir().unwrap();
    let mut parent = Command::new("cmd.exe")
        .args(["/d", "/q"])
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut watcher = Command::new(env!("CARGO_BIN_EXE_watchdog"))
        .arg(parent.id().to_string())
        .env("LOCALAPPDATA", profile.path())
        .creation_flags(CREATE_NO_WINDOW)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = [0];
    watcher
        .stdout
        .take()
        .unwrap()
        .read_exact(&mut ready)
        .unwrap();
    assert_eq!(ready, [1]);
    assert!(watcher.try_wait().unwrap().is_none());
    parent.kill().unwrap();
    parent.wait().unwrap();

    let until = Instant::now() + Duration::from_secs(5);
    while watcher.try_wait().unwrap().is_none() {
        assert!(Instant::now() < until, "el watchdog no salió");
        thread::sleep(Duration::from_millis(10));
    }
    assert!(watcher.wait().unwrap().success());
}
