//! Sin `watchdog.exe` al lado, el ejecutable de la UI se lanza a sí mismo como watchdog. No hay
//! copia que restaurar en este perfil temporal, por lo que no se toca el proxy de Windows.
#![cfg(windows)]

use std::{
    io::{BufReader, Read, Write},
    os::windows::process::CommandExt,
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

const DEADLINE: Duration = Duration::from_secs(20);

/// Un proceso que hace de Portcraft. Se cierra también si el test falla.
struct Parent(Child);

impl Parent {
    fn new() -> Self {
        let mut command = Command::new("cmd.exe");
        command
            .args(["/d", "/q"])
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::piped())
            .stdout(Stdio::null());
        Self(command.spawn().unwrap())
    }
}

impl Drop for Parent {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Vuelve cuando el watchdog ya vigila y el proceso que lo lanzó terminó. El canal se cierra al
/// terminar el watchdog, que es entonces el único con el otro extremo de la tubería.
fn detached(parent: &Parent) -> (ChildStdin, mpsc::Receiver<u8>) {
    let profile = tempfile::tempdir().unwrap();
    let mut launcher = Command::new(env!("CARGO_BIN_EXE_ui-gpui"))
        .arg("--watch-parent")
        .arg(parent.0.id().to_string())
        .arg("--detach")
        .env("LOCALAPPDATA", profile.path())
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = launcher.stdout.take().unwrap();
    let (send, output) = mpsc::channel();
    thread::spawn(move || {
        for byte in BufReader::new(stdout).bytes().map_while(Result::ok) {
            let _ = send.send(byte);
        }
    });
    assert_eq!(output.recv_timeout(DEADLINE), Ok(1));
    assert!(output.recv_timeout(DEADLINE).unwrap() <= 1);
    let until = Instant::now() + DEADLINE;
    while launcher.try_wait().unwrap().is_none() {
        assert!(Instant::now() < until, "el proceso intermedio no terminó");
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        output.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout),
        "el watchdog terminó con el proceso que lo lanzó"
    );
    (launcher.stdin.take().unwrap(), output)
}

fn assert_ends(output: &mpsc::Receiver<u8>) {
    assert_eq!(
        output.recv_timeout(DEADLINE),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

#[test]
fn the_detached_watcher_ends_with_portcraft() {
    let parent = Parent::new();
    let (_orders, output) = detached(&parent);
    drop(parent);
    assert_ends(&output);
}

/// Cerrar la tubería sin dar la orden no basta: así es como se ve la muerte de Portcraft.
#[test]
fn the_detached_watcher_ends_when_ordered_but_not_when_the_pipe_closes() {
    let parent = Parent::new();
    let (mut orders, output) = detached(&parent);
    orders.write_all(&[0]).unwrap();
    assert_ends(&output);

    let (orders, output) = detached(&parent);
    drop(orders);
    assert_eq!(
        output.recv_timeout(Duration::from_millis(300)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    drop(parent);
    assert_ends(&output);
}
