//! El receptor como lo usa el usuario: en una ventana simulada, con el proxy y los sockets de verdad.
use std::{thread, time::Instant};

use gpui::TestAppContext;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

use super::*;
use crate::{
    studio::replay::tests::App,
    traffic::{MAX_HOOKS, Scope},
};

const LIMIT: Duration = Duration::from_secs(5);
const START: &str = "Receive webhooks";
const STOP: &str = "Stop receiving";
const PROBLEM: &str = "Webhook problem";
const RECEIVER_OFF: &str = "Webhook receiver is off";
const HIDDEN: &str = "Hidden values";
const MORE_PATHS: &str = "More webhook paths";

/// Un puerto que acaba de quedar libre.
fn free_port(app: &App) -> u16 {
    app.origin().0.local_addr().unwrap().port()
}

/// Escribe en un campo del receptor, en lugar de lo que tuviera.
fn fill(app: &mut App, field: &'static str, text: &str) {
    app.click(field);
    app.cx.simulate_keystrokes("ctrl-a");
    app.cx.simulate_input(text);
}

/// Activa el receptor en un puerto libre y lo devuelve.
fn receive_webhooks(app: &mut App, target: &str) -> u16 {
    let port = free_port(app);
    fill(app, "Webhook port", &port.to_string());
    fill(app, "Webhook destination", target);
    app.click(START);
    app.until("el receptor en marcha", |app| app.button(STOP));
    port
}

/// Envía un webhook directamente al receptor, sin pasar por el proxy.
fn post(app: &App, port: u16, path: &str) -> TcpStream {
    let mut client = app.wait(TcpStream::connect(("127.0.0.1", port))).unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: tienda.example\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: 4\r\nConnection: close\r\n\r\nhola"
    );
    app.wait(client.write_all(request.as_bytes())).unwrap();
    client
}

fn response(app: &App, mut client: TcpStream) -> String {
    let mut response = String::new();
    app.wait(client.read_to_string(&mut response)).unwrap();
    response
}

/// Lo que se le explica al usuario.
fn problem(app: &mut App) -> String {
    app.until("el error", |app| app.button(PROBLEM));
    app.read(|studio| match &studio.webhooks.as_ref()?.state {
        State::Off(problem) => problem.clone(),
        _ => None,
    })
    .unwrap()
}

/// Las filas, cuando hay `count` y todas han terminado.
fn rows(app: &mut App, count: usize) -> Vec<UiExchangeSummary> {
    app.until("las filas", |app| {
        app.read(|studio| {
            let rows: Vec<_> = studio.traffic.visible_rows().cloned().collect();
            (rows.len() == count && rows.iter().all(|row| !row.in_progress())).then_some(rows)
        })
    })
}

#[gpui::test]
fn the_receiver_is_turned_on_and_off(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    app.until("el receptor apagado", |app| app.button(START));
    // Dos veces: al apagarlo, el puerto queda libre.
    let port = receive_webhooks(&mut app, "");
    for _ in 0..2 {
        assert!(app.button(START).is_none());
        let client = post(&app, port, "/pagos");
        assert!(response(&app, client).starts_with("HTTP/1.1 200 "));

        app.click(STOP);
        app.until("el receptor apagado", |app| app.button(START));
        drop(app.wait(TcpListener::bind(("127.0.0.1", port))).unwrap());

        // Lo que se escribió sigue ahí.
        app.click(START);
        app.until("el receptor en marcha", |app| app.button(STOP));
    }
    assert_eq!(rows(&mut app, 2).len(), 2);
    app.close();
}

#[gpui::test]
fn a_busy_port_is_explained_and_can_be_retried(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let (busy, _) = app.origin();
    let port = busy.local_addr().unwrap().port();
    fill(&mut app, "Webhook port", &port.to_string());
    app.click(START);
    let problem = problem(&mut app);
    let expected = format!("Port {port} is already in use.");
    assert!(problem.starts_with(&expected), "{problem}");
    assert!(app.button(STOP).is_none());

    drop(busy);
    app.click(START);
    app.until("el receptor en marcha", |app| app.button(STOP));
    assert!(app.button(PROBLEM).is_none());
    app.close();
}

#[gpui::test]
fn an_invalid_destination_does_not_start_anything(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let port = free_port(&app);
    fill(&mut app, "Webhook port", &port.to_string());
    // Fuera de este equipo, y el propio receptor.
    for (target, expected) in [
        ("http://example.com/", "on this PC"),
        (&format!("localhost:{port}"), "cannot be this receiver"),
    ] {
        fill(&mut app, "Webhook destination", target);
        app.click(START);
        let problem = problem(&mut app);
        assert!(problem.contains(expected), "{problem}");
        assert!(app.button(STOP).is_none());
        drop(app.wait(TcpListener::bind(("127.0.0.1", port))).unwrap());
    }
    app.close();
}

/// Cuenta por dónde entró cada una, y no su ruta ni la dirección a la que iba.
#[gpui::test]
fn only_what_the_receiver_gets_is_a_webhook(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let port = receive_webhooks(&mut app, "");
    let client = post(&app, port, "/pagos?tienda=1");
    assert!(response(&app, client).starts_with("HTTP/1.1 200 "));

    // Una ruta de webhook que pasa por el proxy.
    let (origin, url) = app.origin();
    let client = app.send(&format!("{url}/api/webhooks/stripe"), "");
    let (_, stream) = app.receive(&origin);
    app.answer(stream, "200 OK");
    response(&app, client);

    // El proxy captura lo que envía al receptor, y el receptor lo que recibe.
    let client = app.send(
        &format!("http://127.0.0.1:{port}/api/webhooks/github"),
        "Content-Type: application/x-www-form-urlencoded\r\n",
    );
    response(&app, client);

    let marked: Vec<_> = rows(&mut app, 4)
        .iter()
        .map(|row| (row.path.clone(), row.webhook().map(str::to_owned)))
        .collect();
    assert_eq!(
        marked,
        [
            ("/pagos?tienda=1", Some("/pagos")),
            ("/api/webhooks/stripe/", None),
            ("/api/webhooks/github/", None),
            ("/api/webhooks/github/", Some("/api/webhooks/github/")),
        ]
        .map(|(path, hook)| (path.to_owned(), hook.map(str::to_owned)))
    );

    let studio = app.studio.clone();
    studio.update(app.cx, |studio, _| {
        let traffic = &mut studio.traffic;
        assert_eq!(traffic.hooks.len(), 2);
        traffic.only_hooks = true;
        traffic.refilter();
        assert_eq!(traffic.visible, [0, 3]);
        traffic.set_scope(Scope::Hook("/pagos".to_owned()));
        assert_eq!(traffic.visible, [0]);
        traffic.only_hooks = false;
        traffic.set_scope(Scope::All);
    });

    // Las dos filas llevan lo mismo, y a otro programa que ocupe el puerto no le llega ninguna.
    let ids: Vec<_> = rows(&mut app, 4).iter().map(|row| row.id).collect();
    app.click(STOP);
    app.until("el receptor apagado", |app| app.button(START));
    let other = app.wait(TcpListener::bind(("127.0.0.1", port))).unwrap();
    for id in &ids[2..] {
        app.edit(*id);
        assert!(app.button(RECEIVER_OFF).is_some());
        app.click("Send");
        app.read(|studio| assert!(studio.replay.is_none()));
        app.cx.simulate_keystrokes("escape");
    }
    assert!(app.wait(async { timeout(Duration::ZERO, other.accept()).await.is_err() }));
    assert_eq!(rows(&mut app, 4).len(), 4);
    app.close();
}

#[gpui::test]
fn a_webhook_is_forwarded_and_replayed_like_any_other_request(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let (destination, url) = app.origin();
    let port = receive_webhooks(&mut app, &format!("{url}/destino"));
    let client = post(&app, port, "/pagos?tienda=1");
    let (request, stream) = app.receive(&destination);
    assert!(request.starts_with("POST /destino?tienda=1 HTTP/1.1\r\n"));
    app.answer(stream, "202 Accepted");
    assert!(response(&app, client).starts_with("HTTP/1.1 202 "));
    let original = rows(&mut app, 1).remove(0);

    app.edit(original.id);
    app.click("Send");
    let (request, stream) = app.receive(&destination);
    assert!(request.starts_with("POST /destino?tienda=1 HTTP/1.1\r\n"));
    app.answer(stream, "200 OK");

    // El replay pasa por el receptor, y es una sola fila.
    let rows = rows(&mut app, 2);
    let seen: Vec<_> = rows
        .iter()
        .map(|row| (row.replay_of, row.webhook().is_some(), row.status))
        .collect();
    assert_eq!(
        seen,
        [
            (None, true, Some(202)),
            (Some(original.id), true, Some(200)),
        ]
    );
    app.close();
}

/// El puerto puede ser ahora de otro programa, que no tiene por qué recibir el webhook.
#[gpui::test]
fn a_webhook_is_only_replayed_while_its_receiver_is_on(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let port = receive_webhooks(&mut app, "");
    let client = post(&app, port, "/pagos");
    response(&app, client);
    let id = rows(&mut app, 1).remove(0).id;
    app.edit(id);
    assert!(app.button(RECEIVER_OFF).is_none());

    app.click(STOP);
    app.until("el aviso", |app| app.button(RECEIVER_OFF));
    app.until("el receptor apagado", |app| app.button(START));
    let other = app.wait(TcpListener::bind(("127.0.0.1", port))).unwrap();
    app.click("Send");
    app.read(|studio| assert!(studio.replay.is_none()));

    // En otro puerto tampoco.
    receive_webhooks(&mut app, "");
    assert!(app.button(RECEIVER_OFF).is_some());
    app.click("Send");
    app.read(|studio| assert!(studio.replay.is_none()));
    app.click(STOP);
    app.until("el receptor apagado", |app| app.button(START));
    assert!(app.wait(async { timeout(Duration::ZERO, other.accept()).await.is_err() }));
    drop(other);

    fill(&mut app, "Webhook port", &port.to_string());
    app.click(START);
    app.until("el receptor en marcha", |app| app.button(STOP));
    assert!(app.button(RECEIVER_OFF).is_none());
    app.click("Send");
    let rows = rows(&mut app, 2);
    assert!(rows.iter().all(|row| row.status == Some(200)));
    app.close();
}

/// El receptor está ocupado y atiende la repetición cuando la captura ya está vacía.
#[gpui::test]
fn a_replayed_webhook_does_not_come_back_after_clearing(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let (destination, url) = app.origin();
    let port = free_port(&app);
    app.until("el receptor apagado", |app| app.button(START));
    let config = WebhookConfig {
        port,
        max_connections: 1,
        forward_to: Some(url.parse().unwrap()),
        ..WebhookConfig::default()
    };
    let studio = app.studio.clone();
    studio.update(app.cx, |studio, cx| {
        studio.request_webhooks(Action::Start(config), "Starting…", cx);
    });
    app.until("el receptor en marcha", |app| app.button(STOP));
    let deliver = |app: &App| {
        let (_, stream) = app.receive(&destination);
        app.answer(stream, "200 OK");
    };
    let client = post(&app, port, "/pagos");
    deliver(&app);
    response(&app, client);
    let id = rows(&mut app, 1).remove(0).id;
    app.edit(id);

    // Ocupa la única conexión sin llegar a ser una petición.
    let mut busy = app.wait(TcpStream::connect(("127.0.0.1", port))).unwrap();
    app.wait(busy.write_all(b"POST / HTTP/1.1\r\n")).unwrap();
    thread::sleep(Duration::from_millis(100));
    app.click("Send");
    app.until("la fila del replay", |app| {
        app.read(|studio| (studio.traffic.len() == 2).then_some(()))
    });
    // De sobra para que conecte y envíe la petición, que se queda en la cola del receptor.
    thread::sleep(Duration::from_millis(300));
    app.click("Clear traffic");
    drop(busy);
    deliver(&app);
    app.until("el final del replay", |app| {
        app.read(|studio| (!studio.replaying()).then_some(()))
    });
    // Al reanudar se vuelve a leer la captura entera.
    app.click("Pause");
    app.click("Resume");
    app.cx.executor().advance_clock(POLL_INTERVAL);
    app.cx.run_until_parked();
    assert_eq!(app.read(|studio| studio.traffic.len()), 0);

    let client = post(&app, port, "/nuevo");
    deliver(&app);
    response(&app, client);
    let row = rows(&mut app, 1).remove(0);
    assert_eq!((row.webhook(), row.replay_of), (Some("/nuevo"), None));
    app.close();
}

/// Completar los valores no basta si el receptor sigue apagado, y al revés: se dicen las dos cosas.
#[gpui::test]
fn a_missing_receiver_does_not_hide_the_missing_values(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let port = receive_webhooks(&mut app, "");
    // Lo que falta está en la URL, que es también la que dice si va al receptor.
    let client = post(&app, port, "/pagos?token=s3cr3t");
    response(&app, client);
    let id = rows(&mut app, 1).remove(0).id;
    app.edit(id);
    assert!(app.button(HIDDEN).is_some() && app.button(RECEIVER_OFF).is_none());

    app.click(STOP);
    app.until("el receptor apagado", |app| app.button(START));
    let (hidden, off) = (app.button(HIDDEN), app.button(RECEIVER_OFF));
    let (hidden, off) = (hidden.unwrap(), off.unwrap());
    assert!(!hidden.intersects(&off), "{hidden:?} {off:?}");

    // Al volver al formulario, el cursor está en lo que falta. Una vez completado queda el otro aviso.
    app.edit(id);
    app.cx.simulate_input("completado");
    assert!(app.button(HIDDEN).is_none() && app.button(RECEIVER_OFF).is_some());
    app.click("Send");
    app.read(|studio| assert!(studio.replay.is_none()));

    app.click(START);
    app.until("el receptor en marcha", |app| app.button(STOP));
    assert!(app.button(HIDDEN).is_none() && app.button(RECEIVER_OFF).is_none());
    app.click("Send");
    assert_eq!(rows(&mut app, 2)[1].status, Some(200));
    app.close();
}

/// Quien envía los webhooks elige la ruta: con una distinta cada vez, la barra lateral no tendría fin.
#[gpui::test]
fn only_some_webhook_paths_are_listed(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let port = receive_webhooks(&mut app, "");
    let client = post(&app, port, "/pagos");
    response(&app, client);
    let row = rows(&mut app, 1).remove(0);
    let studio = app.studio.clone();
    for (extra, is_cut) in [(MAX_HOOKS as u64 - 1, false), (1, true)] {
        studio.update(app.cx, |studio, cx| {
            let first = studio.traffic.len() as u64;
            let rows = (first..first + extra).map(|id| UiExchangeSummary {
                id,
                path: format!("/pagos/{id}"),
                ..row.clone()
            });
            studio.traffic.ingest(rows.collect());
            cx.notify();
        });
        app.cx.run_until_parked();
        assert_eq!(app.button(MORE_PATHS).is_some(), is_cut);
    }
    app.close();
}

/// Ni un webhook a medias ni un destino que no contesta retrasan el cierre.
#[gpui::test]
fn quitting_stops_the_receiver_without_waiting(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let (destination, url) = app.origin();
    let port = receive_webhooks(&mut app, &url);
    let waiting = post(&app, port, "/lento");
    let _unanswered = app.receive(&destination);
    let mut unfinished = app.wait(TcpStream::connect(("127.0.0.1", port))).unwrap();
    app.wait(unfinished.write_all(b"POST / HTTP/1.1\r\nHost: a\r\n"))
        .unwrap();

    let App {
        studio,
        cx,
        runtime,
        proxy,
    } = app;
    drop(studio);
    cx.update(|window, _| window.remove_window());
    let start = Instant::now();
    runtime.block_on(proxy.stop()).unwrap();
    assert!(start.elapsed() < gpui::SHUTDOWN_TIMEOUT);
    runtime.block_on(async {
        drop(TcpListener::bind(("127.0.0.1", port)).await.unwrap());
        for mut client in [waiting, unfinished] {
            // Da igual si la conexión se cierra o se corta.
            let closed = timeout(LIMIT, client.read_to_end(&mut Vec::new())).await;
            let _ = closed.expect("la conexión sigue abierta");
        }
    });
}
