//! Una sesión con más peticiones de las que caben en memoria, en una ventana simulada con un proxy de
//! verdad.
use std::ops::Range;

use gpui::TestAppContext;
use proxy_core::CaptureConfig;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use super::{replay::tests::App, *};

/// Origen que contesta a cada petición con su ruta. Se atiende mientras se usa `App::wait`.
fn echo(app: &App) -> String {
    let (listener, url) = app.origin();
    app.runtime.spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(answer(stream));
        }
    });
    url
}

/// Hasta que el proxy cierra la conexión.
async fn answer(mut stream: TcpStream) -> io::Result<()> {
    loop {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await?);
        }
        let head = String::from_utf8_lossy(&head);
        let path = head.split(' ').nth(1).unwrap_or_default();
        let response = format!("HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n{path:>6}");
        stream.write_all(response.as_bytes()).await?;
    }
}

/// Hace una petición por cada número y espera a que acaben todas.
fn get_many(app: &mut App, url: &str, numbers: Range<u64>) {
    let last = numbers.end - 1;
    let proxy = app.address();
    // De pocas en pocas: lo que se espera cada vez tiene un límite.
    for start in numbers.clone().step_by(200) {
        app.wait(async {
            let mut client = TcpStream::connect(proxy).await.unwrap();
            for number in start..numbers.end.min(start + 200) {
                let request = format!("GET {url}/{number} HTTP/1.1\r\nHost: localhost\r\n\r\n");
                client.write_all(request.as_bytes()).await.unwrap();
                let mut response = Vec::new();
                while !response.ends_with(format!("\r\n\r\n{:>6}", format!("/{number}")).as_bytes())
                {
                    response.push(client.read_u8().await.unwrap());
                }
            }
        });
    }
    app.until("la última petición", |app| {
        app.read(|studio| {
            let row = studio.traffic.rows().last()?;
            (row.path == format!("/{last}") && !row.in_progress()).then_some(())
        })
    });
}

fn ids(app: &App) -> Vec<u64> {
    app.read(|studio| studio.traffic.rows().map(|row| row.id).collect())
}

/// Hace clic en una fila, como si se viera, y espera a su detalle.
fn open(app: &mut App, id: u64) {
    let studio = app.studio.clone();
    studio.update_in(app.cx, |studio, window, cx| studio.choose(id, window, cx));
    app.until("el detalle", |app| {
        app.read(|studio| {
            assert!(!matches!(studio.panel, Panel::Gone));
            matches!(studio.panel, Panel::Ready(_)).then_some(())
        })
    });
    let selected = app.read(|studio| studio.traffic.selected().map(|row| row.id));
    assert_eq!(selected, Some(id));
}

/// Abre el Diff de dos filas.
fn compare(app: &mut App, sides: [u64; 2]) {
    let studio = app.studio.clone();
    studio.update(app.cx, |studio, cx| {
        let sides = sides.map(|id| studio.traffic.get(id).cloned());
        studio.compare(sides, 1, cx);
    });
}

/// Una línea de cada lado que solo está en él: su respuesta.
fn compared(app: &mut App, sides: [&str; 2]) {
    let (_, shown) = app.compared(|_| true);
    for side in sides {
        assert!(shown.contains(&format!("{side:>6}\n")), "{shown}");
    }
}

#[gpui::test]
fn old_requests_are_opened_and_compared_after_the_first_thousand(cx: &mut TestAppContext) {
    const COUNT: u64 = 1200;
    let mut app = App::open(cx);
    let url = echo(&app);
    get_many(&mut app, &url, 0..COUNT);
    assert_eq!(app.read(|studio| studio.traffic.len()) as u64, COUNT);
    assert_eq!(app.read(|studio| studio.discarded), Discarded::default());

    open(&mut app, 0);
    compare(&mut app, [0, COUNT - 1]);
    compared(&mut app, ["/0", "/1199"]);
    // Y al elegir otra en la tabla.
    let studio = app.studio.clone();
    studio.update_in(app.cx, |studio, window, cx| studio.choose(1, window, cx));
    compared(&mut app, ["/0", "/1"]);
    app.close();
}

#[gpui::test]
fn what_is_being_looked_at_stays_and_the_rest_is_counted(cx: &mut TestAppContext) {
    let mut app = App::open_with(
        cx,
        CaptureConfig {
            max_entries: 5,
            max_disk_size: 1000,
            ..CaptureConfig::default()
        },
    );
    let url = echo(&app);
    get_many(&mut app, &url, 0..4);
    assert_eq!(ids(&app), [0, 1, 2, 3]);

    // La seleccionada, y el Diff con otras dos.
    open(&mut app, 2);
    compare(&mut app, [0, 1]);
    get_many(&mut app, &url, 4..60);
    let shown = ids(&app);
    assert_eq!(shown[..3], [0, 1, 2]);
    assert!((5..50).contains(&shown.len()), "{}", shown.len());
    let gone = 60 - shown.len();
    assert_eq!(app.read(|studio| studio.discarded.over_limit), gone as u64);
    let notice = |app: &App| {
        let notice = app.read(|studio| discard_notices(studio.discarded).next().unwrap());
        &*notice.leak()
    };
    let text = notice(&app);
    assert!(text.starts_with(&format!("{gone} requests were discarded")));
    assert!(app.button(text).is_some());
    compare(&mut app, [0, 1]);
    compared(&mut app, ["/0", "/1"]);

    // Al cerrar el Diff solo queda la seleccionada.
    app.click("Close");
    get_many(&mut app, &url, 60..80);
    let shown = ids(&app);
    assert_eq!(shown[0], 2);
    assert!(shown[1] > 3);
    open(&mut app, 2);

    // La cuenta es la de lo que falta desde que se vació la captura.
    let text = notice(&app);
    app.click("Clear traffic");
    app.cx.run_until_parked();
    assert!(app.button(text).is_none());
    get_many(&mut app, &url, 80..81);
    assert_eq!(app.read(|studio| studio.discarded), Discarded::default());
    app.close();
}

/// Lo que se va por arriba no mueve lo que se está leyendo.
#[gpui::test]
fn discarding_old_requests_does_not_move_the_table(cx: &mut TestAppContext) {
    let mut app = App::open_with(
        cx,
        CaptureConfig {
            max_entries: 100,
            max_disk_size: 0,
            ..CaptureConfig::default()
        },
    );
    let url = echo(&app);
    get_many(&mut app, &url, 0..100);
    open(&mut app, 0);
    let scroll = app.read(|studio| studio.scroll.clone());
    scroll.scroll_to_item_strict(50, ScrollStrategy::Top);
    app.studio.update(app.cx, |studio, cx| {
        studio.viewport.update(cx, |_, cx| cx.notify())
    });
    app.cx.run_until_parked();
    let first = |app: &App| {
        app.read(|studio| {
            studio
                .traffic
                .row(table::first_shown(&studio.scroll))
                .unwrap()
                .id
        })
    };
    assert_eq!(first(&app), 50);
    get_many(&mut app, &url, 100..110);
    assert_eq!(ids(&app)[..2], [0, 11]);
    assert_eq!(first(&app), 50);
    app.close();
}
