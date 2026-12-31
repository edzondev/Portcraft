//! Repetir una petición: qué falta por completar y, en una ventana simulada con un proxy de verdad,
//! qué se le ofrece al usuario en cada paso.
use std::{thread, time::Instant};

use gpui::{Bounds, Modifiers, TestAppContext, VisualTestContext};
use gpui_component::Root;
use proxy_core::CaptureConfig;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::{self, Runtime},
    time::timeout,
};

use super::*;
use crate::proxy::ProxyThread;

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

fn text(body: &str) -> ReplayBody {
    ReplayBody::Text(body.to_owned())
}

#[test]
fn every_hidden_value_is_found_where_it_is() {
    let url = "https://localhost/año?token=[REDACTADO]&page=2";
    let headers = "accept: */*\nauthorization: [REDACTADO]\ncookie: a=[REDACTADO]\nx-id: 1";
    let body = r#"{"password":"[REDACTADO]","pin":[REDACTADO]}"#;
    let found = hidden(url, headers, &text(body));
    let labels: Vec<_> = found.iter().map(|value| value.label.as_str()).collect();
    assert_eq!(labels, ["URL", "authorization", "cookie", "Body"]);
    for value in &found {
        let text = match value.field {
            Field::Url => url,
            Field::Headers => headers,
            Field::Body => body,
        };
        assert_eq!(&text[value.range.clone()], REDACTED);
    }
    assert!(found[1].range.end < found[2].range.start);
}

#[test]
fn a_hidden_value_is_completed_or_removed_one_at_a_time() {
    let url = "https://localhost/?page=2";
    let headers = "authorization: Bearer abc\nx-id: 1";
    let find = |body| hidden(url, headers, &text(body));
    let first = find(r#"{"password":"[REDACTADO]","pin":[REDACTADO]}"#);
    let second = find(r#"{"password":"abc","pin":[REDACTADO]}"#);
    assert_eq!((first.len(), second.len()), (1, 1));
    assert_ne!(first, second);
    assert_eq!(find(r#"{"password":"abc"}"#), []);
}

#[test]
fn a_body_that_was_not_captured_has_to_be_written_again() {
    let found = |body| hidden("https://localhost/", "accept: */*", &body).len();
    assert_eq!(found(ReplayBody::Unavailable { size: 9 }), 1);
    assert_eq!(found(text("")), 0);
    assert_eq!(found(ReplayBody::Binary(vec![0, 159].into())), 0);
}

#[test]
fn headers_are_read_as_they_are_shown() {
    let text = "accept: */*\nx-time: 12:30\nx-empty: \nset-cookie: a\nset-cookie: b";
    let headers = parse_headers(text).unwrap();
    assert_eq!(header_lines(&headers), text);
    // Y también escritas con menos cuidado.
    let headers = parse_headers("\r\n  Accept :*/*  \r\n\n").unwrap();
    assert_eq!(header_lines(&headers), "Accept: */*");

    let error = parse_headers("accept: */*\n\nBearer secreto").unwrap_err();
    assert!(error.contains("line 3"), "{error}");
    assert!(!error.contains("secreto"), "{error}");
}

/// Lo mismo que abre `main`, con otro puerto y sin buscar la CA de quien lanza el test.
pub struct App<'a> {
    pub studio: Entity<Studio>,
    pub cx: &'a mut VisualTestContext,
    /// El del cliente y los orígenes.
    pub runtime: Runtime,
    pub proxy: ProxyThread,
}

impl<'a> App<'a> {
    pub fn open(cx: &'a mut TestAppContext) -> Self {
        Self::open_with(cx, CaptureConfig::default())
    }

    pub fn open_with(cx: &'a mut TestAppContext, config: CaptureConfig) -> Self {
        // El proxy y los replays despiertan a Studio desde sus hilos.
        cx.executor().allow_parking();
        cx.update(gpui_component::init);
        let setup = https::Setup {
            directory: None,
            ..https::Setup::default()
        };
        let address = LOOPBACK.parse().unwrap();
        let (proxy, startup) = proxy::start(address, config, setup);
        let (root, cx) = cx.add_window_view(|window, cx| {
            let studio = cx.new(|cx| Studio::new(Some(startup), None, window, cx));
            Root::new(studio, window, cx)
        });
        let studio = root.read_with(cx, |root, _| root.view().clone().downcast().unwrap());
        let mut runtime = runtime::Builder::new_current_thread();
        Self {
            studio,
            cx,
            runtime: runtime.enable_all().build().unwrap(),
            proxy,
        }
    }

    /// GPUI no cierra la ventana al acabar el test, y la captura no se borra mientras Studio la tenga.
    pub fn close(self) {
        drop(self.studio);
        self.cx.update(|window, _| window.remove_window());
        self.runtime.block_on(self.proxy.stop()).unwrap();
    }

    pub fn wait<T>(&self, action: impl Future<Output = T>) -> T {
        let action = async { timeout(LIMIT, action).await };
        self.runtime.block_on(action).expect("no terminó")
    }

    pub fn read<T>(&self, read: impl FnOnce(&Studio) -> T) -> T {
        self.studio.read_with(self.cx, |studio, _| read(studio))
    }

    /// Deja trabajar a Studio hasta que haya algo.
    pub fn until<T>(&mut self, what: &str, mut find: impl FnMut(&mut Self) -> Option<T>) -> T {
        let start = Instant::now();
        loop {
            if let Some(found) = find(self) {
                return found;
            }
            assert!(start.elapsed() < LIMIT, "no apareció: {what}");
            thread::sleep(Duration::from_millis(5));
            self.cx.executor().advance_clock(POLL_INTERVAL);
            self.cx.run_until_parked();
        }
    }

    /// Dónde se ve un botón, si se ve.
    pub fn button(&mut self, label: &'static str) -> Option<Bounds<Pixels>> {
        self.cx.debug_bounds(label)
    }

    /// Hace clic en un botón en cuanto se ve.
    pub fn click(&mut self, label: &'static str) {
        let button = self.until(label, |app| app.button(label));
        self.cx.simulate_click(button.center(), Modifiers::none());
    }

    pub fn origin(&self) -> (TcpListener, String) {
        let listener = self.wait(TcpListener::bind(LOOPBACK)).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        (listener, url)
    }

    /// La siguiente petición que recibe un origen, y dónde contestarla.
    pub fn receive(&self, origin: &TcpListener) -> (String, TcpStream) {
        self.wait(async {
            let (mut stream, _) = origin.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\nhola") {
                request.push(stream.read_u8().await.unwrap());
            }
            (String::from_utf8(request).unwrap(), stream)
        })
    }

    pub fn answer(&self, mut stream: TcpStream, status: &str) {
        let response =
            format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        self.wait(stream.write_all(response.as_bytes())).unwrap();
    }

    /// Dónde escucha el proxy, en cuanto arranca.
    pub fn address(&mut self) -> SocketAddr {
        self.until("el proxy", |app| {
            app.read(|studio| match studio.feed {
                Feed::Live { address, .. } => address,
                _ => None,
            })
        })
    }

    /// Envía una petición por el proxy. Devuelve la conexión del cliente.
    pub fn send(&mut self, url: &str, headers: &str) -> TcpStream {
        let proxy = self.address();
        let request = format!(
            "POST {url}/ HTTP/1.1\r\nHost: localhost\r\n{headers}Content-Length: 4\r\nConnection: close\r\n\r\nhola"
        );
        let mut client = self.wait(TcpStream::connect(proxy)).unwrap();
        self.wait(client.write_all(request.as_bytes())).unwrap();
        client
    }

    /// La única fila de la tabla, cuando ya está como dice `ready`.
    fn row(&mut self, ready: impl Fn(&UiExchangeSummary) -> bool) -> UiExchangeSummary {
        self.until("la petición", |app| {
            app.read(|studio| studio.traffic.row(0).filter(|row| ready(row)).cloned())
        })
    }

    /// Abre una petición y el formulario para repetirla.
    pub fn edit(&mut self, id: u64) -> Entity<Form> {
        let studio = self.studio.clone();
        studio.update_in(self.cx, |studio, window, cx| studio.inspect(id, window, cx));
        self.click("Replay");
        self.until("el formulario", |app| {
            app.read(|studio| studio.draft.clone())
        })
    }

    /// Captura una petición, la abre para repetirla y completa la credencial que falta. Devuelve su
    /// id y el formulario.
    fn complete(&mut self, origin: &TcpListener, url: &str) -> (u64, Entity<Form>) {
        let mut client = self.send(url, "Authorization: capturado\r\n");
        let (_, stream) = self.receive(origin);
        self.answer(stream, "200 OK");
        self.wait(client.read_to_end(&mut Vec::new())).unwrap();
        let id = self.row(|row| !row.in_progress()).id;
        let form = self.edit(id);
        // El cursor ya está en lo que falta.
        self.cx.simulate_input("completado");
        (id, form)
    }

    /// Cómo están los dos lados del Diff, en cuanto son como dice `ready`, y todo lo que enseña.
    pub fn compared(
        &mut self,
        ready: impl Fn(&[ExchangeState; 2]) -> bool,
    ) -> ([ExchangeState; 2], String) {
        self.until("la comparación", |app| {
            app.studio.read_with(app.cx, |studio, cx| {
                let Some(Tool::Diff(diff)) = &studio.tool else {
                    return None;
                };
                let (sides, sections) = diff.read(cx).compared()?;
                let states = sides.clone().map(|side| side.unwrap().state);
                let mut shown = String::new();
                for section in sections {
                    for (_, line) in section.file.source_lines() {
                        shown.extend([line, "\n"]);
                    }
                    shown.extend(section.notice.clone());
                }
                ready(&states).then_some((states, shown))
            })
        })
    }
}

#[gpui::test]
fn clearing_forgets_what_was_completed_for_a_replay_in_progress(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let (origin, url) = app.origin();
    // Lo paran, o responde con una redirección que alguien tendría que confirmar o que se sigue.
    for redirect in [None, Some("http://localhost:1/"), Some("/otra")] {
        let form = app.complete(&origin, &url).1.downgrade();
        app.click("Send");
        let (request, stream) = app.receive(&origin);
        assert!(request.contains("\r\nauthorization: completado\r\n"));

        app.click("Clear traffic");
        // Lo único que se puede hacer con él es pararlo.
        assert!(app.button("Stop").is_some());
        assert!(form.upgrade().is_none());
        match redirect {
            None => app.click("Stop"),
            Some(location) => {
                let status = format!("307 Temporary Redirect\r\nLocation: {location}");
                app.answer(stream, &status);
            }
        }
        if redirect == Some("/otra") {
            let (request, stream) = app.receive(&origin);
            assert!(request.starts_with("POST /otra HTTP/1.1\r\n"), "{request}");
            assert!(app.button("Stop").is_some());
            app.answer(stream, "200 OK");
        }
        app.until("el final del replay", |app| {
            app.read(|studio| (!studio.replaying()).then_some(()))
        });
        // Tampoco vuelve a la tabla, ni ahora ni con lo que se lea después.
        app.cx.executor().advance_clock(POLL_INTERVAL);
        app.cx.run_until_parked();
        assert_eq!(app.read(|studio| studio.traffic.len()), 0);
        for label in ["Edit again", "Review redirect", "Dismiss"] {
            assert!(app.button(label).is_none(), "{label}");
        }
        app.read(|studio| {
            assert!(studio.replay.is_none() && studio.draft.is_none() && studio.tool.is_none());
        });
    }
    app.close();
}

/// El original puede acabar después que su replay, y entonces ya no hay más tráfico que avise de nada.
#[gpui::test]
fn an_original_that_fails_after_its_replay_is_compared_as_it_ended(cx: &mut TestAppContext) {
    const WAITING: &str = "The response is still in progress.";
    let mut app = App::open(cx);
    let (origin, url) = app.origin();
    // Acaba antes de abrir el Diff o con él a la vista.
    for comparing in [false, true] {
        let mut client = app.send(&url, "");
        let (_, original) = app.receive(&origin);
        let id = app.row(UiExchangeSummary::in_progress).id;
        // El cuerpo se captura cuando acaba de enviarse, y el origen lo puede tener antes.
        app.until("el cuerpo de la petición", |app| {
            let draft = app.read(|studio| studio.replays.as_ref().unwrap().draft(id));
            let body = app.wait(draft)?.body;
            matches!(body, ReplayBody::Text(_)).then_some(())
        });
        app.edit(id);
        app.click("Send");
        let (_, replay) = app.receive(&origin);
        app.answer(replay, "200 OK");
        app.until("el final del replay", |app| {
            app.button("Compare with original")
        });
        if comparing {
            app.click("Compare with original");
            let (states, shown) = app.compared(|_| true);
            assert_eq!(
                states,
                [ExchangeState::InProgress, ExchangeState::Completed]
            );
            assert!(shown.contains(WAITING), "{shown}");
        }

        drop(original);
        app.wait(client.read_to_end(&mut Vec::new())).unwrap();
        let ExchangeState::Failed(reason) = app.row(|row| !row.in_progress()).state else {
            panic!("no falló");
        };
        if !comparing {
            app.click("Compare with original");
        }
        let (states, shown) =
            app.compared(|[original, _]| !comparing || *original != ExchangeState::InProgress);
        assert!(shown.contains(&reason), "{shown}");
        assert!(!shown.contains(WAITING), "{shown}");
        assert_eq!(
            states,
            [ExchangeState::Failed(reason), ExchangeState::Completed]
        );
        app.click("Clear traffic");
    }
    app.close();
}

/// Un cuerpo comprimido se envía como se capturó. El que se escribe en su lugar no lo está.
#[gpui::test]
fn another_body_is_not_sent_as_if_it_were_compressed(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let (origin, url) = app.origin();
    let (id, _) = app.complete(&origin, &url);
    let draft = app.read(|studio| studio.replays.as_ref().unwrap().draft(id));
    let mut request = app.wait(draft).unwrap();
    request.headers = parse_headers("x-id: 1\nContent-Encoding: gzip\nx-other: 2").unwrap();
    request.body = ReplayBody::Binary(vec![0x1f, 0x8b, 0].into());
    let studio = app.studio.clone();
    studio.update_in(app.cx, |studio, window, cx| {
        studio.edit(request, window, cx);
    });
    app.click("Write another body");
    app.cx.simulate_input("hola");
    app.click("Send");
    let (request, stream) = app.receive(&origin);
    assert!(
        request.contains("\r\nx-id: 1\r\nx-other: 2\r\n"),
        "{request}"
    );
    assert!(!request.contains("content-encoding"), "{request}");
    app.answer(stream, "200 OK");
    app.close();
}

#[gpui::test]
fn a_redirect_back_to_the_captured_origin_says_where_it_goes(cx: &mut TestAppContext) {
    let mut app = App::open(cx);
    let ((a, captured), (b, chosen)) = (app.origin(), app.origin());
    let (id, form) = app.complete(&a, &captured);
    form.update_in(app.cx, |form, window, cx| {
        form.url.update(cx, |url, cx| {
            url.focus(window, cx);
            url.select_all(window, cx);
        });
    });
    app.cx.simulate_input(&chosen);
    app.click(format!("Send to {chosen}").leak());
    let (request, stream) = app.receive(&b);
    assert!(request.contains("\r\nauthorization: completado\r\n"));
    app.answer(
        stream,
        &format!("307 Temporary Redirect\r\nLocation: {captured}/otra"),
    );

    app.click("Review redirect");
    app.click(format!("Send to {captured}").leak());
    let (request, stream) = app.receive(&a);
    assert!(request.starts_with("POST /otra HTTP/1.1\r\n"), "{request}");
    assert!(!request.contains("completado"), "{request}");
    app.answer(stream, "200 OK");
    // Sigue siendo una repetición de la que se capturó.
    app.click("View replay");
    app.read(|studio| {
        let row = studio.traffic.selected().unwrap();
        assert_eq!((row.path.as_str(), row.replay_of), ("/otra", Some(id)));
    });
    app.close();
}
