//! Repetir una petición: el formulario en el que se revisa y cómo acabó la última.
use std::{mem, ops::Range};

use gpui::{ClickEvent, WeakEntity};
use gpui_component::{
    input::EditorState,
    resizable::{ResizableState, h_resizable},
};
use proxy_core::{ExchangeId, Header, REDACTED, ReplayBody, ReplayError, ReplayRequest, Replayed};
use tokio::{sync::watch, task::JoinError};

use super::{
    inspector::{caption, writable},
    *,
};
use crate::capture::{header_lines, to_usize};

/// Un valor que la captura no guardó. El usuario tiene que completarlo o quitarlo.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Hidden {
    field: Field,
    /// Dónde está, para el usuario.
    label: String,
    /// Lo que ocupa su marca en el texto del campo.
    range: Range<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Field {
    Url,
    Headers,
    Body,
}

/// Uno por cada cabecera. De la URL y del cuerpo, solo el primero: al completarlo aparece el
/// siguiente.
fn hidden(url: &str, headers: &str, body: &ReplayBody) -> Vec<Hidden> {
    let mut found = Vec::new();
    let mut find = |field, label: &str, text: &str, offset: usize| {
        if let Some(at) = text.find(REDACTED) {
            let start = offset + at;
            found.push(Hidden {
                field,
                label: label.to_owned(),
                range: start..start + REDACTED.len(),
            });
        }
    };
    find(Field::Url, "URL", url, 0);
    let mut offset = 0;
    for line in headers.split_inclusive('\n') {
        let name = line.split_once(':').map_or(line, |(name, _)| name);
        find(Field::Headers, name.trim(), line, offset);
        offset += line.len();
    }
    match body {
        ReplayBody::Text(text) => find(Field::Body, "Body", text, 0),
        ReplayBody::Binary(_) => {}
        // Falta entero.
        ReplayBody::Unavailable { .. } => found.push(Hidden {
            field: Field::Body,
            label: "Body".to_owned(),
            range: 0..0,
        }),
    }
    found
}

/// Lee una cabecera por línea.
fn parse_headers(text: &str) -> Result<Vec<Header>, String> {
    let lines = text.lines().enumerate();
    lines
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(index, line)| match line.split_once(':') {
            Some((name, value)) => Ok(Header {
                name: name.trim().to_owned(),
                value: value.trim().to_owned(),
            }),
            None => Err(format!("line {} of the headers has no colon", index + 1)),
        })
        .collect()
}

/// Por qué no se puede enviar lo que hay escrito.
enum Problem {
    Hidden(Vec<Hidden>),
    Invalid(String),
}

enum Body {
    Text(Entity<EditorState>),
    /// Es binario, y se envía como se capturó, o no está en la captura, y hay que escribir otro.
    Captured {
        body: ReplayBody,
        info: String,
    },
}

/// Lo que se complete solo está aquí, en memoria: no vuelve a la captura ni se escribe en disco.
pub(super) struct Form {
    studio: WeakEntity<Studio>,
    /// La petición de la que se parte. La URL, las cabeceras y el cuerpo son los de los campos.
    request: ReplayRequest,
    url: Entity<InputState>,
    headers: Entity<EditorState>,
    body: Body,
    split: Entity<ResizableState>,
    /// El origen al que irá si no es el de la captura, o por qué no se puede enviar.
    review: Result<Option<String>, Problem>,
}

impl Form {
    fn new(
        studio: WeakEntity<Studio>,
        mut request: ReplayRequest,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let url = cx.new(|cx| InputState::new(window, cx).default_value(request.url.clone()));
        cx.subscribe(&url, Self::edited).detach();
        let headers = Self::field(header_lines(&request.headers), window, cx);
        let body = match mem::replace(&mut request.body, ReplayBody::Text(String::new())) {
            ReplayBody::Text(text) => Body::Text(Self::field(text, window, cx)),
            ReplayBody::Binary(bytes) => Body::Captured {
                info: format!(
                    "This body is not text. Its {} are sent as they were captured.",
                    table::size_label(bytes.len())
                ),
                body: ReplayBody::Binary(bytes),
            },
            ReplayBody::Unavailable { size } => Body::Captured {
                info: match to_usize(size) {
                    0 => "This body has not been captured yet.".to_owned(),
                    size => format!(
                        "The capture does not have this body ({}).",
                        table::size_label(size)
                    ),
                },
                body: ReplayBody::Unavailable { size },
            },
        };
        let mut form = Self {
            studio,
            request,
            url,
            headers,
            body,
            split: cx.new(|_| Default::default()),
            review: Ok(None),
        };
        form.check(cx);
        form
    }

    fn field(text: String, window: &mut Window, cx: &mut Context<Self>) -> Entity<EditorState> {
        let field = cx.new(|cx| {
            EditorState::new(window, cx)
                .line_number(false)
                .folding(false)
                .searchable(false)
                .soft_wrap(true)
                .placeholder("Empty")
                .default_value(text)
        });
        cx.subscribe(&field, Self::edited).detach();
        field
    }

    fn edited<T>(&mut self, _: Entity<T>, event: &InputEvent, cx: &mut Context<Self>) {
        if matches!(event, InputEvent::Change) {
            self.check(cx);
        }
    }

    fn check(&mut self, cx: &mut Context<Self>) {
        self.review = self.request(cx).map(|request| request.other_origin());
        cx.notify();
    }

    /// La petición como está escrita.
    fn request(&self, cx: &App) -> Result<ReplayRequest, Problem> {
        let (url, headers) = (self.url.read(cx).value(), self.headers.read(cx).value());
        let body = match &self.body {
            Body::Text(text) => ReplayBody::Text(text.read(cx).text().to_string()),
            Body::Captured { body, .. } => body.clone(),
        };
        let hidden = hidden(&url, &headers, &body);
        if !hidden.is_empty() {
            return Err(Problem::Hidden(hidden));
        }
        let mut request = self.request.clone();
        request.url = url.trim().to_owned();
        request.headers = parse_headers(&headers).map_err(Problem::Invalid)?;
        request.body = body;
        // Solo cambia de origen si el usuario lo escribe o viene de una redirección, y el botón de
        // enviar dice a cuál va.
        request.any_host = request.other_origin().is_some();
        match request.check() {
            Ok(()) => Ok(request),
            Err(error) => Err(Problem::Invalid(error.to_string())),
        }
    }

    /// Id del intercambio que repite.
    fn original(&self) -> u64 {
        self.request.original().0
    }

    /// Lleva el cursor a lo primero que falta por completar.
    fn focus(&self, window: &mut Window, cx: &mut Context<Self>) {
        if let Err(Problem::Hidden(hidden)) = &self.review
            && let Some(first) = hidden.first()
        {
            self.select(first, window, cx);
        } else {
            self.url.update(cx, |url, cx| url.focus(window, cx));
        }
    }

    fn select(&self, hidden: &Hidden, window: &mut Window, cx: &mut Context<Self>) {
        let range = hidden.range.clone();
        let field = match (hidden.field, &self.body) {
            (Field::Url, _) => {
                self.url.update(cx, |url, cx| {
                    url.set_selected_range(range, cx);
                    url.focus(window, cx);
                });
                return;
            }
            (Field::Headers, _) => &self.headers,
            (Field::Body, Body::Text(text)) => text,
            (Field::Body, Body::Captured { .. }) => return,
        };
        field.update(cx, |field, cx| {
            field.set_selected_range(range, cx);
            field.focus(window, cx);
        });
    }

    fn write_body(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let field = Self::field(String::new(), window, cx);
        field.update(cx, |field, cx| field.focus(window, cx));
        self.body = Body::Text(field);
        self.check(cx);
    }

    fn send(&mut self, _: &ClickEvent, window: &mut Window, cx: &mut Context<Self>) {
        let Ok(request) = self.request(cx) else {
            return;
        };
        let form = cx.entity();
        // Solo falla si la ventana se cerró.
        let _ = self.studio.update(cx, |studio, cx| {
            studio.send_replay(form, request, window, cx);
        });
    }

    /// Qué falta, o a dónde va si ya se puede enviar.
    fn notice(&self, busy: bool, cx: &Context<Self>) -> Div {
        let notice = line()
            .min_h(px(36.))
            .px(px(14.))
            .gap(px(8.))
            .border_b_1()
            .border_color(rgb(BORDER))
            .text_size(px(13.));
        let (color, text) = match &self.review {
            Err(Problem::Hidden(hidden)) => {
                let value = |(index, value): (usize, &Hidden)| {
                    let value = value.clone();
                    line()
                        .id(("hidden", index))
                        .cursor_pointer()
                        .h(px(22.))
                        .px(px(8.))
                        .rounded(px(4.))
                        .border_1()
                        .border_color(rgb(AMBER))
                        .font_family(MONO)
                        .text_size(px(12.))
                        .hover(|s| s.bg(rgb(RAISED)))
                        .child(value.label.clone())
                        .on_click(
                            cx.listener(move |this, _, window, cx| this.select(&value, window, cx)),
                        )
                };
                return notice
                    .flex_wrap()
                    .py(px(5.))
                    .child(
                        div()
                            .text_color(rgb(AMBER))
                            .child("Hidden in the capture. Complete or remove:"),
                    )
                    .children(hidden.iter().enumerate().map(value));
            }
            Err(Problem::Invalid(reason)) => (CORAL, format!("This cannot be sent: {reason}")),
            Ok(_) if busy => (
                AMBER,
                "Another replay is in progress. Wait for it or stop it.".to_owned(),
            ),
            Ok(Some(origin)) => (
                AMBER,
                format!(
                    "This was not captured from {origin}. Check that it should receive these \
                     headers and this body."
                ),
            ),
            Ok(None) => (
                DIM,
                "What you write here is only kept in memory, and the capture hides its secrets \
                 again."
                    .to_owned(),
            ),
        };
        notice.child(div().min_w_0().text_color(rgb(color)).child(text))
    }
}

impl Render for Form {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let studio = self.studio.upgrade();
        let busy = studio.is_some_and(|studio| studio.read(cx).replaying());
        let ready = self.review.is_ok() && !busy;
        let send = match &self.review {
            Ok(Some(origin)) => format!("Send to {origin}"),
            _ => "Send".to_owned(),
        };
        let bar = line()
            .bg(rgb(BASE))
            .h(px(41.))
            .px(px(14.))
            .gap(px(10.))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(format!("Replay of #{}", self.original()))
            .child(
                div()
                    .font_family(MONO)
                    .text_size(px(12.))
                    .text_color(rgb(MUTED))
                    .child(self.request.method().to_owned()),
            )
            .child(
                div()
                    .flex_1()
                    .min_w(px(160.))
                    .rounded(px(6.))
                    .border_1()
                    .border_color(rgb(BORDER))
                    .bg(rgb(PANEL))
                    .px(px(6.))
                    .child(
                        Input::new(&self.url)
                            .appearance(false)
                            .bordered(false)
                            .focus_bordered(false)
                            .h(px(26.))
                            .font_family(MONO)
                            .font_weight(gpui::FontWeight(350.))
                            .text_size(px(13.))
                            .aria_label("URL"),
                    ),
            )
            .child(
                button("close", "Cancel").on_click(cx.listener(|this, _, _, cx| {
                    let _ = this
                        .studio
                        .update(cx, |studio, cx| studio.cancel_replay(cx));
                })),
            )
            .child(
                button("replay", send)
                    // El aviso de debajo lo dice entero.
                    .max_w(px(380.))
                    .border_color(rgb(BLUE))
                    .when(ready, |button| button.on_click(cx.listener(Self::send)))
                    .when(!ready, |button| button.opacity(0.5).cursor_default()),
            );
        let body = match &self.body {
            Body::Text(text) => writable(text, "Body"),
            Body::Captured { info, .. } => column()
                .flex_1()
                .items_center()
                .justify_center()
                .gap(px(12.))
                .text_color(rgb(MUTED))
                .child(info.clone())
                .child(
                    button("edit", "Write another body")
                        .on_click(cx.listener(|this, _, window, cx| this.write_body(window, cx))),
                ),
        };
        let field = |name: &'static str, info: &'static str, field: Div| {
            resizable_panel().size_range(px(252.)..px(10000.)).child(
                column()
                    .size_full()
                    .pt(px(5.))
                    .child(caption(name, info))
                    .child(field),
            )
        };
        let headers = writable(&self.headers, "Headers");
        let fields = h_resizable("replay-fields")
            .with_state(&self.split)
            .child(field("Headers", "one per line", headers).size(px(560.)))
            .child(field("Body", "", body).size(px(620.)));
        column()
            .size_full()
            .text_color(rgb(TEXT))
            .border_t_1()
            .border_color(rgb(BORDER))
            .child(bar)
            .child(self.notice(busy, cx))
            .child(div().flex_1().min_h_0().child(fields))
    }
}

/// El último replay.
pub(super) struct Replay {
    /// Para volver a enviarlo sin tener que completarlo todo otra vez.
    form: Entity<Form>,
    /// Id del intercambio que repite.
    original: u64,
    progress: Progress,
}

enum Progress {
    Running {
        /// Al soltarlo se deja de esperar la respuesta. Falta si ya se ha pedido parar.
        stop: Option<watch::Sender<()>>,
    },
    Done {
        /// El original y el replay. Falta el que ya no esté en la captura.
        rows: Box<[Option<UiExchangeSummary>; 2]>,
        /// Redirección que el usuario tiene que confirmar.
        redirect: Option<ReplayRequest>,
    },
    /// No llegó a enviarse. Contiene el motivo.
    NotSent(String),
}

impl Studio {
    /// Abre el formulario de una petición. Si es la última que se abrió, sigue como se dejó: para
    /// completarla puede hacer falta mirar otra.
    pub(super) fn open_replay(&mut self, id: u64, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(draft) = self.draft.clone()
            && draft.read(cx).original() == id
        {
            return self.show_form(draft, window, cx);
        }
        let Some(replays) = &self.replays else {
            return;
        };
        let request = cx.background_spawn(replays.draft(id));
        let opening = cx.spawn_in(window, async move |view, cx| {
            let request = request.await;
            // Solo falla si la ventana se cerró.
            let _ = view.update_in(cx, |this, window, cx| match request {
                Some(request) => this.draft = Some(this.edit(request, window, cx)),
                None => {
                    this.set_panel(Panel::Gone, cx);
                    this.set_tool(None, cx);
                }
            });
        });
        self.set_tool(Some(Tool::Opening(opening)), cx);
    }

    fn edit(
        &mut self,
        request: ReplayRequest,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Entity<Form> {
        let studio = cx.weak_entity();
        let form = cx.new(|cx| Form::new(studio, request, window, cx));
        self.show_form(form.clone(), window, cx);
        form
    }

    fn show_form(&mut self, form: Entity<Form>, window: &mut Window, cx: &mut Context<Self>) {
        form.update(cx, |form, cx| form.focus(window, cx));
        self.set_tool(Some(Tool::Replay(form)), cx);
    }

    /// Cierra el formulario y olvida lo que se hubiera completado.
    fn cancel_replay(&mut self, cx: &mut Context<Self>) {
        if matches!(&self.tool, Some(Tool::Replay(form)) if self.draft.as_ref() == Some(form)) {
            self.draft = None;
        }
        self.set_tool(None, cx);
    }

    /// Si hay uno en marcha: no se puede enviar otro hasta que acabe.
    pub(super) fn replaying(&self) -> bool {
        let last = self.replay.as_ref().map(|replay| &replay.progress);
        matches!(last, Some(Progress::Running { .. }))
    }

    fn send_replay(
        &mut self,
        form: Entity<Form>,
        request: ReplayRequest,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(replays) = self.replays.as_ref().filter(|_| !self.replaying()) else {
            return;
        };
        let original = request.original().0;
        let sending = replays.send(request);
        self.replay = Some(Replay {
            form,
            original,
            progress: Progress::Running {
                stop: Some(sending.stop),
            },
        });
        self.set_tool(None, cx);
        window.focus(&self.focus, cx);
        cx.spawn(async move |view, cx| {
            let result = sending.result.await;
            // Solo falla si la ventana se cerró.
            let _ = view.update(cx, |this, cx| this.replayed(result, cx));
        })
        .detach();
    }

    fn replayed(
        &mut self,
        result: Result<Result<Replayed, ReplayError>, JoinError>,
        cx: &mut Context<Self>,
    ) {
        let (Some(replay), Some(replays)) = (&mut self.replay, &self.replays) else {
            return;
        };
        replay.progress = match result {
            Ok(Ok(Replayed { exchange, redirect })) => Progress::Done {
                rows: Box::new([ExchangeId(replay.original), exchange].map(|id| replays.row(id))),
                redirect,
            },
            Ok(Err(error)) => Progress::NotSent(error.to_string()),
            Err(_) => Progress::NotSent("the proxy stopped".to_owned()),
        };
        cx.notify();
    }

    /// Cómo va el último replay y qué se puede hacer con él.
    pub(super) fn replay_band(&self, cx: &Context<Self>) -> Option<Div> {
        let replay = self.replay.as_ref()?;
        let original = replay.original;
        let (color, text) = match &replay.progress {
            Progress::Running { stop: Some(_) } => (TEXT, format!("Replaying #{original}…")),
            Progress::Running { stop: None } => {
                (MUTED, format!("Stopping the replay of #{original}…"))
            }
            Progress::NotSent(reason) => (CORAL, format!("Could not replay #{original}: {reason}")),
            Progress::Done { rows, redirect } => {
                let (color, outcome) = outcome(rows[1].as_ref(), redirect.as_ref());
                (color, format!("Replay of #{original}: {outcome}"))
            }
        };
        let text = div().truncate().child(text);
        let band = line()
            .h(px(41.))
            .px(px(15.))
            .gap(px(10.))
            .bg(rgb(BASE))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(glyph("replay"))
            .child(div().flex_1().min_w_0().text_color(rgb(color)).child(text));
        let band = match &replay.progress {
            Progress::Running { stop } => {
                return Some(band.when(stop.is_some(), |band| {
                    band.child(
                        button("stop", "Stop").on_click(cx.listener(|this, _, _, cx| {
                            if let Some(replay) = &mut this.replay {
                                replay.progress = Progress::Running { stop: None };
                                cx.notify();
                            }
                        })),
                    )
                }));
            }
            Progress::NotSent(_) => band,
            Progress::Done { rows, redirect } => band
                .when(redirect.is_some(), |band| {
                    let review = cx.listener(|this, _, window, cx| {
                        let last = this.replay.as_ref().map(|replay| &replay.progress);
                        if let Some(Progress::Done { redirect, .. }) = last
                            && let Some(redirect) = redirect.clone()
                        {
                            this.edit(redirect, window, cx);
                        }
                    });
                    band.child(button("replay", "Review redirect").on_click(review))
                })
                .when_some(rows[1].as_ref().map(|row| row.id), |band, id| {
                    // Puede no estar en la tabla: en pausa no llega, y un filtro la puede ocultar.
                    let listed = self.traffic.visible.binary_search(&id).is_ok();
                    let open = cx.listener(move |this, _, window, cx| this.inspect(id, window, cx));
                    band.when(listed, |band| {
                        band.child(button("search", "View replay").on_click(open))
                    })
                })
                .when(rows.iter().all(Option::is_some), |band| {
                    let rows = rows.clone();
                    let open =
                        cx.listener(move |this, _, _, cx| this.compare(*rows.clone(), 1, cx));
                    band.child(button("compare", "Compare with original").on_click(open))
                }),
        };
        let form = replay.form.clone();
        let edit = cx.listener(move |this, _, window, cx| {
            this.show_form(form.clone(), window, cx);
        });
        let dismiss = cx.listener(|this, _, _, cx| {
            this.replay = None;
            cx.notify();
        });
        Some(
            band.child(button("edit", "Edit again").on_click(edit))
                .child(tool("dismiss-replay", "close", "Dismiss").on_click(dismiss)),
        )
    }
}

/// Cómo acabó un replay, y el color con el que se dice.
fn outcome(row: Option<&UiExchangeSummary>, redirect: Option<&ReplayRequest>) -> (u32, String) {
    let Some(row) = row else {
        return (MUTED, "it is no longer in the capture".to_owned());
    };
    let mut text = match &row.state {
        ExchangeState::Failed(reason) => format!("failed, {reason}"),
        _ => format!("{} in {}", row.status_label(), row.time_label()),
    };
    if let Some(redirect) = redirect {
        text.push_str(&match redirect.other_origin() {
            Some(origin) => format!(" · It redirects to {origin}"),
            None => " · It keeps redirecting".to_owned(),
        });
    }
    (status_color(row), text)
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
