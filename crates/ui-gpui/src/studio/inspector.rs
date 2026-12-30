use super::*;
use crate::traffic::{Extent, StreamKind, UiBody, UiExchangeDetail, UiExchangeSummary, UiMessage};
use gpui::{ClipboardItem, SharedString, relative};
use gpui_component::{
    input::{Editor, EditorState, GutterStyle, TextDecoration},
    resizable::{ResizableState, h_resizable},
};
#[path = "diff.rs"]
mod diff;
#[path = "messages.rs"]
mod messages;
use diff::Comparison;
pub(super) use messages::Messages;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Tab {
    Overview,
    Headers,
    Body,
    Diff,
    Messages,
}

/// Pestañas abiertas en la petición, en la respuesta y en la respuesta de un stream. Este tiene la
/// suya porque lo que interesa de él son los mensajes.
pub(super) type Tabs = [Tab; 3];

pub(super) struct Inspector {
    row: UiExchangeSummary,
    url: Entity<InputState>,
    panes: [Pane; 2],
    pub tabs: Tabs,
    compare: Option<Comparison>,
    unified: bool,
    split: Entity<ResizableState>,
    /// Falta si no es un stream.
    messages: Option<Entity<Messages>>,
    /// Lo que se dice cuando no hay mensajes que mostrar.
    no_messages: &'static str,
}

struct Pane {
    headers: Entity<EditorState>,
    body: Entity<EditorState>,
    count: usize,
    /// Tamaño y tipo del cuerpo.
    info: String,
}

fn body_info(body: &UiBody, in_progress: bool) -> String {
    let size = body.size;
    match body.extent {
        // El cuerpo solo se captura al terminar de pasar.
        Extent::Full if in_progress && size == 0 => "In progress".to_owned(),
        Extent::Full if size == 0 => "Empty".to_owned(),
        Extent::Full if body.text.trim_start().starts_with(['{', '[']) => {
            format!("JSON · {size} B")
        }
        Extent::Full => format!("{size} B"),
        Extent::Preview => format!("Truncated · {size} B"),
        Extent::Incomplete => format!("Incomplete capture · {size} B"),
    }
}

// Colorea los pares clave/valor de la vista previa, sin modificar el texto copiable.
fn decorations(text: &str, body: bool) -> Vec<TextDecoration> {
    let mut spans = Vec::new();
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let start = offset;
        offset += line.len();
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        if body && !key.trim().starts_with('"') {
            continue;
        }
        let end = start + key.len();
        let paint = |range, color| {
            TextDecoration::new(
                range,
                gpui::HighlightStyle {
                    color: Some(rgb(color).into()),
                    ..Default::default()
                },
            )
        };
        spans.push(paint(start..end, if body { 0xa7c8f5 } else { MUTED }));
        if body {
            let value = value.trim_end().trim_end_matches(',');
            let color = match value.trim_start().as_bytes().first() {
                Some(b'"') => 0xa8d69b,
                Some(b'0'..=b'9' | b'-') => 0xffba86,
                Some(b't' | b'f' | b'n') => 0xd8acec,
                _ => continue,
            };
            spans.push(paint(end + 1..end + 1 + value.len(), color));
        }
    }
    spans
}

fn editor(text: String, body: bool, window: &mut Window, cx: &mut App) -> Entity<EditorState> {
    cx.new(|cx| {
        let spans = decorations(&text, body);
        let mut state = EditorState::new(window, cx)
            .line_number(body)
            .folding(false)
            .soft_wrap(false)
            .searchable(false)
            .scroll_beyond_last_line(Some(0))
            .placeholder("No content")
            .default_value(text);
        state.create_decorations_collection(spans, cx);
        state
    })
}

fn code(state: &Entity<EditorState>, name: &'static str) -> Div {
    div()
        .flex_1()
        .min_h_0()
        .overflow_hidden()
        .pt(px(5.))
        .px(px(6.))
        .child(
            Editor::new(state)
                .readonly(true)
                .appearance(false)
                .bordered(false)
                .font_family(MONO)
                .font_weight(gpui::FontWeight(350.))
                .text_color(rgb(TEXT))
                .text_size(px(13.))
                .h(relative(1.))
                .gutter_style(
                    GutterStyle::default()
                        .with_line_number_color(rgb(0x747985).into())
                        .with_active_line_number_color(rgb(DIM).into())
                        .with_gap(px(11.))
                        .with_line_number_font_size(px(12.)),
                )
                .aria_label(name),
        )
}

/// Título de una sección, con un dato sobre ella.
fn caption(name: impl Into<SharedString>, info: impl Into<SharedString>) -> Div {
    line()
        .h(px(25.))
        .px(px(14.))
        .gap(px(9.))
        .text_size(px(13.))
        .text_color(rgb(MUTED))
        .child(div().truncate().child(name.into()))
        .child(
            div()
                .flex_shrink_0()
                .text_color(rgb(DIM))
                .child(info.into()),
        )
}

impl Inspector {
    /// Hereda de `studio` las pestañas abiertas, el ancho de los paneles y los mensajes.
    pub fn new(
        studio: &Studio,
        row: UiExchangeSummary,
        detail: UiExchangeDetail,
        pair: Option<(UiExchangeSummary, UiBody)>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let url = cx.new(|cx| InputState::new(window, cx).default_value(row.url()));
        let messages = studio.messages.clone();
        if let Some(messages) = &messages {
            // El recuento de la pestaña cambia aunque los mensajes no estén a la vista.
            cx.observe(messages, |_, _, cx| cx.notify()).detach();
        }
        let socket = row.stream == Some(StreamKind::WebSocket);
        let mut headers = detail.response.headers.lines();
        let compressed = headers.any(|line| line.starts_with("content-encoding:"));
        let no_messages = match (socket, row.in_progress()) {
            (true, true) => "No messages yet",
            (true, false) => "No messages",
            (false, _) if compressed => "The events of a compressed response cannot be shown",
            (false, true) => "No events yet",
            (false, false) => "No events",
        };
        // Un WebSocket no tiene cuerpos a los que esperar.
        let waiting = row.in_progress() && !socket;
        let response = &detail.response.body;
        let compare = pair
            .filter(|(_, body)| response.is_whole_text() && body.is_whole_text())
            .and_then(|(other, body)| {
                Comparison::new(&response.text, other, body.text, window, cx)
            });
        let panes = [detail.request, detail.response].map(|message: UiMessage| Pane {
            count: message.headers.lines().count(),
            info: body_info(&message.body, waiting),
            headers: editor(message.headers, false, window, cx),
            body: editor(message.body.text, true, window, cx),
        });
        Self {
            row,
            url,
            panes,
            compare,
            tabs: studio.tabs,
            split: studio.split.clone(),
            unified: false,
            messages,
            no_messages,
        }
    }

    fn pane(&self, side: usize, cx: &Context<Self>) -> Div {
        let pane = &self.panes[side];
        let messages = self.messages.as_ref().filter(|_| side == 1);
        let slot = if messages.is_some() { 2 } else { side };
        let socket = self.row.stream == Some(StreamKind::WebSocket);
        // La respuesta de un WebSocket no tiene cuerpo.
        let has_body = messages.is_none() || !socket;
        let active = match self.tabs[slot] {
            Tab::Diff if self.compare.is_none() => Tab::Body,
            Tab::Body if !has_body => Tab::Messages,
            other => other,
        };
        let compact = self
            .split
            .read(cx)
            .sizes()
            .get(side)
            .is_some_and(|w| *w < px(465.));
        let title = if side == 0 { "Request" } else { "Response" };
        let tab = |label: &'static str, value: Tab| {
            let on = active == value;
            line()
                .id((label, side))
                .cursor_pointer()
                .h_full()
                .relative()
                .text_color(rgb(if on { TEXT } else { MUTED }))
                .when(on, |s| s.font_weight(gpui::FontWeight::MEDIUM))
                .hover(|s| s.text_color(rgb(TEXT)))
                .child(label)
                .when(value == Tab::Diff && !compact, |s| {
                    s.when_some(self.compare.as_ref(), |s, d| {
                        s.child(
                            div()
                                .ml(px(6.))
                                .font_family(MONO)
                                .text_size(px(12.))
                                .text_color(rgb(GREEN))
                                .child(format!("+{}", d.added)),
                        )
                        .child(
                            div()
                                .ml(px(6.))
                                .font_family(MONO)
                                .text_size(px(12.))
                                .text_color(rgb(CORAL))
                                .child(format!("-{}", d.removed)),
                        )
                    })
                })
                .when(value == Tab::Messages, |s| {
                    s.when_some(messages, |s, messages| {
                        s.child(
                            div()
                                .ml(px(6.))
                                .font_family(MONO)
                                .text_size(px(12.))
                                .text_color(rgb(DIM))
                                .child(messages.read(cx).total().to_string()),
                        )
                    })
                })
                .when(on, |s| {
                    s.child(
                        div()
                            .absolute()
                            .bottom_0()
                            .left_0()
                            .h(px(2.))
                            .bg(rgb(BLUE))
                            .with_animation("underline", fade(150), |s, t| s.w(relative(t))),
                    )
                })
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.tabs[slot] = value;
                    cx.notify();
                }))
        };
        let toggle = |name: &'static str, mode: bool| {
            line()
                .id(name)
                .cursor_pointer()
                .rounded(px(4.))
                .h(px(21.))
                .px(px(8.))
                .text_size(px(12.5))
                .text_color(rgb(MUTED))
                .when(self.unified == mode, |s| {
                    s.bg(rgb(0x292c31)).text_color(rgb(TEXT))
                })
                .child(name)
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.unified = mode;
                    cx.notify();
                }))
        };
        let toolbar =
            line()
                .h(px(36.))
                .gap(px(if compact { 10. } else { 15. }))
                .px(px(if compact { 10. } else { 14. }))
                .border_b_1()
                .border_color(rgb(BORDER))
                .overflow_hidden()
                .child(tab(title, Tab::Overview))
                .child(div().h(px(14.)).w(px(1.)).bg(rgb(BORDER)))
                .child(tab("Headers", Tab::Headers))
                .when(has_body, |s| s.child(tab("Body", Tab::Body)))
                .when(side == 1 && self.compare.is_some(), |s| {
                    s.child(tab("Diff", Tab::Diff))
                })
                .when(messages.is_some(), |s| {
                    let name = if socket { "Messages" } else { "Events" };
                    s.child(tab(name, Tab::Messages))
                })
                .child(div().flex_1())
                .when(active == Tab::Diff && compact, |s| {
                    s.child(tool("layout", "panel", "Switch split / unified").on_click(
                        cx.listener(|this, _, _, cx| {
                            this.unified = !this.unified;
                            cx.notify();
                        }),
                    ))
                })
                .when(active == Tab::Diff && !compact, |s| {
                    s.child(
                        line()
                            .bg(rgb(0x202125))
                            .rounded(px(6.))
                            .p(px(2.))
                            .child(toggle("Split", false))
                            .child(toggle("Unified", true)),
                    )
                });
        let info = pane.info.clone();
        let content = match active {
            Tab::Diff => self
                .compare
                .as_ref()
                .map_or_else(div, |d| d.view(&self.row, self.unified)),
            Tab::Messages => match messages {
                Some(messages) if messages.read(cx).total() > 0 => {
                    div().size_full().child(messages.clone())
                }
                _ => column()
                    .size_full()
                    .items_center()
                    .justify_center()
                    .text_color(rgb(MUTED))
                    .child(self.no_messages),
            },
            Tab::Overview => column()
                .size_full()
                .child(
                    column()
                        .h(px(105.))
                        .max_h(relative(0.47))
                        .flex_shrink_0()
                        .pt(px(4.))
                        .border_b_1()
                        .border_color(rgb(BORDER))
                        .child(caption("Headers", pane.count.to_string()))
                        .child(code(&pane.headers, "Headers")),
                )
                .child(caption("Body", info).mt(px(5.)))
                .child(code(&pane.body, "Body")),
            Tab::Headers => column().size_full().child(code(&pane.headers, "Headers")),
            Tab::Body => column()
                .size_full()
                .child(caption("Body", info))
                .child(code(&pane.body, "Body")),
        };
        column().size_full().child(toolbar).child(
            div()
                .flex_1()
                .min_h_0()
                .overflow_hidden()
                .child(content)
                .with_animation(("pane", side * 5 + active as usize), fade(140), |s, t| {
                    s.opacity(0.55 + 0.45 * t)
                }),
        )
    }
}

impl Render for Inspector {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let row = &self.row;
        let wide = window.viewport_size().width > px(1140.);
        let action = |id: &'static str, icon: &'static str| {
            line()
                .id(id)
                .cursor_pointer()
                .gap(px(7.))
                .rounded(px(6.))
                .border_1()
                .border_color(rgb(0x393b42))
                .px(px(11.))
                .h(px(26.))
                .font_family(SANS)
                .text_size(px(13.5))
                .hover(|s| s.bg(rgb(RAISED)))
                .child(glyph(icon))
                .child(id)
        };
        let summary = line()
            .bg(rgb(BASE))
            .h(px(41.))
            .px(px(14.))
            .gap(px(10.))
            .border_b_1()
            .border_color(rgb(BORDER))
            .font_family(MONO)
            .text_size(px(12.))
            .child(row.method.clone())
            .child(
                div()
                    .w(px((self.url.read(cx).value().chars().count() as f32 * 8.2
                        + 18.)
                        .min(650.)))
                    .min_w_0()
                    .child(
                        Input::new(&self.url)
                            .readonly(true)
                            .appearance(false)
                            .bordered(false)
                            .focus_bordered(false)
                            .font_family(MONO)
                            .font_weight(gpui::FontWeight(350.))
                            .text_size(px(13.))
                            .aria_label("URL"),
                    ),
            )
            .child(div().text_color(rgb(DIM)).child("·"))
            .child(
                div()
                    .text_color(rgb(MUTED))
                    .font_family(SANS)
                    .text_size(px(13.))
                    .child(row.time_label()),
            )
            .child(div().flex_1())
            .when(self.compare.is_some(), |s| {
                s.child(
                    action("Compare", "compare").on_click(cx.listener(|this, _, _, cx| {
                        this.tabs[1] = if this.tabs[1] == Tab::Diff {
                            Tab::Body
                        } else {
                            Tab::Diff
                        };
                        cx.notify();
                    })),
                )
            })
            .child(
                action("Copy URL", "copy").on_click(cx.listener(|this, _, _, cx| {
                    cx.write_to_clipboard(ClipboardItem::new_string(this.row.url()))
                })),
            );
        let panels = h_resizable("request-response")
            .with_state(&self.split)
            .child(
                resizable_panel()
                    .size(px(if wide { 380. } else { 300. }))
                    .size_range(px(252.)..px(10000.))
                    .child(self.pane(0, cx)),
            )
            .child(
                resizable_panel()
                    .size(px(if wide { 800. } else { 425. }))
                    .size_range(px(320.)..px(10000.))
                    .child(self.pane(1, cx)),
            );
        let failure = match &row.state {
            ExchangeState::Failed(reason) => Some(reason.clone()),
            _ => None,
        };
        column()
            .size_full()
            .text_color(rgb(TEXT))
            .border_t_1()
            .border_color(rgb(BORDER))
            .child(summary)
            .children(failure.map(|reason| {
                div()
                    .flex_shrink_0()
                    .px(px(15.))
                    .py(px(6.))
                    .border_b_1()
                    .border_color(rgb(BORDER))
                    .text_color(rgb(CORAL))
                    .child(reason)
            }))
            .child(div().flex_1().min_h_0().child(panels))
    }
}
