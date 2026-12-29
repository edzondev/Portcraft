use super::*;
use crate::traffic::{Extent, UiExchangeDetail, UiMessage};
use gpui::{ClipboardItem, relative};
use gpui_component::{
    input::{Editor, EditorState, TextDecoration},
    resizable::h_resizable,
};

pub(super) struct Inspector {
    url: Entity<InputState>,
    panes: [Pane; 2],
}

struct Pane {
    headers: Entity<EditorState>,
    body: Entity<EditorState>,
    bytes: usize,
    extent: Extent,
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

impl Inspector {
    pub(super) fn new(
        url: String,
        detail: UiExchangeDetail,
        window: &mut Window,
        cx: &mut Context<Studio>,
    ) -> Self {
        let url = cx.new(|cx| InputState::new(window, cx).default_value(url));
        let panes = [detail.request, detail.response].map(|message: UiMessage| {
            let mut editor = |text: String, body: bool| {
                cx.new(|cx| {
                    let spans = decorations(&text, body);
                    let mut state = EditorState::new(window, cx)
                        .line_number(body)
                        .folding(false)
                        .soft_wrap(false)
                        .searchable(false)
                        .placeholder("No content")
                        .default_value(text);
                    state.create_decorations_collection(spans, cx);
                    state
                })
            };
            Pane {
                headers: editor(message.headers, false),
                body: editor(message.body.text, true),
                bytes: message.body.size,
                extent: message.body.extent,
            }
        });
        Self { url, panes }
    }
}

impl Studio {
    fn pane(&self, pane: &Pane, side: usize, in_progress: bool, cx: &Context<Self>) -> Div {
        let body = self.show_body[side];
        let title = if side == 0 { "Request" } else { "Response" };
        let tab = |label: &'static str, value: bool| {
            line()
                .id((label, side))
                .cursor_pointer()
                .h_full()
                .border_b_2()
                .border_color(rgb(if body == value { BLUE } else { PANEL }))
                .text_color(rgb(if body == value { TEXT } else { MUTED }))
                .hover(|s| s.text_color(rgb(TEXT)))
                .child(label)
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.show_body[side] = value;
                    cx.notify();
                }))
        };
        let state = if body { &pane.body } else { &pane.headers };
        column()
            .size_full()
            .child(
                line()
                    .h(px(37.))
                    .gap(px(17.))
                    .px(px(15.))
                    .border_b_1()
                    .border_color(rgb(BORDER))
                    .child(div().font_weight(gpui::FontWeight::SEMIBOLD).child(title))
                    .child(div().h(px(14.)).w(px(1.)).bg(rgb(BORDER)))
                    .child(tab("Headers", false))
                    .child(tab("Body", true))
                    .when(body, |s| {
                        s.child(
                            div()
                                .flex_1()
                                .truncate()
                                .text_right()
                                .font_family(MONO)
                                .text_size(px(11.))
                                .text_color(rgb(MUTED))
                                .child(match pane.extent {
                                    // El cuerpo solo se captura al terminar de pasar.
                                    Extent::Full if in_progress && pane.bytes == 0 => {
                                        "In progress".to_owned()
                                    }
                                    Extent::Full => format!("{} B", pane.bytes),
                                    Extent::Preview => format!("Truncated · {} B", pane.bytes),
                                    Extent::Incomplete => {
                                        format!("Incomplete capture · {} B", pane.bytes)
                                    }
                                }),
                        )
                    }),
            )
            .child(
                div().flex_1().min_h_0().overflow_hidden().p(px(8.)).child(
                    Editor::new(state)
                        .readonly(true)
                        .appearance(false)
                        .bordered(false)
                        .font_family(MONO)
                        .text_size(px(13.))
                        .h(relative(1.))
                        .aria_label(title),
                ),
            )
    }

    pub(super) fn inspector(&self, cx: &Context<Self>) -> Div {
        let base = column().size_full().border_t_1().border_color(rgb(BORDER));
        let notice = |text: &'static str| {
            column()
                .size_full()
                .border_t_1()
                .border_color(rgb(BORDER))
                .justify_center()
                .items_center()
                .text_color(rgb(MUTED))
                .child(text)
        };
        let (row, detail) = match (self.traffic.selected(), &self.panel) {
            (None, _) => return notice("Select a request to inspect"),
            (_, Panel::Loading) => return notice("Loading…"),
            (_, Panel::Gone) => return notice("This request is no longer in the capture"),
            (Some(row), Panel::Ready(detail)) => (row, detail),
        };
        let summary = line()
            .bg(rgb(BASE))
            .h(px(41.))
            .px(px(15.))
            .gap(px(12.))
            .border_b_1()
            .border_color(rgb(BORDER))
            .font_family(MONO)
            .child(row.method.clone())
            .child(
                div().flex_1().min_w_0().child(
                    Input::new(&detail.url)
                        .readonly(true)
                        .appearance(false)
                        .bordered(false)
                        .focus_bordered(false)
                        .font_family(MONO)
                        .text_size(px(13.))
                        .aria_label("URL"),
                ),
            )
            .child(
                div()
                    .text_color(rgb(status_color(row)))
                    .child(row.status_label()),
            )
            .child(div().text_color(rgb(MUTED)).child(row.time_label()))
            .child(
                line()
                    .id("copy-url")
                    .cursor_pointer()
                    .gap(px(7.))
                    .rounded(px(5.))
                    .border_1()
                    .border_color(rgb(BORDER))
                    .px(px(10.))
                    .h(px(26.))
                    .font_family("Segoe UI")
                    .hover(|s| s.bg(rgb(RAISED)))
                    .child(glyph("\u{e8c8}"))
                    .child("Copy URL")
                    .on_click(cx.listener(|this, _, _, cx| {
                        if let Some(row) = this.traffic.selected() {
                            cx.write_to_clipboard(ClipboardItem::new_string(row.url()));
                        }
                    })),
            );
        let failure = match &row.state {
            ExchangeState::Failed(reason) => Some(reason.clone()),
            _ => None,
        };
        base.child(summary)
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
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .child(h_resizable("request-response").children(
                        detail.panes.iter().enumerate().map(|(i, pane)| {
                            resizable_panel()
                                .size_range(px(245.)..px(10000.))
                                .child(self.pane(pane, i, row.in_progress(), cx))
                        }),
                    )),
            )
    }
}
