use super::*;
use crate::traffic::UiExchangeSummary;
use gpui::uniform_list;
use gpui_component::scroll::Scrollbar;

pub(super) const ROW_HEIGHT: gpui::Pixels = px(28.);

fn size_label(bytes: usize) -> String {
    match bytes {
        0..1024 => format!("{bytes} B"),
        1024..1048576 => format!("{:.1} KiB", bytes as f64 / 1024.),
        _ => format!("{:.1} MiB", bytes as f64 / 1048576.),
    }
}

fn columns() -> Div {
    line()
        .w_full()
        .h(ROW_HEIGHT)
        .pl(px(15.))
        .pr(px(18.))
        .relative()
        .border_color(rgb(PANEL))
        .whitespace_nowrap()
        .overflow_hidden()
}

fn cell(width: f32) -> Div {
    div().w(px(width)).flex_shrink_0().truncate()
}

fn header() -> Div {
    columns()
        .bg(rgb(BASE))
        .border_color(rgb(BASE))
        .text_color(rgb(MUTED))
        .text_size(px(12.))
        .child(cell(56.).child("#"))
        .child(cell(74.).child("Protocol"))
        .child(cell(72.).child("Method"))
        .child(cell(62.).child("Status"))
        .child(cell(172.).child("Host"))
        .child(div().flex_1().child("Path"))
        .child(cell(80.).text_right().child("Time"))
        .child(cell(85.).text_right().child("Size"))
}

impl Studio {
    fn table_row(
        &self,
        index: usize,
        row: &UiExchangeSummary,
        cx: &Context<Self>,
    ) -> impl IntoElement {
        let id = row.id;
        let selected = self.traffic.selected().is_some_and(|s| s.id == row.id);
        let tls = row.scheme == "https";
        let badge = div()
            .w(px(46.))
            .rounded(px(4.))
            .text_center()
            .text_size(px(11.))
            .line_height(px(18.))
            .bg(rgb(if tls { 0x273342 } else { 0x303238 }))
            .text_color(rgb(if tls { 0x91caff } else { 0xc1c6cf }))
            .child(row.scheme.to_ascii_uppercase());
        columns()
            .id(("row", index))
            .cursor_pointer()
            .font_family(MONO)
            .text_color(rgb(MUTED))
            .border_b_1()
            .border_color(rgb(0x24262b))
            .when(selected, |s| {
                s.bg(rgb(0x23314b)).text_color(rgb(TEXT)).child(
                    div()
                        .absolute()
                        .left_0()
                        .top_0()
                        .bottom_0()
                        .w(px(2.))
                        .bg(rgb(BLUE)),
                )
            })
            .when(!selected, |s| s.hover(|s| s.bg(rgb(RAISED))))
            .child(cell(56.).child(row.id.to_string()))
            .child(line().w(px(74.)).child(badge))
            .child(cell(72.).child(row.method.clone()))
            .child(
                cell(62.)
                    .text_color(rgb(status_color(row)))
                    .child(row.status_label()),
            )
            .child(
                cell(172.)
                    .pr(px(10.))
                    .font_family("Segoe UI")
                    .child(row.host.clone()),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .text_color(rgb(TEXT))
                    .child(row.path.clone()),
            )
            .child(cell(80.).text_right().child(row.time_label()))
            .child(cell(85.).text_right().child(if row.in_progress() {
                "—".to_owned()
            } else {
                size_label(row.bytes)
            }))
            .on_click(cx.listener(move |this, _, window, cx| this.inspect(id, window, cx)))
    }

    fn filters(&self, cx: &Context<Self>) -> Div {
        let toggle = |label: &'static str, errors| {
            line()
                .id(label)
                .rounded(px(4.))
                .h(px(23.))
                .px(px(11.))
                .cursor_pointer()
                .text_color(rgb(MUTED))
                .hover(|s| s.text_color(rgb(TEXT)))
                .when(self.traffic.errors == errors, |s| {
                    s.bg(rgb(0x303238)).text_color(rgb(TEXT))
                })
                .child(label)
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.traffic.set_errors(errors);
                    this.filtered(cx);
                }))
        };
        line()
            .h(px(44.))
            .px(px(14.))
            .gap(px(12.))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(
                line()
                    .bg(rgb(RAISED))
                    .rounded(px(6.))
                    .p(px(2.))
                    .child(toggle("All", false))
                    .child(toggle("4xx–5xx", true)),
            )
            .child(
                div()
                    .flex_1()
                    .truncate()
                    .font_family(MONO)
                    .text_color(rgb(MUTED))
                    .text_size(px(12.))
                    .child(
                        self.traffic
                            .host
                            .clone()
                            .unwrap_or_else(|| "Try   method:POST   status:4xx".into()),
                    ),
            )
            .when(matches!(self.feed, Feed::Live { address: None, .. }), |s| {
                s.child(
                    div()
                        .text_size(px(11.))
                        .rounded(px(4.))
                        .bg(rgb(0x273342))
                        .px(px(7.))
                        .py(px(2.))
                        .text_color(rgb(BLUE))
                        .child("Fixture"),
                )
            })
            .child(
                div()
                    .text_color(rgb(MUTED))
                    .child(format!("{} requests", self.traffic.visible.len())),
            )
            .child(
                tool("latest", "\u{e74b}", "Jump to latest").on_click(cx.listener(
                    |this, _, _, cx| {
                        this.scroll.scroll_to_bottom();
                        cx.notify();
                    },
                )),
            )
    }

    pub(super) fn table(&self, cx: &Context<Self>) -> Div {
        let count = self.traffic.visible.len();
        let list = uniform_list(
            "traffic",
            count,
            cx.processor(|this, range: std::ops::Range<usize>, _, cx| {
                range
                    .filter_map(|i| {
                        this.traffic
                            .row(i)
                            .map(|row| this.table_row(i, row, cx).into_any_element())
                    })
                    .collect()
            }),
        )
        .size_full()
        .track_scroll(&self.scroll);
        column()
            .size_full()
            .child(self.filters(cx))
            .child(header())
            .child(
                div()
                    .relative()
                    .flex_1()
                    .min_h_0()
                    .overflow_hidden()
                    .when(count > 0, |s| {
                        s.child(list).child(Scrollbar::vertical(&self.scroll))
                    })
                    .when(count == 0, |s| {
                        s.flex()
                            .items_center()
                            .justify_center()
                            .text_color(rgb(MUTED))
                            .child(if self.traffic.len() == 0 {
                                "No requests"
                            } else {
                                "No matching requests"
                            })
                    }),
            )
    }
}
