use super::*;
use crate::traffic::UiExchangeSummary;
use gpui::uniform_list;
use gpui_component::scroll::Scrollbar;

/// Múltiplo de 4 para que sean píxeles enteros con las escalas de Windows, que van de 25 en 25 %.
/// GPUI redondea cada fila, y al compensar miles de filas descartadas la diferencia movería la lista.
pub(super) const ROW_HEIGHT: Pixels = px(28.);

/// Posición de la primera fila que se ve, aunque sea en parte.
pub(super) fn first_shown(scroll: &UniformListScrollHandle) -> usize {
    let offset = scroll.0.borrow().base_handle.offset().y;
    (-offset / ROW_HEIGHT) as usize
}

pub(super) fn size_label(bytes: usize) -> String {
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

pub(super) fn cell(width: f32) -> Div {
    div().w(px(width)).flex_shrink_0().truncate()
}

fn header() -> Div {
    columns()
        .bg(rgb(BASE))
        .border_color(rgb(BASE))
        .text_color(rgb(DIM))
        .text_size(px(13.))
        .child(cell(53.).child("#"))
        .child(cell(74.).child("Protocol"))
        .child(cell(72.).child("Method"))
        .child(cell(62.).child("Status"))
        .child(cell(180.).child("Host"))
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
        let selected = self.highlighted(id, cx);
        let (bg, fg) = match row.protocol() {
            "WS" => (0x203136, 0x62d6da),
            "SSE" => (0x302936, 0xd1a8e9),
            "HTTPS" => (0x252e39, 0x8ac5ff),
            _ => (if selected { 0x3b4961 } else { 0x2b2d31 }, 0xc1c6cf),
        };
        let badge = div()
            .w(px(44.))
            .rounded(px(4.))
            .text_center()
            .text_size(px(11.))
            .line_height(px(18.))
            .bg(rgb(bg))
            .text_color(rgb(fg))
            .child(row.protocol());
        columns()
            .id(("row", index))
            .cursor_pointer()
            .font_family(MONO)
            .font_weight(gpui::FontWeight(350.))
            .text_size(px(13.))
            .text_color(rgb(MUTED))
            .border_b_1()
            .border_color(rgb(0x202125))
            .when(selected, |s| {
                s.bg(rgb(SELECTED)).text_color(rgb(TEXT)).child(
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
            .child(cell(53.).text_color(rgb(DIM)).child(row.id.to_string()))
            .child(line().w(px(74.)).child(badge))
            .child(
                cell(72.)
                    .font_weight(gpui::FontWeight::NORMAL)
                    .child(row.method.clone()),
            )
            .child(
                cell(62.)
                    .text_color(rgb(status_color(row)))
                    .child(row.status_label()),
            )
            .child(
                cell(180.)
                    .pr(px(10.))
                    .font_family(SANS)
                    .font_weight(gpui::FontWeight::NORMAL)
                    .text_size(px(14.))
                    .child(row.host.clone()),
            )
            .child(
                line()
                    .flex_1()
                    .min_w_0()
                    .gap(px(8.))
                    .child(
                        div()
                            .flex_shrink_1()
                            .truncate()
                            .text_color(rgb(TEXT))
                            .child(row.path.clone()),
                    )
                    .when(row.webhook().is_some(), |s| {
                        s.child(glyph("hook").size(px(12.5)).text_color(rgb(BLUE)))
                    })
                    .when_some(row.replay_of, |s, original| {
                        s.child(glyph("replay").size(px(12.5)))
                            .child(div().flex_shrink_0().child(format!("#{original}")))
                    }),
            )
            .child(cell(80.).text_right().child(row.time_label()))
            .child(cell(85.).text_right().child(
                // El tamaño de un stream crece mientras está abierto.
                if row.in_progress() && row.stream.is_none() {
                    "—".to_owned()
                } else {
                    size_label(row.bytes)
                },
            ))
            .on_scroll(cx.listener(|this, event: &gpui::ScrollEvent, _, cx| {
                this.viewport.update(cx, |view, cx| {
                    if view.glide.wheel(
                        &view.scroll.0.borrow().base_handle,
                        event.delta,
                        cx.reduce_motion(),
                    ) {
                        cx.stop_propagation();
                        cx.notify();
                    }
                });
            }))
            .on_click(cx.listener(move |this, _, window, cx| this.choose(id, window, cx)))
    }

    fn filters(&self, cx: &Context<Self>) -> Div {
        let t = &self.traffic;
        let protocols = [None, Some("HTTP"), Some("HTTPS"), Some("WS"), Some("SSE")];
        let option = |id: &'static str, enabled: bool| {
            line()
                .id(id)
                .cursor_pointer()
                .h(px(26.))
                .rounded(px(6.))
                .border_1()
                .border_color(rgb(if enabled { BLUE } else { BORDER }))
                .px(px(10.))
                .text_color(rgb(if enabled { TEXT } else { MUTED }))
                .hover(|s| s.bg(rgb(RAISED)))
                .child(id)
        };
        line()
            .h(px(47.))
            .px(px(14.))
            .gap(px(10.))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(
                line()
                    .w(px(240.))
                    .min_w(px(92.))
                    .flex_shrink_1()
                    .px(px(9.))
                    .h(px(28.))
                    .gap(px(6.))
                    .border_1()
                    .border_color(rgb(0x383a42))
                    .rounded(px(6.))
                    .text_color(rgb(DIM))
                    .child(glyph("filter"))
                    .child(
                        div().flex_1().min_w_0().child(
                            Input::new(&self.quick)
                                .appearance(false)
                                .bordered(false)
                                .focus_bordered(false)
                                .h(px(24.))
                                .text_size(px(13.))
                                .aria_label("Filter by method or status"),
                        ),
                    )
                    .child("/"),
            )
            .child(
                line()
                    .bg(rgb(0x202125))
                    .rounded(px(6.))
                    .p(px(2.))
                    .children(protocols.map(|p| {
                        let label = p.unwrap_or("All");
                        line()
                            .id(label)
                            .cursor_pointer()
                            .h(px(22.))
                            .px(px(9.))
                            .rounded(px(4.))
                            .text_color(rgb(MUTED))
                            .hover(|s| s.text_color(rgb(TEXT)))
                            .when(t.protocol == p, |s| {
                                s.bg(rgb(0x2b2d32)).text_color(rgb(TEXT))
                            })
                            .child(label)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.traffic.protocol = p;
                                this.traffic.refilter();
                                this.filtered(cx);
                            }))
                    })),
            )
            .child(
                option("4xx–5xx", t.errors).on_click(cx.listener(|this, _, _, cx| {
                    this.traffic.set_errors(!this.traffic.errors);
                    this.filtered(cx);
                })),
            )
            .child(
                option("Webhooks", t.only_hooks).on_click(cx.listener(|this, _, _, cx| {
                    this.traffic.only_hooks = !this.traffic.only_hooks;
                    this.traffic.refilter();
                    this.filtered(cx);
                })),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .text_right()
                    .truncate()
                    .text_color(rgb(DIM))
                    .child(format!(
                        "{} requests · {}",
                        t.visible.len(),
                        size_label(t.visible_bytes)
                    )),
            )
            .child(
                tool("latest", "down", "Jump to latest").on_click(cx.listener(|this, _, _, cx| {
                    this.viewport.update(cx, Viewport::reset);
                    this.scroll.scroll_to_bottom();
                    cx.notify();
                })),
            )
    }

    pub(super) fn table(&self, cx: &Context<Self>) -> Div {
        let count = self.traffic.visible.len();
        let list = self
            .viewport
            .clone()
            .cached(StyleRefinement::default().size_full());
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
                    .when(count > 0, |s| s.child(list))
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

// Solo esta vista se invalida en cada fotograma de la rueda.
pub(super) struct Viewport {
    studio: gpui::WeakEntity<Studio>,
    scroll: UniformListScrollHandle,
    glide: Glide,
}

impl Viewport {
    pub fn new(scroll: &UniformListScrollHandle, cx: &mut Context<Studio>) -> Entity<Self> {
        let studio = cx.weak_entity();
        cx.new(|_| Self {
            studio,
            scroll: scroll.clone(),
            glide: Glide::default(),
        })
    }

    pub fn reset(&mut self, cx: &mut Context<Self>) {
        self.glide.cancel();
        cx.notify();
    }

    /// Desplaza la lista y la animación en curso.
    pub fn shift(&mut self, by: Pixels) {
        shift(&self.scroll, by);
        self.glide.shift(f32::from(by));
    }

    pub fn moving(&self) -> bool {
        self.glide.moving()
    }
}

impl Render for Viewport {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.glide.advance(
            &self.scroll.0.borrow().base_handle,
            window,
            cx.reduce_motion(),
        );
        let parent = self.studio.clone();
        let count = parent
            .upgrade()
            .map_or(0, |view| view.read(cx).traffic.visible.len());
        let list = uniform_list("traffic", count, move |range, _, cx| {
            parent
                .update(cx, |this, cx| {
                    range
                        .filter_map(|i| {
                            this.traffic
                                .row(i)
                                .map(|row| this.table_row(i, row, cx).into_any_element())
                        })
                        .collect()
                })
                .unwrap_or_default()
        })
        .size_full()
        .track_scroll(&self.scroll);
        div()
            .relative()
            .size_full()
            .overflow_hidden()
            .child(list)
            .child(Scrollbar::vertical(&self.scroll))
    }
}
