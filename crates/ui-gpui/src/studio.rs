mod inspector;
mod table;

use gpui::{
    AppContext, Context, Div, Entity, FocusHandle, InteractiveElement, IntoElement, KeyDownEvent,
    ParentElement, Render, ScrollStrategy, Stateful, StatefulInteractiveElement, Styled, Task,
    UniformListScrollHandle, Window, WindowControlArea, div, prelude::FluentBuilder, px, rgb,
};
use gpui_component::{
    input::{Input, InputEvent, InputState},
    resizable::{resizable_panel, v_resizable},
    tooltip::Tooltip,
};
use std::{io, net::SocketAddr, time::Duration};

use crate::{
    capture::Capture,
    fixture::{self, Fixture},
    proxy::{self, Startup},
    traffic::{ExchangeState, Traffic, TrafficSource, UiExchangeSummary},
};
use inspector::Inspector;

/// Agrupa los cambios del tráfico: como mucho se redibuja una vez por intervalo.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

const BASE: u32 = 0x141518;
const PANEL: u32 = 0x1a1b1f;
const RAISED: u32 = 0x222429;
const BORDER: u32 = 0x2b2d34;
const TEXT: u32 = 0xeaecef;
const MUTED: u32 = 0x9da3ae;
const BLUE: u32 = 0x8ea8ff;
const GREEN: u32 = 0x7dd6a0;
const AMBER: u32 = 0xf1bb68;
const CORAL: u32 = 0xff8985;
const MONO: &str = "Consolas";

fn status_color(row: &UiExchangeSummary) -> u32 {
    match (&row.state, row.status) {
        (ExchangeState::Failed(_), _) | (_, Some(500..600)) => CORAL,
        (_, Some(200..300)) => GREEN,
        (_, Some(300..500)) => AMBER,
        (_, Some(_)) => BLUE,
        (_, None) => MUTED,
    }
}

fn startup_error(error: &io::Error) -> String {
    let address = proxy::ADDRESS;
    if error.kind() == io::ErrorKind::AddrInUse {
        format!("{address} is already in use. Close the program using it and restart Portcraft.")
    } else {
        format!("The proxy could not start on {address}: {error}")
    }
}

fn line() -> Div {
    div().flex().items_center().flex_shrink_0()
}

fn column() -> Div {
    div()
        .flex()
        .flex_col()
        .min_h_0()
        .min_w_0()
        .overflow_hidden()
}

fn glyph(icon: &'static str) -> Div {
    div()
        .font_family("Segoe MDL2 Assets")
        .text_size(px(13.))
        .child(icon)
}

fn tool(id: &'static str, icon: &'static str, hint: &'static str) -> Stateful<Div> {
    line()
        .id(id)
        .size(px(28.))
        .justify_center()
        .cursor_pointer()
        .rounded(px(5.))
        .text_color(rgb(MUTED))
        .hover(|s| s.bg(rgb(RAISED)).text_color(rgb(TEXT)))
        .tooltip(move |window, cx| Tooltip::new(hint).build(window, cx))
        .child(glyph(icon))
}

/// De dónde sale el tráfico.
enum Feed {
    Starting,
    /// El proxy no arrancó. Contiene el mensaje para el usuario.
    Failed(String),
    Live {
        source: Box<dyn TrafficSource>,
        /// Dirección en la que escucha el proxy. Falta con los datos simulados.
        address: Option<SocketAddr>,
    },
}

/// Detalle de la fila seleccionada.
enum Panel {
    Loading,
    Ready(Inspector),
    /// El intercambio ya no está en la captura.
    Gone,
}

pub struct Studio {
    feed: Feed,
    traffic: Traffic,
    search: Entity<InputState>,
    focus: FocusHandle,
    scroll: UniformListScrollHandle,
    sidebar_open: bool,
    panel: Panel,
    /// Al sustituirla se cancela la carga anterior.
    loading: Task<()>,
    show_body: [bool; 2],
}

impl Studio {
    /// Sin `startup` muestra datos simulados.
    pub fn new(startup: Option<Startup>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let focus = cx.focus_handle();
        window.focus(&focus, cx);
        let search = cx.new(|cx| InputState::new(window, cx).placeholder("Search traffic"));
        cx.subscribe_in(&search, window, |this, input, event: &InputEvent, _, cx| {
            if matches!(event, InputEvent::Change) {
                this.traffic.search(&input.read(cx).value());
                this.filtered(cx);
            }
        })
        .detach();

        let simulated = startup.is_none();
        cx.spawn_in(window, async move |view, cx| {
            if let Some(startup) = startup {
                let started = startup.await.unwrap_or_else(|_| {
                    Err(io::Error::other("the proxy thread stopped unexpectedly"))
                });
                if view
                    .update(cx, |this, cx| this.started(started, cx))
                    .is_err()
                {
                    return;
                }
            }
            while view
                .update_in(cx, |this, window, cx| this.poll(window, cx))
                .is_ok()
            {
                cx.background_executor().timer(POLL_INTERVAL).await;
            }
        })
        .detach();

        let mut studio = Self {
            feed: Feed::Starting,
            traffic: Traffic::new(0),
            search,
            focus,
            scroll: UniformListScrollHandle::new(),
            sidebar_open: true,
            panel: Panel::Loading,
            loading: Task::ready(()),
            show_body: [false, true],
        };
        if simulated {
            studio.traffic.limit = fixture::ROWS;
            studio.feed = Feed::Live {
                source: Box::<Fixture>::default(),
                address: None,
            };
            studio.poll(window, cx);
            let example = (0..studio.traffic.visible.len())
                .filter_map(|i| studio.traffic.row(i))
                .find(|row| row.status == Some(422))
                .map(|row| row.id);
            if let Some(id) = example {
                studio.inspect(id, window, cx);
            }
            studio.scroll.scroll_to_item_strict(0, ScrollStrategy::Top);
        }
        studio
    }

    fn started(&mut self, started: io::Result<proxy::Listening>, cx: &mut Context<Self>) {
        self.feed = match started {
            Ok(proxy) => {
                self.traffic.limit = proxy.captures.max_entries();
                Feed::Live {
                    source: Box::new(Capture::new(proxy.captures)),
                    address: Some(proxy.address),
                }
            }
            Err(error) => Feed::Failed(startup_error(&error)),
        };
        cx.notify();
    }

    fn poll(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Feed::Live { source, .. } = &mut self.feed else {
            return;
        };
        let rows = source.poll();
        if rows.is_empty() {
            return;
        }
        // `is_scrolled_to_end` no sirve: GPUI redondea el máximo y no la posición, así que con una
        // escala fraccionaria puede dar `false` estando al final.
        let follow = {
            let handle = &self.scroll.0.borrow().base_handle;
            handle.max_offset().y + handle.offset().y < table::ROW_HEIGHT
        };
        let selected = self.traffic.selected().cloned();
        let evicted = self.traffic.ingest(rows);
        if follow {
            self.scroll.scroll_to_bottom();
        } else if evicted > 0 {
            // Mantiene a la vista las mismas filas aunque desaparezcan las de arriba.
            let handle = &self.scroll.0.borrow().base_handle;
            let mut offset = handle.offset();
            offset.y = (offset.y + table::ROW_HEIGHT * evicted as f32).min(px(0.));
            handle.set_offset(offset);
        }
        if self.traffic.selected() != selected.as_ref() {
            self.load_detail(window, cx);
        }
        cx.notify();
    }

    fn filtered(&mut self, cx: &mut Context<Self>) {
        if self.traffic.selected().is_none() {
            self.loading = Task::ready(());
        }
        self.scroll.scroll_to_item_strict(0, ScrollStrategy::Top);
        cx.notify();
    }

    fn clear(&mut self, cx: &mut Context<Self>) {
        if let Feed::Live { source, .. } = &mut self.feed {
            source.clear();
        }
        self.traffic.clear();
        self.filtered(cx);
    }

    fn inspect(&mut self, id: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.traffic.select(id);
        self.panel = Panel::Loading;
        self.load_detail(window, cx);
        window.focus(&self.focus, cx);
        cx.notify();
    }

    /// Lo que ya se ve de la misma fila sigue ahí hasta que llega el detalle nuevo.
    fn load_detail(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let (Some(row), Feed::Live { source, .. }) = (self.traffic.selected(), &self.feed) else {
            self.loading = Task::ready(());
            return;
        };
        let url = row.url();
        let detail = cx.background_spawn(source.detail(row));
        self.loading = cx.spawn_in(window, async move |view, cx| {
            let detail = detail.await;
            // Solo falla si la ventana se cerró.
            let _ = view.update_in(cx, |this, window, cx| {
                this.panel = detail.map_or(Panel::Gone, |detail| {
                    Panel::Ready(Inspector::new(url, detail, window, cx))
                });
                cx.notify();
            });
        });
    }

    fn toolbar(&self, window: &Window, cx: &Context<Self>) -> Div {
        let paused = self.traffic.paused;
        let active = matches!(self.feed, Feed::Live { .. });
        let (label, color) = match self.feed {
            Feed::Starting => ("Starting", MUTED),
            Feed::Failed(_) => ("Offline", MUTED),
            Feed::Live { .. } if paused => ("Paused", AMBER),
            Feed::Live { .. } => ("Capturing", CORAL),
        };
        let address = match self.feed {
            Feed::Live { address, .. } => address,
            Feed::Starting | Feed::Failed(_) => Some(proxy::ADDRESS),
        };
        let actions = line()
            .gap(px(4.))
            .child(
                tool("sidebar", "\u{e700}", "Toggle hosts").on_click(cx.listener(
                    |this, _, _, cx| {
                        this.sidebar_open = !this.sidebar_open;
                        cx.notify();
                    },
                )),
            )
            .child(
                line()
                    .gap(px(8.))
                    .w(px(202.))
                    .px(px(7.))
                    .window_control_area(WindowControlArea::Drag)
                    .child(div().size(px(7.)).rounded_full().bg(rgb(color)))
                    .child(label)
                    .child(
                        div()
                            .font_family(MONO)
                            .text_color(rgb(MUTED))
                            .children(address.map(|address| address.to_string())),
                    ),
            )
            .when(active, |bar| {
                bar.child(
                    tool(
                        "pause",
                        if paused { "\u{e768}" } else { "\u{e769}" },
                        if paused { "Resume" } else { "Pause" },
                    )
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.traffic.toggle_pause();
                        cx.notify();
                    })),
                )
                .child(
                    tool("clear", "\u{e74d}", "Clear traffic")
                        .on_click(cx.listener(|this, _, _, cx| this.clear(cx))),
                )
            });
        let spacer = || {
            div()
                .h_full()
                .flex_1()
                .min_w(px(12.))
                .window_control_area(WindowControlArea::Drag)
        };
        line()
            .w_full()
            .h(px(41.))
            .pl(px(9.))
            .bg(rgb(BASE))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(actions)
            .child(spacer())
            .child(
                line()
                    .flex_shrink_1()
                    .min_w_0()
                    .w(px(380.))
                    .rounded(px(6.))
                    .border_1()
                    .border_color(rgb(BORDER))
                    .bg(rgb(PANEL))
                    .px(px(9.))
                    .gap(px(8.))
                    .text_color(rgb(MUTED))
                    .child(glyph("\u{e721}"))
                    .child(
                        div().flex_1().min_w_0().child(
                            Input::new(&self.search)
                                .appearance(false)
                                .bordered(false)
                                .focus_bordered(false)
                                .h(px(26.))
                                .text_size(px(13.))
                                .aria_label("Search traffic"),
                        ),
                    )
                    .child(div().font_family(MONO).text_size(px(11.)).child("Ctrl K")),
            )
            .child(spacer())
            .child(
                line()
                    .id("shell")
                    .gap(px(7.))
                    .rounded(px(6.))
                    .mr(px(14.))
                    .px(px(12.))
                    .h(px(27.))
                    .bg(rgb(0xd2d5dc))
                    .text_color(rgb(BASE))
                    .child(glyph("\u{e756}"))
                    .child("Proxy Shell")
                    .tooltip(|window, cx| {
                        Tooltip::new("Coming with terminal support").build(window, cx)
                    }),
            )
            .when(cfg!(windows), |bar| {
                bar.children(
                    [
                        (WindowControlArea::Min, "\u{e921}"),
                        (
                            WindowControlArea::Max,
                            if window.is_maximized() {
                                "\u{e923}"
                            } else {
                                "\u{e922}"
                            },
                        ),
                        (WindowControlArea::Close, "\u{e8bb}"),
                    ]
                    .into_iter()
                    .map(|(area, icon)| {
                        let hover = if matches!(area, WindowControlArea::Close) {
                            0xb63742
                        } else {
                            BORDER
                        };
                        line()
                            .w(px(43.))
                            .h_full()
                            .justify_center()
                            .text_color(rgb(MUTED))
                            .window_control_area(area)
                            .hover(move |s| s.bg(rgb(hover)).text_color(rgb(TEXT)))
                            .child(glyph(icon).text_size(px(10.)))
                    }),
                )
            })
    }

    fn sidebar(&self, cx: &Context<Self>) -> impl IntoElement {
        let host_item = |host: Option<&str>, count: usize| {
            let selected = host == self.traffic.host.as_deref();
            let local = host.is_some_and(|h| h.starts_with("localhost:"));
            let key = host.map(str::to_owned);
            let title = host.unwrap_or("All hosts");
            line()
                .id(gpui::SharedString::from(format!("host-{title}")))
                .px(px(9.))
                .gap(px(9.))
                .h(px(29.))
                .rounded(px(5.))
                .cursor_pointer()
                .text_color(rgb(MUTED))
                .hover(|s| s.bg(rgb(RAISED)).text_color(rgb(TEXT)))
                .when(selected, |s| s.bg(rgb(RAISED)).text_color(rgb(TEXT)))
                .child(if local {
                    div().size(px(7.)).mx(px(3.)).rounded_full().bg(rgb(GREEN))
                } else {
                    glyph("\u{e774}").text_color(rgb(MUTED))
                })
                .child(
                    div()
                        .flex_1()
                        .truncate()
                        .when(local, |s| s.font_family(MONO))
                        .child(title.to_owned()),
                )
                .child(
                    div()
                        .text_color(rgb(MUTED))
                        .text_size(px(12.))
                        .child(count.to_string()),
                )
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.traffic.set_host(key.clone());
                    this.filtered(cx);
                }))
        };
        let heading = |title| {
            div()
                .mt(px(16.))
                .mb(px(6.))
                .px(px(9.))
                .text_size(px(12.))
                .text_color(rgb(MUTED))
                .child(title)
        };
        let mut list = column()
            .id("hosts")
            .overflow_y_scroll()
            .flex_1()
            .px(px(8.))
            .pt(px(12.))
            .child(host_item(None, self.traffic.len()));
        for (local, label) in [(true, "Local ports"), (false, "Domains")] {
            let mut items = self
                .traffic
                .hosts
                .iter()
                .filter(|(h, _)| h.starts_with("localhost:") == local)
                .peekable();
            if items.peek().is_some() {
                list = list
                    .child(heading(label))
                    .children(items.map(|(host, count)| host_item(Some(host), *count)));
            }
        }
        column()
            .w(px(211.))
            .flex_shrink_0()
            .h_full()
            .bg(rgb(BASE))
            .border_r_1()
            .border_color(rgb(BORDER))
            .child(list)
    }
}

impl Render for Studio {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let panels = v_resizable("traffic-inspector")
            .child(
                resizable_panel()
                    .size_range(px(160.)..px(10000.))
                    .child(self.table(cx)),
            )
            .child(
                resizable_panel()
                    .size_range(px(155.)..px(10000.))
                    .child(self.inspector(cx)),
            );
        column()
            .size_full()
            .font_family("Segoe UI")
            .text_size(px(13.))
            .bg(rgb(PANEL))
            .text_color(rgb(TEXT))
            .track_focus(&self.focus)
            .capture_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                let key = &event.keystroke;
                if key.modifiers.control && key.key == "k" {
                    this.search.update(cx, |input, cx| {
                        input.focus(window, cx);
                        input.select_all(window, cx);
                    });
                    cx.stop_propagation();
                }
            }))
            .child(self.toolbar(window, cx))
            .when_some(
                match &self.feed {
                    Feed::Failed(message) => Some(message.clone()),
                    _ => None,
                },
                |view, message| {
                    view.child(
                        div()
                            .flex_shrink_0()
                            .px(px(15.))
                            .py(px(8.))
                            .bg(rgb(RAISED))
                            .border_b_1()
                            .border_color(rgb(BORDER))
                            .text_color(rgb(CORAL))
                            .child(message),
                    )
                },
            )
            .child(
                div()
                    .flex()
                    .flex_1()
                    .min_h_0()
                    .when(self.sidebar_open, |this| this.child(self.sidebar(cx)))
                    .child(div().flex_1().min_w_0().child(panels)),
            )
    }
}
