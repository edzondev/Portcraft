mod compare;
mod diff;
mod icons;
mod inspector;
mod motion;
mod replay;
mod sidebar;
mod webhooks;
use gpui::{Animation, AnimationExt, StyleRefinement};
use icons::glyph;
use motion::{Glide, Tween};
mod table;

use gpui::{
    App, AppContext, Context, Div, Entity, FocusHandle, InteractiveElement, IntoElement,
    KeyDownEvent, ParentElement, Pixels, Render, ScrollStrategy, SharedString, Stateful,
    StatefulInteractiveElement, Styled, Task, UniformListScrollHandle, Window, WindowControlArea,
    div, prelude::FluentBuilder, px, rgb,
};
use gpui_component::{
    input::{Input, InputEvent, InputState},
    resizable::{resizable_panel, v_resizable},
    tooltip::Tooltip,
};
use std::{io, net::SocketAddr, time::Duration};

#[cfg(windows)]
use crate::proxy::SystemState;
use crate::{
    capture::Capture,
    fixture::{self, Fixture},
    https,
    proxy::{self, Startup},
    replay::Replays,
    traffic::{BODY_LIMIT, ExchangeState, Traffic, TrafficSource, UiExchangeSummary},
};
use diff::Comparison;
use inspector::{Inspector, Messages, Tab, Tabs};
use replay::{Form, Replay};
use webhooks::Webhooks;

/// Agrupa los cambios del tráfico: como mucho se redibuja una vez por intervalo.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

const BASE: u32 = 0x101114;
const PANEL: u32 = 0x16171a;
const RAISED: u32 = 0x222429;
const SELECTED: u32 = 0x23314b;
const BORDER: u32 = 0x2b2d34;
const TEXT: u32 = 0xeaecef;
const MUTED: u32 = 0xa9adb6;
const BLUE: u32 = 0x8ea8ff;
const GREEN: u32 = 0x7dd6a0;
const AMBER: u32 = 0xf1bb68;
const CORAL: u32 = 0xff8985;
const DIM: u32 = 0x868b95;
const MONO: &str = "Cascadia Mono";
const SANS: &str = "Segoe UI";

fn fade(ms: u64) -> Animation {
    Animation::new(Duration::from_millis(ms)).with_easing(|t| 1. - (1. - t).powi(3))
}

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

fn tool(id: &'static str, icon: &'static str, hint: &'static str) -> Stateful<Div> {
    line()
        .id(id)
        .size(px(28.))
        .justify_center()
        .cursor_pointer()
        .rounded(px(5.))
        .text_color(rgb(MUTED))
        .hover(|s| s.bg(rgb(RAISED)).text_color(rgb(TEXT)))
        // Para que lo encuentren los tests. En la aplicación no hace nada.
        .debug_selector(|| hint.to_owned())
        .tooltip(move |window, cx| Tooltip::new(hint).build(window, cx))
        .child(glyph(icon))
}

fn button(icon: &'static str, label: impl Into<SharedString>) -> Stateful<Div> {
    let label = label.into();
    line()
        .id(label.clone())
        .debug_selector(|| label.to_string())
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
        .child(div().truncate().child(label))
}

/// Si una lista está desplazada hasta el final.
///
/// `is_scrolled_to_end` no sirve: GPUI redondea el máximo y no la posición, así que con una escala
/// fraccionaria puede dar false estando al final.
fn at_end(scroll: &UniformListScrollHandle) -> bool {
    let handle = &scroll.0.borrow().base_handle;
    handle.max_offset().y + handle.offset().y < table::ROW_HEIGHT
}

/// Mantiene a la vista las mismas filas cuando desaparece por arriba una altura de `by`.
fn shift(scroll: &UniformListScrollHandle, by: Pixels) {
    let handle = &scroll.0.borrow().base_handle;
    let mut offset = handle.offset();
    offset.y = (offset.y + by).min(px(0.));
    handle.set_offset(offset);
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

impl Feed {
    fn messages<'a>(&'a self, warning: Option<&'a str>) -> impl Iterator<Item = &'a str> {
        let failure = match self {
            Feed::Failed(message) => Some(message.as_str()),
            _ => None,
        };
        failure.into_iter().chain(warning)
    }

    /// Falta con los datos simulados. Sin proxy en marcha es la que se intenta usar.
    fn address(&self) -> Option<SocketAddr> {
        match self {
            Feed::Live { address, .. } => *address,
            Feed::Starting | Feed::Failed(_) => Some(proxy::ADDRESS),
        }
    }
}

/// Detalle de la fila seleccionada.
enum Panel {
    Loading,
    Ready(Entity<Inspector>),
    /// El intercambio ya no está en la captura.
    Gone,
}

/// Lo que ocupa el sitio del detalle mientras se usa.
enum Tool {
    /// Se está leyendo la petición que se va a repetir.
    Opening(#[expect(dead_code, reason = "al soltarla se cancela")] Task<()>),
    Replay(Entity<Form>),
    Diff(Entity<Comparison>),
}

#[cfg(windows)]
struct SystemToggle {
    control: proxy::SystemControl,
    state: SystemState,
    pending: bool,
}

/// Se ve mientras el proxy del sistema siga activo.
#[cfg(windows)]
fn system_notice(state: SystemState) -> Option<&'static str> {
    (state == SystemState::Unprotected).then_some(
        "System proxy is on, but the program that opened Portcraft can also close the process that \
         restores it. If you lose your connection after Portcraft is terminated, open Portcraft \
         again.",
    )
}

/// Interceptación de HTTPS, según la última respuesta del proxy.
struct Https {
    control: https::Control,
    status: https::Status,
    /// Puede tardar lo que tarde el usuario en contestar a Windows.
    pending: Option<https::Action>,
}

pub struct Studio {
    #[cfg(windows)]
    system: Option<SystemToggle>,
    /// Falta si no hay un proxy en marcha.
    https: Option<Https>,
    /// Igual que `https`.
    webhooks: Option<Webhooks>,
    /// Igual que `https`.
    replays: Option<Replays>,
    warning: Option<String>,
    feed: Feed,
    traffic: Traffic,
    search: Entity<InputState>,
    focus: FocusHandle,
    scroll: UniformListScrollHandle,
    split: Entity<gpui_component::resizable::ResizableState>,
    sidebar_open: bool,
    sidebar_width: Tween,
    viewport: Entity<table::Viewport>,
    quick: Entity<InputState>,
    panel: Panel,
    /// Pestañas abiertas en el último detalle, para mantenerlas en el siguiente.
    tabs: Tabs,
    /// Los de la fila seleccionada, si es un stream. No están en el detalle porque este se vuelve a
    /// crear cuando el stream termina.
    messages: Option<Entity<Messages>>,
    /// Al sustituirla se cancela la carga anterior.
    loading: Task<()>,
    tool: Option<Tool>,
    /// El último formulario abierto desde el detalle, aunque ahora se vea otra cosa.
    draft: Option<Entity<Form>>,
    replay: Option<Replay>,
}

impl Studio {
    /// Sin `startup` muestra datos simulados.
    pub fn new(
        startup: Option<Startup>,
        warning: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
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

        let quick = cx.new(|cx| InputState::new(window, cx).placeholder("Filter"));
        cx.subscribe_in(&quick, window, |this, input, event: &InputEvent, _, cx| {
            if matches!(event, InputEvent::Change) {
                this.traffic.quick = input.read(cx).value().to_ascii_lowercase();
                this.traffic.refilter();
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
                    .update_in(cx, |this, window, cx| this.started(started, window, cx))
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

        let scroll = UniformListScrollHandle::new();
        let viewport = table::Viewport::new(&scroll, cx);
        let mut studio = Self {
            #[cfg(windows)]
            system: None,
            https: None,
            webhooks: None,
            replays: None,
            warning,
            feed: Feed::Starting,
            traffic: Traffic::new(0),
            search,
            focus,
            scroll,
            split: cx.new(|_| Default::default()),
            sidebar_open: true,
            sidebar_width: Tween::at(sidebar::WIDTH),
            viewport,
            quick,
            panel: Panel::Loading,
            tabs: [Tab::Overview, Tab::Body, Tab::Messages],
            messages: None,
            loading: Task::ready(()),
            tool: None,
            draft: None,
            replay: None,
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

    fn started(
        &mut self,
        started: io::Result<proxy::Listening>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.feed = match started {
            Ok(proxy) => {
                #[cfg(windows)]
                {
                    self.system = Some(SystemToggle {
                        control: proxy.system,
                        state: SystemState::Off,
                        pending: false,
                    });
                }
                self.https = Some(Https {
                    control: proxy.https,
                    status: https::Status::default(),
                    pending: None,
                });
                self.webhooks = Some(Webhooks::new(proxy.webhooks, window, cx));
                self.replays = Some(proxy.replays);
                self.traffic.limit = proxy.captures.max_entries();
                Feed::Live {
                    source: Box::new(Capture::new(proxy.captures)),
                    address: Some(proxy.address),
                }
            }
            Err(error) => Feed::Failed(startup_error(&error)),
        };
        // Si el usuario ya consintió en otra sesión, no hay que volver a pedírselo.
        self.request_https(https::Action::Resume, cx);
        cx.notify();
    }

    fn poll(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Feed::Live { source, .. } = &mut self.feed else {
            return;
        };
        let rows = source.poll();
        if !rows.is_empty() {
            self.ingest(rows, window, cx);
        }
        self.refresh_messages(cx);
    }

    fn ingest(
        &mut self,
        rows: Vec<UiExchangeSummary>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let follow = at_end(&self.scroll);
        // No incluye el tamaño, que en un stream cambia con cada mensaje: volver a cargar el detalle
        // cada vez no dejaría usarlo.
        let shown = |traffic: &Traffic| {
            let row = traffic.selected()?;
            Some((row.id, row.status, row.state.clone()))
        };
        let before = shown(&self.traffic);
        if let (Some(Tool::Diff(diff)), Feed::Live { source, .. }) = (&self.tool, &self.feed) {
            diff.update(cx, |diff, cx| diff.refresh(&rows, source.as_ref(), cx));
        }
        let evicted = self.traffic.ingest(rows);
        self.viewport.update(cx, |view, cx| {
            if follow && !view.moving() {
                self.scroll.scroll_to_bottom();
            } else if evicted > 0 {
                view.shift(table::ROW_HEIGHT * evicted as f32);
            }
            cx.notify();
        });
        if shown(&self.traffic) != before {
            self.load_detail(window, cx);
        }
        cx.notify();
    }

    /// Pide los mensajes que le falten al stream seleccionado.
    fn refresh_messages(&self, cx: &mut Context<Self>) {
        let (Some(messages), Some(row), Feed::Live { source, .. }) =
            (&self.messages, self.traffic.selected(), &self.feed)
        else {
            return;
        };
        messages.update(cx, |view, cx| view.refresh(source.as_ref(), row, cx));
    }

    fn filtered(&mut self, cx: &mut Context<Self>) {
        self.viewport.update(cx, table::Viewport::reset);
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
        // También lo que se completó para repetir una petición.
        self.draft = None;
        self.forget_replay();
        self.set_tool(None, cx);
        self.filtered(cx);
    }

    fn set_tool(&mut self, tool: Option<Tool>, cx: &mut Context<Self>) {
        self.tool = tool;
        // Las filas resaltadas son las del panel.
        self.viewport.update(cx, |_, cx| cx.notify());
        cx.notify();
    }

    /// Un clic en la tabla abre una fila o, si se está comparando, la pone en el Diff.
    fn choose(&mut self, id: u64, window: &mut Window, cx: &mut Context<Self>) {
        if let (Some(Tool::Diff(diff)), Feed::Live { source, .. }, Some(row)) =
            (&self.tool, &self.feed, self.traffic.get(id))
        {
            diff.update(cx, |diff, cx| diff.choose(row.clone(), source.as_ref(), cx));
            self.viewport.update(cx, table::Viewport::reset);
        } else {
            self.inspect(id, window, cx);
        }
    }

    fn highlighted(&self, id: u64, cx: &App) -> bool {
        match &self.tool {
            Some(Tool::Diff(diff)) => diff.read(cx).contains(id),
            _ => self.traffic.selected().is_some_and(|row| row.id == id),
        }
    }

    /// Compara la fila seleccionada con la que se propone, si hay alguna, o con la que se elija.
    fn compare_selected(&mut self, cx: &mut Context<Self>) {
        let Some(row) = self.traffic.selected().cloned() else {
            return;
        };
        match self.traffic.comparison().cloned() {
            // La más antigua, a la izquierda.
            Some(other) if other.id < row.id => self.compare([Some(other), Some(row)], 0, cx),
            other => self.compare([Some(row), other], 1, cx),
        }
    }

    /// Abre el Diff. `active` es el lado que cambia al elegir otra fila.
    fn compare(
        &mut self,
        sides: [Option<UiExchangeSummary>; 2],
        active: usize,
        cx: &mut Context<Self>,
    ) {
        let Feed::Live { source, .. } = &self.feed else {
            return;
        };
        let studio = cx.weak_entity();
        let diff = cx.new(|cx| Comparison::new(studio, sides, active, source.as_ref(), cx));
        self.set_tool(Some(Tool::Diff(diff)), cx);
    }

    fn set_panel(&mut self, panel: Panel, cx: &Context<Self>) {
        if let Panel::Ready(view) = &self.panel {
            self.tabs = view.read(cx).tabs;
        }
        self.panel = panel;
    }

    fn inspect(&mut self, id: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.viewport.update(cx, table::Viewport::reset);
        self.tool = None;
        self.traffic.select(id);
        self.set_panel(Panel::Loading, cx);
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
        let row = row.clone();
        self.messages = row.stream.map(|_| match self.messages.take() {
            Some(messages) if messages.read(cx).id == row.id => messages,
            _ => cx.new(|_| Messages::new(&row)),
        });
        let detail = cx.background_spawn(source.detail(&row));
        self.loading = cx.spawn_in(window, async move |view, cx| {
            let detail = detail.await;
            // Solo falla si la ventana se cerró.
            let _ = view.update_in(cx, |this, window, cx| {
                // Guarda las pestañas antes de crear el detalle que las hereda.
                this.set_panel(Panel::Gone, cx);
                if let Some(detail) = detail {
                    let studio = cx.weak_entity();
                    let view = cx.new(|cx| Inspector::new(this, studio, row, detail, window, cx));
                    this.panel = Panel::Ready(view);
                }
                cx.notify();
            });
        });
        self.refresh_messages(cx);
    }

    #[cfg(windows)]
    fn toggle_system(&mut self, cx: &mut Context<Self>) {
        let Some(system) = self.system.as_mut().filter(|s| !s.pending) else {
            return;
        };
        system.pending = true;
        let result = system.control.toggle();
        cx.notify();
        cx.spawn(async move |view, cx| {
            let result = result
                .await
                .unwrap_or_else(|_| Err(io::Error::other("proxy stopped")));
            let _ = view.update(cx, |this, cx| {
                if let Some(system) = &mut this.system {
                    system.pending = false;
                    this.warning = match result {
                        Ok(state) => {
                            system.state = state;
                            None
                        }
                        Err(error) => Some(format!(
                            "Could not change the Windows system proxy: {error}"
                        )),
                    };
                    cx.notify();
                }
            });
        })
        .detach();
    }

    fn request_https(&mut self, action: https::Action, cx: &mut Context<Self>) {
        let Some(https) = self.https.as_mut().filter(|https| https.pending.is_none()) else {
            return;
        };
        https.pending = Some(action);
        let status = https.control.request(action);
        cx.notify();
        cx.spawn(async move |view, cx| {
            let status = status.await;
            let _ = view.update(cx, |this, cx| {
                if let Some(https) = &mut this.https {
                    https.pending = None;
                    match status {
                        Ok(status) => https.status = status,
                        Err(_) => https.status.problem = Some("The proxy stopped".to_owned()),
                    }
                    cx.notify();
                }
            });
        })
        .detach();
    }

    fn toolbar(&self, window: &Window, cx: &Context<Self>) -> Div {
        let shell_port = match self.feed {
            Feed::Live {
                address: Some(address),
                ..
            } if cfg!(windows) => Some(address.port()),
            _ => None,
        };
        let paused = self.traffic.paused;
        let active = matches!(self.feed, Feed::Live { .. });
        let (label, color) = match self.feed {
            Feed::Starting => ("Starting", MUTED),
            Feed::Failed(_) => ("Offline", MUTED),
            Feed::Live { .. } if paused => ("Paused", AMBER),
            Feed::Live { .. } => ("Capturing", CORAL),
        };
        let actions = line()
            .gap(px(4.))
            .child(
                line()
                    .w(px(28.))
                    .justify_center()
                    .window_control_area(WindowControlArea::Drag)
                    .child(glyph("routes").size(px(18.))),
            )
            .child(
                line()
                    .gap(px(8.))
                    .w(px(205.))
                    .px(px(7.))
                    .window_control_area(WindowControlArea::Drag)
                    .child(div().size(px(7.)).rounded_full().bg(rgb(color)))
                    .child(label)
                    .child(
                        div()
                            .font_family(MONO)
                            .text_size(px(12.5))
                            .text_color(rgb(MUTED))
                            .children(self.feed.address().map(|address| address.to_string())),
                    ),
            )
            .when(active, |bar| {
                bar.child(
                    tool(
                        "pause",
                        if paused { "play" } else { "pause" },
                        if paused { "Resume" } else { "Pause" },
                    )
                    .on_click(cx.listener(|this, _, window, cx| {
                        if let Feed::Live { source, .. } = &mut this.feed {
                            this.traffic.toggle_pause(source.as_mut());
                            this.poll(window, cx);
                            cx.notify();
                        }
                    })),
                )
                .child(
                    tool("clear", "trash", "Clear traffic")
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
            .h(px(40.))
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
                    .child(glyph("search"))
                    .child(
                        div().flex_1().min_w_0().child(
                            Input::new(&self.search)
                                .appearance(false)
                                .bordered(false)
                                .focus_bordered(false)
                                .h(px(26.))
                                .text_size(px(14.))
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
                    .mr(px(7.))
                    .px(px(13.))
                    .h(px(28.))
                    .font_weight(gpui::FontWeight::MEDIUM)
                    .bg(rgb(0xe5e7eb))
                    .text_color(rgb(BASE))
                    .child(glyph("shell"))
                    .child("Proxy Shell")
                    .when_some(shell_port, |button, port| {
                        button
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(0xffffff)))
                            .tooltip(|window, cx| {
                                Tooltip::new("Open a terminal using this proxy").build(window, cx)
                            })
                            .on_click(cx.listener(move |this, _, _, cx| {
                                let https = this.https.as_ref().map(|https| &https.status.state);
                                let bundle = match https {
                                    Some(https::State::On(bundle)) => bundle.as_ref(),
                                    _ => None,
                                };
                                this.warning = crate::shell::open(port, bundle)
                                    .err()
                                    .map(|error| format!("Could not open Proxy Shell: {error}"));
                                cx.notify();
                            }))
                    })
                    .when(shell_port.is_none(), |button| {
                        button.opacity(0.5).tooltip(|window, cx| {
                            Tooltip::new("Proxy Shell requires a running local proxy on Windows")
                                .build(window, cx)
                        })
                    }),
            )
            .child(
                tool("sidebar", "panel", "Toggle sidebar")
                    .mr(px(13.))
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.sidebar_open = !this.sidebar_open;
                        this.sidebar_width.retarget(
                            if this.sidebar_open {
                                sidebar::WIDTH
                            } else {
                                0.
                            },
                            200,
                        );
                        cx.notify();
                    })),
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
}

impl Render for Studio {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let width = self.sidebar_width.frame(window, cx.reduce_motion());

        let panel = match (&self.tool, self.traffic.selected(), &self.panel) {
            (Some(Tool::Replay(form)), ..) => form.clone().into_any_element(),
            (Some(Tool::Diff(diff)), ..) => diff.clone().into_any_element(),
            (Some(Tool::Opening(_)), ..) => "Loading…".into_any_element(),
            (None, None, _) => "Select a request to inspect".into_any_element(),
            (None, _, Panel::Loading) => "Loading…".into_any_element(),
            (None, _, Panel::Gone) => "This request is no longer in the capture".into_any_element(),
            (None, _, Panel::Ready(view)) => view
                .clone()
                .cached(StyleRefinement::default().size_full())
                .into_any_element(),
        };
        let panels = v_resizable("traffic-inspector")
            .child(
                resizable_panel()
                    .size(px(370.))
                    .size_range(px(160.)..px(10000.))
                    .child(self.table(cx)),
            )
            .child(
                resizable_panel()
                    .size(px(490.))
                    .size_range(px(155.)..px(10000.))
                    .child(
                        column()
                            .size_full()
                            .justify_center()
                            .items_center()
                            .text_color(rgb(MUTED))
                            .child(panel),
                    ),
            );
        let problem = self
            .https
            .as_ref()
            .and_then(|https| https.status.problem.as_deref());
        #[cfg(windows)]
        let notice = self.system.as_ref().and_then(|s| system_notice(s.state));
        #[cfg(not(windows))]
        let notice = None;
        let messages = self
            .feed
            .messages(self.warning.as_deref())
            .chain(notice)
            .chain(problem);
        column()
            .size_full()
            .font_family(SANS)
            .text_size(px(14.))
            .bg(rgb(PANEL))
            .text_color(rgb(TEXT))
            .track_focus(&self.focus)
            .capture_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                let key = &event.keystroke;
                if key.key == "/" && this.focus.is_focused(window) {
                    this.quick.update(cx, |input, cx| input.focus(window, cx));
                    cx.stop_propagation();
                } else if key.modifiers.control && key.key == "k" {
                    this.search.update(cx, |input, cx| {
                        input.focus(window, cx);
                        input.select_all(window, cx);
                    });
                    cx.stop_propagation();
                }
            }))
            .child(self.toolbar(window, cx))
            .children(messages.map(|message| {
                div()
                    .flex_shrink_0()
                    .px(px(15.))
                    .py(px(8.))
                    .bg(rgb(RAISED))
                    .border_b_1()
                    .border_color(rgb(BORDER))
                    .text_color(rgb(CORAL))
                    .child(message.to_owned())
            }))
            .children(self.replay_band(cx))
            .child(
                div()
                    .flex()
                    .flex_1()
                    .min_h_0()
                    .when(width > 0., |this| {
                        this.child(
                            div()
                                .flex()
                                .flex_shrink_0()
                                .w(px(width))
                                .h_full()
                                .overflow_hidden()
                                .justify_end()
                                .child(self.sidebar(cx)),
                        )
                    })
                    .child(div().flex_1().min_w_0().child(panels)),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn only_an_unprotected_system_proxy_warns() {
        assert_eq!(system_notice(SystemState::Off), None);
        assert_eq!(system_notice(SystemState::On), None);
        let notice = system_notice(SystemState::Unprotected).unwrap();
        assert!(notice.contains("System proxy is on") && notice.contains("open Portcraft again"));
    }

    #[test]
    fn a_busy_port_does_not_hide_the_recovery_warning() {
        let busy = startup_error(&io::Error::from(io::ErrorKind::AddrInUse));
        let feed = Feed::Failed(busy.clone());
        let warning = "Could not restore the Windows system proxy";
        assert_eq!(
            feed.messages(Some(warning)).collect::<Vec<_>>(),
            [busy.as_str(), warning]
        );
        assert_eq!(
            Feed::Starting.messages(Some(warning)).collect::<Vec<_>>(),
            [warning]
        );
    }
}
