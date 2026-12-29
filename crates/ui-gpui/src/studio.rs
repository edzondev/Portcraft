mod icons;
mod inspector;
mod motion;
mod sidebar;
use gpui::{Animation, AnimationExt, StyleRefinement};
use icons::glyph;
use motion::{Glide, Tween};
mod table;

use gpui::{
    AppContext, Context, Div, Entity, FocusHandle, InteractiveElement, IntoElement, KeyDownEvent,
    ParentElement, Render, ScrollStrategy, Stateful, StatefulInteractiveElement, Styled,
    UniformListScrollHandle, Window, WindowControlArea, div, prelude::FluentBuilder, px, rgb,
};
use gpui_component::{
    input::{Input, InputEvent, InputState},
    resizable::{resizable_panel, v_resizable},
    tooltip::Tooltip,
};
use std::time::Duration;

use crate::traffic::{Traffic, TrafficSource};
use inspector::Inspector;

const BASE: u32 = 0x101114;
const PANEL: u32 = 0x16171a;
const RAISED: u32 = 0x222429;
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

fn status_color(status: u16) -> u32 {
    match status {
        200..300 => GREEN,
        300..500 => AMBER,
        500..600 => CORAL,
        _ => BLUE,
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
        .tooltip(move |window, cx| Tooltip::new(hint).build(window, cx))
        .child(glyph(icon))
}

pub struct Studio {
    source: Option<Box<dyn TrafficSource>>,
    traffic: Traffic,
    search: Entity<InputState>,
    focus: FocusHandle,
    scroll: UniformListScrollHandle,
    split: Entity<gpui_component::resizable::ResizableState>,
    sidebar_open: bool,
    sidebar_width: Tween,
    viewport: Entity<table::Viewport>,
    quick: Entity<InputState>,
    inspector: Option<Entity<Inspector>>,
}

impl Studio {
    pub fn new(
        mut source: Option<Box<dyn TrafficSource>>,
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
                this.filtered(cx);
            }
        })
        .detach();
        let mut traffic = Traffic::default();
        if let Some(stream) = &mut source {
            traffic.ingest(stream.take_batch(10_000));
            cx.spawn(async move |view, cx| {
                loop {
                    cx.background_executor().timer(Duration::from_secs(1)).await;
                    if view.update(cx, |this, cx| this.poll(cx)).is_err() {
                        break;
                    }
                }
            })
            .detach();
        }
        let scroll = UniformListScrollHandle::new();
        let viewport = table::Viewport::new(&scroll, cx);
        let mut studio = Self {
            source,
            traffic,
            search,
            focus,
            scroll,
            split: cx.new(|_| Default::default()),
            sidebar_open: true,
            sidebar_width: Tween::at(sidebar::WIDTH),
            viewport,
            quick,
            inspector: None,
        };
        if let Some(index) = (0..studio.traffic.visible.len().min(12))
            .find(|&i| studio.traffic.row(i).is_some_and(|row| row.status == 422))
        {
            studio.inspect(index, window, cx);
        }
        studio
    }

    fn poll(&mut self, cx: &mut Context<Self>) {
        if self.traffic.paused {
            return;
        }
        if let Some(source) = &mut self.source {
            let rows = source.take_batch(1);
            if !rows.is_empty() {
                let follow = self.scroll.is_scrolled_to_end() == Some(true);
                let old_len = self.traffic.visible.len();
                self.traffic.ingest(rows);
                if self.traffic.visible.len() != old_len {
                    self.viewport.update(cx, |_, cx| cx.notify());
                }
                if follow && !self.viewport.read(cx).moving() {
                    self.scroll.scroll_to_bottom();
                }
                cx.notify();
            }
        }
    }

    fn filtered(&mut self, cx: &mut Context<Self>) {
        self.viewport.update(cx, table::Viewport::reset);
        if self.traffic.selected().is_none() {
            self.inspector = None;
        }
        self.scroll.scroll_to_item_strict(0, ScrollStrategy::Top);
        cx.notify();
    }

    fn inspect(&mut self, index: usize, window: &mut Window, cx: &mut Context<Self>) {
        self.viewport.update(cx, table::Viewport::reset);
        self.traffic.select(index);
        self.inspector = self
            .traffic
            .selected()
            .zip(self.source.as_ref())
            .map(|(row, source)| {
                let pair = self
                    .traffic
                    .comparison()
                    .filter(|other| {
                        row.bytes <= crate::traffic::BODY_LIMIT
                            && other.bytes <= crate::traffic::BODY_LIMIT
                    })
                    .map(|other| (other.clone(), source.detail(other).response.body));
                let tabs = self.inspector.as_ref().map(|view| view.read(cx).tabs);
                cx.new(|cx| {
                    Inspector::new(
                        row.clone(),
                        source.detail(row),
                        pair,
                        tabs,
                        self.split.clone(),
                        window,
                        cx,
                    )
                })
            });
        window.focus(&self.focus, cx);
        cx.notify();
    }

    fn toolbar(&self, window: &Window, cx: &Context<Self>) -> Div {
        let paused = self.traffic.paused;
        let active = self.source.is_some();
        let label = if !active {
            "Offline"
        } else if paused {
            "Paused"
        } else {
            "Capturing"
        };
        let color = if !active {
            MUTED
        } else if paused {
            AMBER
        } else {
            CORAL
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
                            .child("127.0.0.1:9090"),
                    ),
            )
            .when(active, |bar| {
                bar.child(
                    tool(
                        "pause",
                        if paused { "play" } else { "pause" },
                        if paused { "Resume" } else { "Pause" },
                    )
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.traffic.toggle_pause();
                        cx.notify();
                    })),
                )
                .child(
                    tool("clear", "trash", "Clear traffic").on_click(cx.listener(
                        |this, _, _, cx| {
                            this.traffic.clear();
                            this.filtered(cx);
                        },
                    )),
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
                    .tooltip(|window, cx| {
                        Tooltip::new("Coming with terminal support").build(window, cx)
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

        let inspector = self
            .inspector
            .as_ref()
            .map(|view| view.clone().cached(StyleRefinement::default().size_full()));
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
                            .children(inspector)
                            .when(self.inspector.is_none(), |s| {
                                s.child("Select a request to inspect")
                            }),
                    ),
            );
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
