use super::*;
use crate::traffic::{Scope, local_port};

pub(super) const WIDTH: f32 = 232.;

fn heading(label: &'static str) -> Div {
    div()
        .px(px(8.))
        .mb(px(6.))
        .text_size(px(13.))
        .text_color(rgb(DIM))
        .font_weight(gpui::FontWeight::MEDIUM)
        .child(label)
}

fn service(host: &str) -> &'static str {
    match host {
        "localhost:3000" => "Next.js",
        "localhost:8787" => "Wrangler",
        "localhost:5173" => "Vite",
        "localhost:6006" => "Storybook",
        _ => "Local",
    }
}

impl Studio {
    fn scope_item(
        &self,
        scope: Scope,
        label: String,
        icon: &'static str,
        count: usize,
        cx: &Context<Self>,
    ) -> impl IntoElement {
        let selected = scope == self.traffic.scope;
        line()
            .id(gpui::SharedString::from(format!("{icon}-{label}")))
            .px(px(8.))
            .gap(px(8.))
            .h(px(27.))
            .rounded(px(5.))
            .cursor_pointer()
            .text_color(rgb(MUTED))
            .hover(|s| s.bg(rgb(RAISED)).text_color(rgb(TEXT)))
            .when(selected, |s| s.bg(rgb(0x202226)).text_color(rgb(TEXT)))
            .child(glyph(icon).text_color(rgb(DIM)).size(px(13.)))
            .child(div().flex_1().truncate().child(label))
            .child(div().text_color(rgb(DIM)).child(count.to_string()))
            .on_click(cx.listener(move |this, _, _, cx| {
                this.traffic
                    .set_scope(if selected { Scope::All } else { scope.clone() });
                this.filtered(cx);
            }))
    }

    fn port(&self, host: &str, cx: &Context<Self>) -> impl IntoElement {
        let enabled = !self.traffic.disabled.contains(host);
        let key = host.to_string();
        let toggle = key.clone();
        let selected = self.traffic.scope == Scope::Host(key.clone());
        let knob = div()
            .size(px(9.))
            .rounded_full()
            .bg(rgb(if enabled { BASE } else { MUTED }));
        line()
            .id(gpui::SharedString::from(key.clone()))
            .h(px(27.))
            .px(px(9.))
            .gap(px(9.))
            .cursor_pointer()
            .rounded(px(5.))
            .hover(|s| s.bg(rgb(RAISED)))
            .when(selected, |s| s.bg(rgb(RAISED)))
            .child(
                div()
                    .size(px(7.))
                    .rounded_full()
                    .bg(rgb(if enabled { GREEN } else { DIM })),
            )
            .child(
                div()
                    .font_family(MONO)
                    .text_size(px(12.5))
                    .text_color(rgb(if enabled { TEXT } else { DIM }))
                    .child(host.trim_start_matches("localhost").to_owned()),
            )
            .child(
                div()
                    .flex_1()
                    .text_color(rgb(if enabled { MUTED } else { DIM }))
                    .child(service(host)),
            )
            .child(
                line()
                    .id("enabled")
                    .w(px(22.))
                    .h(px(12.))
                    .rounded_full()
                    .px(px(2.))
                    .bg(rgb(if enabled { BLUE } else { 0x393c42 }))
                    .child(knob.with_animation(
                        ("toggle", usize::from(enabled)),
                        fade(140),
                        move |dot, t| dot.ml(px(if enabled { 9. * t } else { 9. * (1. - t) })),
                    ))
                    .tooltip(|w, cx| Tooltip::new("Include this port in the list").build(w, cx))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        cx.stop_propagation();
                        this.traffic.toggle_port(&toggle);
                        this.filtered(cx);
                    })),
            )
            .on_click(cx.listener(move |this, _, _, cx| {
                this.traffic.disabled.remove(&key);
                this.traffic.set_scope(if selected {
                    Scope::All
                } else {
                    Scope::Host(key.clone())
                });
                this.filtered(cx);
            }))
    }

    pub(super) fn sidebar(&self, cx: &Context<Self>) -> Div {
        let t = &self.traffic;
        let origin = match self.feed {
            Feed::Starting => "Starting",
            Feed::Failed(_) => "Offline",
            Feed::Live { address: None, .. } => "Local fixture",
            Feed::Live { .. } => "Local proxy",
        };
        let mut list = column()
            .id("hosts")
            .overflow_y_scroll()
            .flex_1()
            .px(px(8.))
            .pt(px(15.))
            .pb(px(12.));
        let mut local = t
            .hosts
            .keys()
            .filter(|h| local_port(h).is_some())
            .collect::<Vec<_>>();
        local.sort_by_key(|h| match h.as_str() {
            "localhost:3000" => 0,
            "localhost:8787" => 1,
            _ => 2,
        });
        if !local.is_empty() {
            list = list
                .child(heading("Local ports"))
                .children(local.into_iter().map(|h| self.port(h, cx)));
        }
        if !t.apps.is_empty() {
            let mut apps = t.apps.iter().collect::<Vec<_>>();
            apps.sort_by_key(|(_, count)| std::cmp::Reverse(**count));
            list = list
                .child(heading("Apps").mt(px(16.)))
                .children(apps.into_iter().map(|(name, n)| {
                    self.scope_item(Scope::App(name.clone()), name.clone(), "app", *n, cx)
                }));
        }
        let mut domains = t.domains.iter().collect::<Vec<_>>();
        domains.sort_by_key(|(name, _)| name.as_str() != "localhost");
        list = list
            .child(heading("Domains").mt(px(16.)))
            .child(self.scope_item(Scope::All, "All domains".into(), "globe", t.len(), cx))
            .children(domains.into_iter().map(|(name, n)| {
                self.scope_item(Scope::Domain(name.clone()), name.clone(), "globe", *n, cx)
            }));
        if !t.hooks.is_empty() {
            list = list
                .child(heading("Webhooks").mt(px(16.)))
                .children(t.hooks.iter().map(|(name, n)| {
                    let label = match name.as_str() {
                        "stripe" => "Stripe",
                        "github" => "GitHub",
                        other => other,
                    };
                    self.scope_item(Scope::Hook(name.clone()), label.to_owned(), "hook", *n, cx)
                }));
        }
        #[cfg(windows)]
        let list = list.when_some(self.system.as_ref(), |list, system| {
            let (label, color) = match (system.pending, system.active) {
                (true, _) => ("…", MUTED),
                (_, true) => ("On", GREEN),
                (_, false) => ("Off", MUTED),
            };
            list.child(
                line()
                    .id("system-proxy")
                    .mt(px(16.))
                    .px(px(8.))
                    .h(px(28.))
                    .rounded(px(5.))
                    .bg(rgb(RAISED))
                    .text_color(rgb(TEXT))
                    .child(div().flex_1().child("System proxy"))
                    .child(div().text_color(rgb(color)).child(label))
                    .tooltip(|window, cx| {
                        Tooltip::new(
                            "Route Windows traffic through Portcraft. HTTPS requires MITM support.",
                        )
                        .build(window, cx)
                    })
                    .when(!system.pending, |button| {
                        button
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BORDER)))
                            .on_click(cx.listener(|this, _, _, cx| this.toggle_system(cx)))
                    }),
            )
        });
        column()
            .w(px(WIDTH))
            .flex_shrink_0()
            .h_full()
            .bg(rgb(BASE))
            .border_r_1()
            .border_color(rgb(BORDER))
            .child(list)
            .child(
                column()
                    .flex_shrink_0()
                    .border_t_1()
                    .border_color(rgb(BORDER))
                    .px(px(16.))
                    .py(px(12.))
                    .gap(px(7.))
                    .child(
                        line()
                            .gap(px(8.))
                            .child(glyph("plug").text_color(rgb(MUTED)))
                            .child(origin)
                            .child(
                                div()
                                    .font_family(MONO)
                                    .text_size(px(12.))
                                    .text_color(rgb(MUTED))
                                    .children(
                                        self.feed.address().map(|a| format!(":{}", a.port())),
                                    ),
                            ),
                    )
                    .when(matches!(self.feed, Feed::Live { .. }), |s| {
                        s.child(
                            line()
                                .gap(px(9.))
                                .text_color(rgb(MUTED))
                                .child(
                                    div()
                                        .mx(px(3.))
                                        .size(px(7.))
                                        .rounded_full()
                                        .bg(rgb(if t.paused { AMBER } else { GREEN })),
                                )
                                .child(if t.paused { "Paused" } else { "Running" })
                                .when(!t.apps.is_empty(), |s| {
                                    s.child("·").child(format!("{} apps", t.apps.len()))
                                }),
                        )
                    }),
            )
    }
}
