//! El receptor de webhooks en la barra lateral.
#[cfg(test)]
mod tests;

use proxy_core::WebhookConfig;

use super::*;
use crate::webhooks::{self, Action, Control, Receiving};

pub(super) struct Webhooks {
    control: Control,
    /// Conservan lo escrito mientras está en marcha, para volver a activarlo igual.
    port: Entity<InputState>,
    target: Entity<InputState>,
    state: State,
}

enum State {
    /// Con el motivo, si es porque falló lo último que se pidió.
    Off(Option<String>),
    /// Esperando al proxy. Contiene lo que se enseña entretanto.
    Pending(&'static str),
    On(Receiving),
}

impl Webhooks {
    pub(super) fn new(control: Control, window: &mut Window, cx: &mut Context<Studio>) -> Self {
        let port = WebhookConfig::default().port.to_string();
        Self {
            control,
            port: cx.new(|cx| InputState::new(window, cx).default_value(port)),
            target: cx
                .new(|cx| InputState::new(window, cx).placeholder("localhost:3000/api/webhooks")),
            state: State::Off(None),
        }
    }
}

impl Studio {
    /// Si el receptor está en marcha en ese puerto, sin nada pendiente.
    pub(super) fn receives_on(&self, port: u16) -> bool {
        let state = self.webhooks.as_ref().map(|hooks| &hooks.state);
        matches!(state, Some(State::On(receiving)) if receiving.port == port)
    }

    fn start_webhooks(&mut self, cx: &mut Context<Self>) {
        let Some(hooks) = &mut self.webhooks else {
            return;
        };
        let (port, target) = (hooks.port.read(cx).value(), hooks.target.read(cx).value());
        match webhooks::parse(&port, &target) {
            Ok(config) => self.request_webhooks(Action::Start(config), "Starting…", cx),
            Err(error) => {
                hooks.state = State::Off(Some(error));
                cx.notify();
            }
        }
    }

    fn request_webhooks(&mut self, action: Action, label: &'static str, cx: &mut Context<Self>) {
        let Some(hooks) = &mut self.webhooks else {
            return;
        };
        hooks.state = State::Pending(label);
        let outcome = hooks.control.request(action);
        cx.notify();
        cx.spawn(async move |view, cx| {
            let outcome = outcome.await;
            // Solo falla si la ventana se cerró.
            let _ = view.update(cx, |this, cx| {
                if let Some(hooks) = &mut this.webhooks {
                    hooks.state = match outcome {
                        Ok(Ok(Some(receiving))) => State::On(receiving),
                        Ok(Ok(None)) => State::Off(None),
                        Ok(Err(problem)) => State::Off(Some(problem)),
                        Err(_) => State::Off(Some("The proxy stopped".to_owned())),
                    };
                    cx.notify();
                }
            });
        })
        .detach();
    }

    /// Los campos para activarlo o, si está en marcha, dónde escucha y cómo pararlo.
    pub(super) fn receiver(&self, hooks: &Webhooks, cx: &Context<Self>) -> Div {
        let field = |name: &'static str, label: &'static str, input: &Entity<InputState>| {
            column()
                .flex_shrink_0()
                .gap(px(3.))
                .child(div().text_size(px(12.5)).text_color(rgb(DIM)).child(label))
                .child(
                    div()
                        .debug_selector(|| name.to_owned())
                        .rounded(px(5.))
                        .border_1()
                        .border_color(rgb(BORDER))
                        .bg(rgb(PANEL))
                        .child(
                            Input::new(input)
                                .appearance(false)
                                .bordered(false)
                                .focus_bordered(false)
                                .h(px(26.))
                                .font_family(MONO)
                                .text_size(px(12.5))
                                .aria_label(name),
                        ),
                )
        };
        let action = |label: &'static str| {
            line()
                .id("webhooks")
                .debug_selector(|| label.to_owned())
                .h(px(28.))
                .justify_center()
                .rounded(px(5.))
                .bg(rgb(RAISED))
                .text_color(rgb(TEXT))
                .child(label)
        };
        let clickable =
            |button: Stateful<Div>| button.cursor_pointer().hover(|s| s.bg(rgb(BORDER)));
        let section = column().flex_shrink_0().px(px(8.)).pb(px(6.)).gap(px(7.));
        match &hooks.state {
            State::Off(problem) => section
                .child(field("Webhook port", "Port", &hooks.port))
                .child(field(
                    "Webhook destination",
                    "Forward to (optional)",
                    &hooks.target,
                ))
                .children(problem.clone().map(|problem| {
                    div()
                        .debug_selector(|| "Webhook problem".to_owned())
                        .text_color(rgb(CORAL))
                        .child(problem)
                }))
                .child(
                    clickable(action("Receive webhooks"))
                        .on_click(cx.listener(|this, _, _, cx| this.start_webhooks(cx))),
                ),
            State::Pending(label) => section.child(action(label).text_color(rgb(MUTED))),
            State::On(Receiving { port, target }) => section
                .child(
                    line()
                        .gap(px(8.))
                        .child(div().size(px(7.)).rounded_full().bg(rgb(GREEN)))
                        .child(
                            div()
                                .font_family(MONO)
                                .text_size(px(12.5))
                                .child(format!("http://localhost:{port}")),
                        ),
                )
                .child(div().text_color(rgb(MUTED)).child(match target {
                    Some(target) => format!("Forwarding to {target}"),
                    None => "Captured and answered with 200.".to_owned(),
                }))
                .child(clickable(action("Stop receiving")).on_click(cx.listener(
                    |this, _, _, cx| this.request_webhooks(Action::Stop, "Stopping…", cx),
                ))),
        }
    }
}
