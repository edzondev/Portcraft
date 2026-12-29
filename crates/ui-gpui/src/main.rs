//! Portcraft Studio. Con `--fixture` muestra tráfico simulado y no arranca el proxy.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod capture;
mod fixture;
mod proxy;
mod studio;
#[cfg(test)]
mod tests;
mod traffic;

use gpui::{
    App, AppContext, Bounds, TaskExt, TitlebarOptions, WindowBounds, WindowOptions, px, size,
};
use gpui_component::{Root, Theme, ThemeMode};
use proxy_core::CaptureConfig;
use studio::Studio;

fn main() {
    let fixture = std::env::args_os().any(|arg| arg == "--fixture");
    gpui_platform::application().run(move |cx: &mut App| {
        gpui_component::init(cx);
        Theme::change(ThemeMode::Dark, None, cx);
        cx.on_window_closed(|cx, _| {
            if cx.windows().is_empty() {
                cx.quit();
            }
        })
        .detach();

        let startup = (!fixture).then(|| {
            let (thread, startup) = proxy::start(proxy::ADDRESS, CaptureConfig::default());
            let mut thread = Some(thread);
            cx.on_app_quit(move |_| {
                let thread = thread.take();
                async move {
                    if let Some(thread) = thread {
                        thread.stop().await;
                    }
                }
            })
            .detach();
            startup
        });

        let options = WindowOptions {
            titlebar: Some(TitlebarOptions {
                title: Some("Portcraft".into()),
                appears_transparent: cfg!(windows),
                ..Default::default()
            }),
            window_bounds: Some(WindowBounds::Windowed(Bounds::centered(
                None,
                size(px(1250.), px(780.)),
                cx,
            ))),
            window_min_size: Some(size(px(920.), px(510.))),
            ..Default::default()
        };
        cx.open_window(options, move |window, cx| {
            let shell = cx.new(|cx| Studio::new(startup, window, cx));
            cx.new(|cx| Root::new(shell, window, cx))
        })
        .detach_and_log_err(cx);
    });
}
