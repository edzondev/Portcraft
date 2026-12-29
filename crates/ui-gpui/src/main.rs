//! Portcraft Studio. Ejecutar con --fixture para simular una captura en release.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod fixture;
mod studio;
#[cfg(test)]
mod tests;
mod traffic;

use gpui::{
    App, AppContext, Bounds, TaskExt, TitlebarOptions, WindowBounds, WindowOptions, px, size,
};
use gpui_component::{Root, Theme, ThemeMode};
use studio::Studio;

fn main() {
    let fixture = cfg!(debug_assertions) || std::env::args_os().any(|arg| arg == "--fixture");
    gpui_platform::application().run(move |cx: &mut App| {
        gpui_component::init(cx);
        Theme::change(ThemeMode::Dark, None, cx);
        cx.on_window_closed(|cx, _| {
            if cx.windows().is_empty() {
                cx.quit();
            }
        })
        .detach();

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
            let source = fixture
                .then(|| Box::<fixture::Fixture>::default() as Box<dyn traffic::TrafficSource>);
            let shell = cx.new(|cx| Studio::new(source, window, cx));
            cx.new(|cx| Root::new(shell, window, cx))
        })
        .detach_and_log_err(cx);
    });
}
