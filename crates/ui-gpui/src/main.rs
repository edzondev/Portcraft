//! Portcraft Studio. Con `--fixture` muestra tráfico simulado y no arranca el proxy.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod capture;
mod fixture;
mod https;
mod proxy;
mod replay;
mod shell;
mod studio;
#[cfg(test)]
mod tests;
mod traffic;
mod webhooks;

use gpui::{
    App, AppContext, Bounds, TaskExt, TitlebarOptions, WindowBounds, WindowOptions, px, size,
};
use gpui_component::{Root, Theme, ThemeMode};
use proxy_core::CaptureConfig;
use studio::Studio;

fn main() {
    #[cfg(windows)]
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--watch-parent")) {
        if let Err(error) = watchdog::watch_parent(&std::env::args().nth(2).unwrap_or_default()) {
            eprintln!("System proxy watchdog: {error}");
        }
        return;
    }
    let fixture = std::env::args_os().any(|arg| arg == "--fixture");
    #[cfg(windows)]
    let warning = if !fixture && let Err(error) = watchdog::recover() {
        Some(format!(
            "Could not restore the Windows system proxy: {error}"
        ))
    } else {
        None
    };
    #[cfg(not(windows))]
    let warning = None;
    gpui_platform::application().run(move |cx: &mut App| {
        gpui_component::init(cx);
        cx.set_text_rendering_mode(gpui::TextRenderingMode::Grayscale);
        Theme::change(ThemeMode::Dark, None, cx);
        Theme::update(cx, |theme| {
            let style = &mut std::sync::Arc::make_mut(&mut theme.highlight_theme).style;
            style.editor_gutter_background = Some(gpui::rgb(0x16171a).into());
            style.editor_active_line = Some(gpui::transparent_black());
        });
        cx.on_window_closed(|cx, _| {
            if cx.windows().is_empty() {
                cx.quit();
            }
        })
        .detach();

        let startup = (!fixture).then(|| {
            let (config, setup) = (CaptureConfig::default(), https::Setup::default());
            let (thread, startup) = proxy::start(proxy::ADDRESS, config, setup);
            let mut thread = Some(thread);
            cx.on_app_quit(move |_| {
                let done = thread.take().map(proxy::ProxyThread::stop);
                async move {
                    if let Some(done) = done
                        && let Err(error) = done.await
                    {
                        eprintln!("Proxy shutdown: {error}");
                    }
                }
            })
            .detach();
            startup
        });

        let mut initial = size(px(1440.), px(900.));
        if let Some(display) = cx.primary_display() {
            let available = display.visible_bounds().size;
            initial.width = initial.width.min(available.width - px(40.));
            initial.height = initial.height.min(available.height - px(48.));
        }
        let options = WindowOptions {
            titlebar: Some(TitlebarOptions {
                title: Some("Portcraft".into()),
                appears_transparent: cfg!(windows),
                ..Default::default()
            }),
            window_bounds: Some(WindowBounds::Windowed(Bounds::centered(None, initial, cx))),
            window_min_size: Some(size(px(920.), px(510.))),
            ..Default::default()
        };
        cx.open_window(options, move |window, cx| {
            let shell = cx.new(|cx| Studio::new(startup, warning, window, cx));
            cx.new(|cx| Root::new(shell, window, cx))
        })
        .detach_and_log_err(cx);
    });
}
