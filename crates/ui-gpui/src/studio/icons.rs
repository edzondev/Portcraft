use gpui::{Div, IntoElement, ParentElement, Styled, div, px, svg};

// Trazo uniforme para evitar depender de los glifos privados de una fuente.
macro_rules! icon {
    ($path:literal) => {
        concat!(r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" width="24" height="24" fill="none" stroke="black" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d=""#, $path, r#""/></svg>"#)
    };
}

pub(super) fn glyph(icon: &'static str) -> Div {
    let data = match icon {
        "routes" => icon!("M2 8h6l8 8h6M2 16h6l8-8h6"),
        "panel" => icon!("M5 5h14q2 0 2 2v10q0 2-2 2H5q-2 0-2-2V7q0-2 2-2M15 5v14"),
        "trash" => icon!("M4 6h16M9 6V3h6v3M6 6l1 15h10l1-15"),
        "pause" => icon!("M8 6v12M16 6v12"),
        "play" => icon!("M6 4l13 8-13 8z"),
        "search" => icon!("M16 10a6 6 0 1 1-12 0 6 6 0 1 1 12 0M15 15l5 5"),
        "shell" => icon!("M4 4h16q2 0 2 2v12q0 2-2 2H4q-2 0-2-2V6q0-2 2-2M6 9l3 3-3 3M12 15h5"),
        "globe" => icon!("M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0M3 12h18M12 3q-8 9 0 18 8-9 0-18"),
        "app" => icon!("M6 4h12q3 0 3 3v10q0 3-3 3H6q-3 0-3-3V7q0-3 3-3M3 9h18"),
        "hook" => icon!(
            "M15 6a3 3 0 1 1-6 0 3 3 0 1 1 6 0M8 17a3 3 0 1 1-6 0 3 3 0 1 1 6 0M22 17a3 3 0 1 1-6 0 3 3 0 1 1 6 0M7 14l3-5m4 0 3 5m-9 3h8"
        ),
        "copy" => icon!(
            "M11 9h8q2 0 2 2v8q0 2-2 2h-8q-2 0-2-2v-8q0-2 2-2M6 15H5q-2 0-2-2V5q0-2 2-2h8q2 0 2 2v1"
        ),
        "filter" => icon!("M3 6h18M7 12h10M10 18h4"),
        "plug" => icon!("M6 8h12v4a6 6 0 0 1-12 0zM9 8V3M15 8V3M12 18v4"),
        "lock" => icon!("M6 11h12v9H6zM8 11V8a4 4 0 0 1 8 0v3"),
        "down" => icon!("M12 3v15M6 12l6 6 6-6M5 21h14"),
        "compare" => icon!("M3 8h17l-4-4M21 16H4l4 4"),
        "replay" => icon!("M21 12a9 9 0 1 1-9-9c2.5 0 4.9 1 6.7 2.7L21 8M21 3v5h-5"),
        "stop" => icon!("M6 6h12v12H6z"),
        "edit" => icon!("M4 20h4L20 8l-4-4L4 16zM13 7l4 4"),
        "close" => icon!("M6 6l12 12M18 6L6 18"),
        _ => {
            return div()
                .font_family("Segoe MDL2 Assets")
                .text_size(px(10.))
                .child(icon);
        }
    };
    let color = match icon {
        "shell" => super::BASE,
        "routes" | "copy" | "compare" => super::TEXT,
        "globe" | "app" | "hook" => super::DIM,
        _ => super::MUTED,
    };
    div()
        .flex()
        .items_center()
        .justify_center()
        .size(px(15.))
        .flex_shrink_0()
        .child(
            svg()
                .data(data.as_bytes())
                .text_color(gpui::rgb(color))
                .size_full()
                .into_any_element(),
        )
}
