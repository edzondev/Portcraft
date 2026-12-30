//! Mensajes de un WebSocket o eventos SSE, según llegan.
use super::*;
use crate::traffic::{Direction, MessageKind, StreamMessage, StreamMessages, decode};
use gpui::uniform_list;
use gpui_component::scroll::Scrollbar;
use std::{borrow::Cow, collections::VecDeque, ops::Range, time::SystemTime};

/// Bytes que se leen de cada mensaje para su fila.
const PREVIEW: usize = 256;

/// Los mensajes ya pedidos que la captura todavía conserva.
#[derive(Default)]
struct Log {
    /// Los que ha descartado la captura, que son siempre los más antiguos.
    dropped: u64,
    messages: VecDeque<StreamMessage>,
}

impl Log {
    /// Cuántos ha habido. También es la posición del primero que falta por pedir.
    fn total(&self) -> u64 {
        self.dropped + self.messages.len() as u64
    }

    /// El mensaje con esa posición en el stream y su fila, que cambia al quitar los anteriores.
    fn find(&self, index: u64) -> Option<(usize, &StreamMessage)> {
        let row = usize::try_from(index.checked_sub(self.dropped)?).ok()?;
        Some((row, self.messages.get(row)?))
    }

    /// Añade los nuevos y quita los que la captura ya no tiene. Devuelve cuántos ha quitado.
    fn extend(&mut self, new: StreamMessages) -> usize {
        let before = self.messages.len();
        while self
            .messages
            .pop_front_if(|message| message.index < new.dropped)
            .is_some()
        {}
        let removed = before - self.messages.len();
        self.dropped = new.dropped;
        self.messages.extend(new.messages);
        removed
    }
}

fn label(kind: &MessageKind) -> Cow<'_, str> {
    match kind {
        MessageKind::Text => "Text".into(),
        MessageKind::Binary => "Binary".into(),
        MessageKind::Ping => "Ping".into(),
        MessageKind::Pong => "Pong".into(),
        MessageKind::Close(None) => "Close".into(),
        MessageKind::Close(Some(code)) => format!("Close {code}").into(),
        // El tipo que da el navegador a un evento sin nombre.
        MessageKind::Event { name, .. } => name.as_deref().unwrap_or("message").into(),
    }
}

/// Principio del contenido, en una sola línea.
fn preview(message: &StreamMessage) -> String {
    let start = &message.data[..message.data.len().min(PREVIEW)];
    match decode(start, (start.len() as u64) < message.size) {
        Some(text) => text.split_whitespace().collect::<Vec<_>>().join(" "),
        None => "Binary content".to_owned(),
    }
}

/// Mensaje cuyo contenido se muestra debajo de la lista.
struct Open {
    index: u64,
    title: String,
    info: String,
    text: Entity<EditorState>,
}

pub(in crate::studio) struct Messages {
    /// Fila a la que pertenecen.
    pub id: u64,
    started_at: SystemTime,
    log: Log,
    open: Option<Open>,
    scroll: UniformListScrollHandle,
    /// Falta si no se están pidiendo.
    loading: Option<Task<()>>,
}

impl Messages {
    pub fn new(row: &UiExchangeSummary) -> Self {
        Self {
            id: row.id,
            started_at: row.started_at,
            log: Log::default(),
            open: None,
            scroll: UniformListScrollHandle::new(),
            loading: None,
        }
    }

    pub fn total(&self) -> u64 {
        self.log.total()
    }

    /// Pide en segundo plano los mensajes que faltan. Si todavía no ha llegado lo anterior no hace
    /// nada: los pedirá la próxima llamada.
    pub fn refresh(
        &mut self,
        source: &dyn TrafficSource,
        row: &UiExchangeSummary,
        cx: &mut Context<Self>,
    ) {
        if self.loading.is_some() {
            return;
        }
        let live = row.in_progress();
        let new = cx.background_spawn(source.stream_messages(row, self.log.total()));
        self.loading = Some(cx.spawn(async move |view, cx| {
            let new = new.await;
            // Solo falla si ya no se muestra este stream.
            let _ = view.update(cx, |view, cx| {
                view.loading = None;
                if let Some(new) = new {
                    view.add(new, live, cx);
                }
            });
        }));
    }

    fn add(&mut self, new: StreamMessages, live: bool, cx: &mut Context<Self>) {
        if new.messages.is_empty() && new.dropped == self.log.dropped {
            return;
        }
        // Un stream que ya había terminado se empieza a leer por el principio.
        let follow = at_end(&self.scroll) && (live || self.log.total() > 0);
        let removed = self.log.extend(new);
        if follow {
            self.scroll.scroll_to_bottom();
        } else {
            shift(&self.scroll, table::ROW_HEIGHT * removed as f32);
        }
        cx.notify();
    }

    /// Abre un mensaje, o lo cierra si ya lo estaba.
    fn toggle(&mut self, index: u64, window: &mut Window, cx: &mut Context<Self>) {
        cx.notify();
        if self.open.take_if(|open| open.index == index).is_some() {
            return;
        }
        let Some((row, message)) = self.log.find(index) else {
            return;
        };
        let start = &message.data[..message.data.len().min(BODY_LIMIT)];
        let size = usize::try_from(message.size).unwrap_or(usize::MAX);
        let body = UiBody::new(start, size, message.is_truncated());
        let title = match &message.kind {
            kind @ MessageKind::Event { id: Some(id), .. } => format!("{} · id {id}", label(kind)),
            kind => label(kind).into_owned(),
        };
        let info = body_info(&body, false);
        let text = editor(body.text, true, window, cx);
        // Suelen venir en una sola línea.
        text.update(cx, |text, cx| text.set_soft_wrap(true, window, cx));
        self.open = Some(Open {
            index,
            title,
            info,
            text,
        });
        // El contenido ocupa parte de la lista y podría tapar la fila.
        self.scroll.scroll_to_item(row, ScrollStrategy::Nearest);
    }

    fn row(&self, message: &StreamMessage, cx: &Context<Self>) -> impl IntoElement {
        let index = message.index;
        let open = self.open.as_ref().is_some_and(|open| open.index == index);
        let (arrow, color) = match message.direction {
            Direction::Sent => ("↑", BLUE),
            Direction::Received => ("↓", GREEN),
        };
        // El reloj del sistema puede haber retrocedido.
        let after = message
            .at
            .duration_since(self.started_at)
            .unwrap_or_default();
        let size = usize::try_from(message.size).unwrap_or(usize::MAX);
        line()
            .id(("message", index))
            .w_full()
            .h(table::ROW_HEIGHT)
            .px(px(14.))
            .gap(px(10.))
            .cursor_pointer()
            .whitespace_nowrap()
            .overflow_hidden()
            .font_family(MONO)
            .font_weight(gpui::FontWeight(350.))
            .text_size(px(12.5))
            .text_color(rgb(MUTED))
            .when(open, |s| s.bg(rgb(SELECTED)))
            .when(!open, |s| s.hover(|s| s.bg(rgb(RAISED))))
            .child(div().text_color(rgb(color)).child(arrow))
            .child(
                table::cell(76.)
                    .text_color(rgb(DIM))
                    .child(format!("{:.3} s", after.as_secs_f64())),
            )
            .child(table::cell(76.).child(label(&message.kind).into_owned()))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .text_color(rgb(TEXT))
                    .child(preview(message)),
            )
            .child(
                div()
                    .flex_shrink_0()
                    .text_color(rgb(DIM))
                    .child(table::size_label(size)),
            )
            .on_click(cx.listener(move |this, _, window, cx| this.toggle(index, window, cx)))
    }
}

impl Render for Messages {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let list = uniform_list(
            "messages",
            self.log.messages.len(),
            cx.processor(|this, range: Range<usize>, _, cx| {
                range
                    .filter_map(|row| this.log.messages.get(row))
                    .map(|message| this.row(message, cx).into_any_element())
                    .collect()
            }),
        )
        .size_full()
        .track_scroll(&self.scroll);
        let dropped = self.log.dropped;
        column()
            .size_full()
            .when(dropped > 0, |view| {
                view.child(
                    line()
                        .h(px(25.))
                        .px(px(14.))
                        .text_size(px(13.))
                        .text_color(rgb(AMBER))
                        .child(format!("{dropped} earlier discarded to save memory")),
                )
            })
            .child(
                div()
                    .relative()
                    .flex_1()
                    .min_h_0()
                    .overflow_hidden()
                    .child(list)
                    .child(Scrollbar::vertical(&self.scroll)),
            )
            .children(self.open.as_ref().map(|open| {
                column()
                    .h(relative(0.45))
                    .flex_shrink_0()
                    .border_t_1()
                    .border_color(rgb(BORDER))
                    .child(caption(open.title.clone(), open.info.clone()).mt(px(5.)))
                    .child(code(&open.text, "Message"))
            }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(index: u64, data: &[u8]) -> StreamMessage {
        StreamMessage {
            index,
            at: SystemTime::UNIX_EPOCH,
            direction: Direction::Received,
            kind: MessageKind::Text,
            size: data.len() as u64,
            data: data.to_vec().into(),
        }
    }

    fn batch(dropped: u64, range: Range<u64>) -> StreamMessages {
        StreamMessages {
            dropped,
            messages: range.map(|index| message(index, b"x")).collect(),
        }
    }

    #[test]
    fn the_log_keeps_the_same_messages_as_the_capture() {
        let mut log = Log::default();
        let indexes = |log: &Log| {
            log.messages
                .iter()
                .map(|message| message.index)
                .collect::<Vec<_>>()
        };
        assert_eq!(log.extend(batch(0, 0..3)), 0);
        assert_eq!((log.total(), indexes(&log)), (3, vec![0, 1, 2]));
        assert_eq!(log.extend(batch(2, 3..5)), 2);
        assert_eq!((log.total(), indexes(&log)), (5, vec![2, 3, 4]));
        for (index, row) in [(1, None), (2, Some(0)), (4, Some(2)), (5, None)] {
            assert_eq!(log.find(index).map(|(row, _)| row), row);
        }
        // Con mucho tráfico, algunos se descartan antes de llegar a pedirlos.
        assert_eq!(log.extend(batch(9, 9..11)), 3);
        assert_eq!((log.total(), indexes(&log)), (11, vec![9, 10]));
        // La captura vació el stream para hacer sitio a otros.
        assert_eq!(log.extend(batch(11, 0..0)), 2);
        assert_eq!((log.total(), indexes(&log)), (11, Vec::new()));
    }

    #[test]
    fn a_row_shows_the_start_of_the_message_in_one_line() {
        assert_eq!(
            preview(&message(0, b"{\r\n  \"a\": 1,\n\t\"b\": 2\n}")),
            "{ \"a\": 1, \"b\": 2 }"
        );
        assert_eq!(preview(&message(0, b"\x00\x01")), "Binary content");
        assert_eq!(preview(&message(0, b"")), "");
        // El corte cae en mitad de la última letra.
        let long = "x".repeat(PREVIEW - 1) + "ñññ";
        assert_eq!(preview(&message(0, long.as_bytes())), long[..PREVIEW - 1]);
    }

    #[test]
    fn labels_name_every_kind() {
        let event = |name: Option<&str>| MessageKind::Event {
            name: name.map(Into::into),
            id: None,
        };
        for (kind, expected) in [
            (MessageKind::Text, "Text"),
            (MessageKind::Close(None), "Close"),
            (MessageKind::Close(Some(1000)), "Close 1000"),
            (event(None), "message"),
            (event(Some("delta")), "delta"),
        ] {
            assert_eq!(label(&kind), expected);
        }
    }
}
