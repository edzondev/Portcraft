//! Separa los eventos de un `text/event-stream` mientras pasa por el proxy.
//!
//! Interpreta las líneas como un navegador (HTML §9.2.6), para que la captura enseñe los mismos
//! eventos que recibe la página.

use std::{mem, slice};

use super::{messages::MessageKind, redact::Masker};

/// Lo que se guarda del nombre y del id de un evento, como mucho.
const MAX_FIELD: usize = 1024;

/// Cabe `data`, el campo más largo que se reconoce junto con `event`, y la marca BOM que puede
/// llevar delante el primero.
const MAX_FIELD_NAME: usize = 16;

const BOM: &[u8] = b"\xef\xbb\xbf";

pub(super) struct Event {
    pub(super) kind: MessageKind,
    /// Principio del contenido, con los secretos tapados.
    pub(super) data: Vec<u8>,
    /// Bytes del contenido entero.
    pub(super) size: u64,
}

/// Lee un stream que llega a trozos. Solo acumula el evento en curso, y como mucho hasta `limit`.
#[derive(Debug)]
pub(super) struct EventParser {
    limit: usize,
    /// Falta si no hay que tapar nada.
    masker: Option<Masker>,
    line: Line,
    /// Un CR ya terminó la línea: si lo sigue un LF, es del mismo salto.
    after_cr: bool,
    first_line: bool,
    /// Nombre del campo de la línea que se está leyendo.
    field: Vec<u8>,
    name: Vec<u8>,
    id: Vec<u8>,
    data: Vec<u8>,
    /// Bytes de contenido del evento en curso. Falta si aún no tiene ninguna línea `data`, y
    /// entonces no es un evento.
    size: Option<u64>,
}

/// Por dónde va la línea en curso.
#[derive(Clone, Copy, Debug)]
enum Line {
    Field,
    /// Tras los dos puntos. Un espacio aquí no es parte del valor.
    Colon(Field),
    Value(Field),
}

#[derive(Clone, Copy, Debug)]
enum Field {
    Name,
    Id,
    Data,
    /// Un comentario, `retry` o un campo desconocido.
    Ignored,
}

impl EventParser {
    pub(super) fn new(limit: usize, masker: Option<Masker>) -> Self {
        Self {
            limit,
            masker,
            line: Line::Field,
            after_cr: false,
            first_line: true,
            field: Vec::new(),
            name: Vec::new(),
            id: Vec::new(),
            data: Vec::new(),
            size: None,
        }
    }

    /// Avisa de cada evento que se completa y tapa en `chunk` los secretos de su contenido.
    pub(super) fn feed(&mut self, chunk: &mut [u8], mut completed: impl FnMut(Event)) {
        for byte in chunk {
            let after_cr = mem::replace(&mut self.after_cr, *byte == b'\r');
            match *byte {
                b'\n' if after_cr => {}
                b'\r' | b'\n' => {
                    if let Some(event) = self.end_line() {
                        completed(event);
                    }
                }
                _ => self.push(byte),
            }
        }
    }

    fn push(&mut self, byte: &mut u8) {
        let field = match self.line {
            Line::Field if *byte == b':' => {
                self.line = Line::Colon(self.start_value());
                return;
            }
            Line::Field => return append(&mut self.field, *byte, MAX_FIELD_NAME),
            Line::Colon(field) if *byte == b' ' => {
                self.line = Line::Value(field);
                return;
            }
            Line::Colon(field) | Line::Value(field) => field,
        };
        self.line = Line::Value(field);
        let max_field = MAX_FIELD.min(self.limit);
        match field {
            Field::Name => append(&mut self.name, *byte, max_field),
            Field::Id => append(&mut self.id, *byte, max_field),
            Field::Data => {
                if let Some(masker) = &mut self.masker {
                    masker.mask(slice::from_mut(byte));
                }
                self.push_data(*byte);
            }
            Field::Ignored => {}
        }
    }

    fn push_data(&mut self, byte: u8) {
        self.size = Some(self.size.unwrap_or_default().saturating_add(1));
        append(&mut self.data, byte, self.limit);
    }

    /// Reconoce el campo cuyo nombre acaba de terminar y prepara el sitio de su valor.
    fn start_value(&mut self) -> Field {
        let mut name = self.field.as_slice();
        if self.first_line {
            name = name.strip_prefix(BOM).unwrap_or(name);
        }
        match name {
            // Si un campo se repite, cuenta el último.
            b"event" => {
                self.name.clear();
                Field::Name
            }
            b"id" => {
                self.id.clear();
                Field::Id
            }
            b"data" => {
                // Las líneas `data` de un evento se unen con un salto.
                if self.size.is_some() {
                    self.push_data(b'\n');
                    if let Some(masker) = &mut self.masker {
                        masker.next_line();
                    }
                }
                self.size = Some(self.size.unwrap_or_default());
                Field::Data
            }
            _ => Field::Ignored,
        }
    }

    fn end_line(&mut self) -> Option<Event> {
        let event = match self.line {
            Line::Field if self.field.is_empty() => self.end_event(),
            Line::Field => {
                // Una línea sin dos puntos es un campo con el valor vacío.
                self.start_value();
                None
            }
            Line::Colon(_) | Line::Value(_) => None,
        };
        self.line = Line::Field;
        self.first_line = false;
        self.field.clear();
        event
    }

    fn end_event(&mut self) -> Option<Event> {
        let kind = MessageKind::Event {
            name: text(&mem::take(&mut self.name)),
            // Un id con un byte nulo no vale.
            id: text(&mem::take(&mut self.id)).filter(|id| !id.contains('\0')),
        };
        let data = mem::take(&mut self.data);
        if let Some(masker) = &mut self.masker {
            *masker = Masker::json_text();
        }
        let size = self.size.take()?;
        Some(Event { kind, data, size })
    }
}

fn append(buffer: &mut Vec<u8>, byte: u8, limit: usize) {
    if buffer.len() < limit {
        buffer.push(byte);
    }
}

fn text(bytes: &[u8]) -> Option<String> {
    (!bytes.is_empty()).then(|| String::from_utf8_lossy(bytes).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    type Seen = (Option<String>, Option<String>, String, u64);

    /// Los eventos de `stream` y el texto que queda para la copia del cuerpo. Se lee de una vez y
    /// byte a byte, porque la red puede cortarlo en cualquier punto.
    fn parse(stream: &[u8], limit: usize, mask: bool) -> (Vec<Seen>, String) {
        let parse = |size: usize| {
            let mut parser = EventParser::new(limit, mask.then(Masker::json_text));
            let mut copy = stream.to_vec();
            let mut events = Vec::new();
            for chunk in copy.chunks_mut(size) {
                parser.feed(chunk, |event| {
                    let MessageKind::Event { name, id } = event.kind else {
                        panic!("{:?}", event.kind);
                    };
                    let data = String::from_utf8_lossy(&event.data).into_owned();
                    events.push((name, id, data, event.size));
                });
            }
            (events, String::from_utf8_lossy(&copy).into_owned())
        };
        let whole = parse(stream.len().max(1));
        assert_eq!(whole, parse(1));
        whole
    }

    /// Contenido de cada evento de `stream`.
    fn data(stream: &str) -> Vec<String> {
        let (events, copy) = parse(stream.as_bytes(), usize::MAX, false);
        assert_eq!(copy, stream);
        events.into_iter().map(|(_, _, data, _)| data).collect()
    }

    /// Los ejemplos del estándar y los casos en los que es fácil apartarse de él.
    #[test]
    fn lines_are_read_like_a_browser_does() {
        for (stream, expected) in [
            ("data: YHOO\ndata: +2\ndata: 10\n\n", &["YHOO\n+2\n10"][..]),
            (
                ": test stream\n\ndata: first event\nid: 1\n\ndata:second event\nid\n\ndata:  third\n\n",
                &["first event", "second event", " third"],
            ),
            // El último bloque no termina en una línea vacía: el navegador lo descarta.
            ("data\n\ndata\ndata\n\ndata:", &["", "\n"]),
            ("data:test\n\ndata: test\n\n", &["test", "test"]),
            (
                "data: a\r\ndata: b\r\n\r\ndata: c\r\rdata: d\n\n",
                &["a\nb", "c", "d"],
            ),
            ("\u{feff}data: a\n\n\u{feff}data: b\n\n", &["a"]),
            ("event: ping\n\nretry: 5\n\n\n\n", &[]),
            ("Data: a\n\ndatax: b\n\n data: c\n\ndata : d\n\n", &[]),
            ("data: a:b: c\n\n", &["a:b: c"]),
            ("data:\n\n", &[""]),
        ] {
            assert_eq!(data(stream), expected, "{stream:?}");
        }
    }

    #[test]
    fn names_and_ids_belong_to_their_event() {
        let stream = b"event: a\nevent: b\nid: 1\ndata: x\n\ndata: y\n\nevent: c\n\ndata: z\n\n\
            id: 2\0\ndata: w\n\nevent:\nid:\ndata: v\n\n";
        let (events, _) = parse(stream, usize::MAX, false);
        let fields: Vec<_> = events
            .iter()
            .map(|(name, id, data, _)| (name.as_deref(), id.as_deref(), &**data))
            .collect();
        assert_eq!(
            fields,
            [
                (Some("b"), Some("1"), "x"),
                (None, None, "y"),
                (None, None, "z"),
                (None, None, "w"),
                (None, None, "v"),
            ]
        );
    }

    /// Nada de lo que envíe el origen puede hacer que se acumule más de lo previsto.
    #[test]
    fn long_fields_are_cut_and_counted() {
        let long = "x".repeat(MAX_FIELD * 2);
        let stream = format!("{long}: a\nevent: {long}\nid: {long}\ndata: {long}\ndata: b\n\n");
        let (events, _) = parse(stream.as_bytes(), MAX_FIELD + 1, false);
        let [(name, id, data, size)] = &events[..] else {
            panic!("{events:?}");
        };
        assert_eq!(name.as_deref(), Some(&long[..MAX_FIELD]));
        assert_eq!(id, name);
        assert_eq!(*data, long[..=MAX_FIELD]);
        assert_eq!(*size, long.len() as u64 + 2);

        // Sin permiso para guardar contenido solo quedan los tamaños.
        let (events, _) = parse(b"event: a\nid: 1\ndata: b\n\n", 0, false);
        assert_eq!(events, [(None, None, String::new(), 1)]);
    }

    #[test]
    fn secrets_are_masked_in_the_event_and_in_the_copy() {
        for (stream, masked, expected) in [
            (
                "data: {\"token\":\"abc\"}\n\n",
                "data: {\"token\":\"***\"}\n\n",
                "{\"token\":\"***\"}",
            ),
            // El nombre y el valor pueden ir en líneas distintas.
            (
                "data: {\"token\":\ndata: \"abc\"}\n\n",
                "data: {\"token\":\ndata: \"***\"}\n\n",
                "{\"token\":\n\"***\"}",
            ),
            // Unas comillas sin cerrar no pueden esconder lo que viene detrás.
            (
                "data: \"hola\ndata: {\"token\":\"abc\"}\n\n",
                "data: \"hola\ndata: {\"token\":\"***\"}\n\n",
                "\"hola\n{\"token\":\"***\"}",
            ),
            // Solo cuenta el contenido: el resto no es JSON.
            (
                "event: \"token\":\"a\"\ndata: 1\n\n",
                "event: \"token\":\"a\"\ndata: 1\n\n",
                "1",
            ),
        ] {
            let (events, copy) = parse(stream.as_bytes(), usize::MAX, true);
            assert_eq!(copy, masked);
            assert_eq!(events[0].2, expected);
        }

        // Un evento cortado no puede tapar ni destapar el siguiente.
        let (events, _) = parse(
            b"data: {\"token\":\"abc\n\ndata: abc\n\ndata: {\"a\n\ndata: {\"token\":\"abc\"}\n\n",
            usize::MAX,
            true,
        );
        let data: Vec<_> = events.iter().map(|event| event.2.as_str()).collect();
        assert_eq!(
            data,
            ["{\"token\":\"***", "abc", "{\"a", "{\"token\":\"***\"}"]
        );
    }
}
