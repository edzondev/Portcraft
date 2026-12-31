//! Diferencias entre dos intercambios. Puede tardar segundos: no se calcula en el hilo de la interfaz.
use std::{fmt::Write, iter, time::Duration};

use gpui_component::diff::DiffFile;
use similar::{DiffOp, TextDiff};

use super::table::size_label;
use crate::traffic::{Content, ExchangeState, StreamKind, UiExchangeSummary, is_binary};

/// Líneas de los dos lados que el visor puede tener en una sección sin que la interfaz se resienta.
const MAX_LINES: usize = 400_000;
/// Si no caben todas, líneas iguales que se enseñan antes y después de cada cambio.
const CONTEXT: usize = 3;
/// Líneas de los dos lados que se comparan. Dos JSON tan grandes como permite la captura no llegan.
const MAX_COMPARED: usize = 4_000_000;
/// Bytes de los dos lados de un JSON con cada valor en su línea. También caben los de dos tan
/// grandes como permite la captura, salvo que casi todo sea sangrado.
const MAX_FORMATTED: usize = 128 * 1024 * 1024;
/// Bytes de la línea más larga que se enseña entera.
const MAX_LINE: usize = 1000;
/// Al agotarse, lo que falte por alinear sale como quitado y añadido.
const DEADLINE: Duration = Duration::from_secs(2);

const SAME: &str = "No differences. Values hidden by the capture are not compared.";
const SAME_TEXT: &str =
    "Same text: only the spacing is different. Values hidden by the capture are not compared.";
const LOOK_THE_SAME: &str =
    "These look the same but have different bytes: some of them are not UTF-8 text.";
const LOST_BYTES: &str = "These look the same, but some bytes are not UTF-8 text and the capture does \
    not keep them: they may be different.";
const BINARY: &str =
    "These are different. Binary or compressed content cannot be compared line by line.";
const TOO_LARGE: &str = "These are different, but too large to compare line by line.";
const INCOMPLETE: &str = "The capture does not have the whole body: it is still being sent, it was cut \
    short, there was no room for it, or it could not hide the secrets it may contain.";

/// Un intercambio con todo lo que tiene la captura de él.
pub(super) struct Exchange {
    pub row: UiExchangeSummary,
    /// La petición y la respuesta.
    pub content: [Content; 2],
}

/// Una parte de los dos intercambios.
pub(super) struct Section {
    /// También tiene las líneas que no cambian, para poder desplegarlas, salvo que sean demasiadas.
    /// Ninguna si hay un aviso.
    pub file: DiffFile,
    /// Por qué no hay líneas que enseñar.
    pub notice: Option<String>,
    /// Tamaño de cada lado y cómo se ha comparado.
    pub info: String,
}

impl Section {
    fn notice(name: &str, info: String, notice: impl Into<String>) -> Self {
        // El visor enseña el aviso en el sitio de un archivo sin líneas.
        let file = DiffFile::parse(&format!("--- {name}\n+++ {name}\n"));
        Self {
            file: file
                .expect("los nombres de las secciones son válidos")
                .remove(0),
            notice: Some(notice.into()),
            info,
        }
    }

    /// `same` es el aviso si no cambia ninguna línea.
    fn lines(
        name: &str,
        info: String,
        language: &'static str,
        sides: [&str; 2],
        same: &str,
    ) -> Self {
        let mut room = MAX_COMPARED + 1;
        let [left, right] = sides.map(|text| {
            let lines: Vec<_> = lines(text).take(room).collect();
            room -= lines.len();
            lines
        });
        if room == 0 {
            return Self::notice(name, info, TOO_LARGE);
        }
        let total = left.len() + right.len();
        let diff = TextDiff::configure()
            .timeout(DEADLINE)
            .diff_slices(&left, &right);
        let whole = total <= MAX_LINES;
        let hunks = diff.grouped_ops(if whole { MAX_LINES } else { CONTEXT });
        if hunks.is_empty() {
            return Self::notice(name, info, same);
        }
        let size = |op: &DiffOp| op.old_range().len() + op.new_range().len();
        if hunks.iter().flatten().map(size).sum::<usize>() > MAX_LINES {
            return Self::notice(name, info, TOO_LARGE);
        }
        let mut patch = format!("--- {name}\n+++ {name}\n");
        for hunk in &hunks {
            write_hunk(&mut patch, hunk, [&left, &right]);
        }
        let file = match DiffFile::parse(&patch) {
            Ok(mut files) => files.remove(0),
            Err(error) => {
                return Self::notice(name, info, format!("This cannot be compared: {error}"));
            }
        };
        Self {
            file: file.with_language(language),
            notice: None,
            info: if whole {
                info
            } else {
                format!("{info} · changes only")
            },
        }
    }
}

/// Compara cabeceras con cabeceras y cuerpo con cuerpo. Falta un cuerpo si no lo lleva ninguno.
pub(super) fn compare(sides: [&Exchange; 2]) -> Vec<Section> {
    let rows = sides.map(|side| &side.row);
    let [requests, responses] = [0, 1].map(|part| sides.map(|side| &side.content[part]));
    let targets = rows.map(|row| format!("{} {}", row.method, row.url()));
    let results = rows.map(|row| match &row.state {
        // Dos que fallaron por motivos distintos no acabaron igual.
        ExchangeState::Failed(reason) => format!("Status {}: {reason}", row.status_label()),
        _ => format!("Status {}", row.status_label()),
    });
    let waiting = |side: usize| rows[side].in_progress() && responses[side].size == 0;
    let response = if rows
        .iter()
        .any(|row| row.stream == Some(StreamKind::WebSocket))
    {
        Some("The messages of a WebSocket are not compared.")
    } else if waiting(0) || waiting(1) {
        Some("The response is still in progress.")
    } else {
        None
    };

    let mut sections = vec![headers("Request headers", targets, requests)];
    sections.extend(body("Request body", requests));
    sections.push(headers("Response headers", results, responses));
    sections.extend(match response {
        Some(notice) => Some(Section::notice("Response body", String::new(), notice)),
        None => body("Response body", responses),
    });
    sections
}

/// Compara las cabeceras por nombre, con una primera línea que las resume. El orden solo importa
/// entre las que se repiten.
fn headers(name: &str, first: [String; 2], content: [&Content; 2]) -> Section {
    let [left, right] = [0, 1].map(|side| {
        let mut lines: Vec<_> = content[side].headers.lines().collect();
        lines.sort_by_key(|line| line.split_once(':').map_or(*line, |(name, _)| name));
        lines.insert(0, &first[side]);
        lines.join("\n")
    });
    let lost = [&left, &right].map(|side| side.contains(char::REPLACEMENT_CHARACTER));
    let info = if lost.contains(&true) {
        "bytes shown as � are not compared"
    } else {
        ""
    };
    if left == right {
        let notice = if lost[0] { LOST_BYTES } else { SAME };
        return Section::notice(name, info.to_owned(), notice);
    }
    Section::lines(name, info.to_owned(), "headers", [&left, &right], SAME_TEXT)
}

fn body(name: &str, content: [&Content; 2]) -> Option<Section> {
    let [left, right] = content;
    let info = content.map(|content| size_label(content.size)).join(" → ");
    // Va antes que nada: lo que falta puede ser todo, y lo que hay, igual en los dos.
    if left.incomplete || right.incomplete {
        return Some(Section::notice(name, info, INCOMPLETE));
    }
    if left.size + right.size == 0 {
        return None;
    }
    if left.body == right.body {
        return Some(Section::notice(name, info, SAME));
    }
    let [Some(left), Some(right)] = content.map(|content| text(&content.body)) else {
        return Some(Section::notice(name, info, BINARY));
    };
    let is_utf8 = |side: &&Content| str::from_utf8(&side.body).is_ok();
    let (info, same) = if content.iter().all(is_utf8) {
        (info, SAME_TEXT)
    } else {
        // Un byte y el texto con el que se enseña se ven igual.
        let info = format!(r"{info} · bytes shown as \xNN are not UTF-8");
        (info, LOOK_THE_SAME)
    };
    let mut room = MAX_FORMATTED;
    let formatted =
        format_json(&left, &mut room).and_then(|left| Ok([left, format_json(&right, &mut room)?]));
    Some(match formatted {
        Ok([left, right]) => {
            let info = format!("JSON · {info}");
            Section::lines(name, info, "json", [&left, &right], same)
        }
        Err(Unformatted::NotJson) => Section::lines(name, info, "text", [&left, &right], same),
        Err(Unformatted::TooLarge) => Section::notice(name, info, TOO_LARGE),
    })
}

/// El texto de un cuerpo, con los bytes que no son UTF-8 en hexadecimal: el `�` del detalle haría
/// parecer iguales dos que no lo son. `None` si es binario.
fn text(bytes: &[u8]) -> Option<String> {
    if is_binary(bytes) {
        return None;
    }
    let mut text = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        text.push_str(chunk.valid());
        for byte in chunk.invalid() {
            write!(text, "\\x{byte:02X}").expect("escribir en un `String` no falla");
        }
    }
    Some(text)
}

/// Escribe un tramo en formato unificado.
///
/// `similar` sabe hacerlo, pero saca la cabecera de las posiciones de los cambios, y al moverlos para
/// juntarlos no actualiza la del lado que no tocan: el visor rechaza el parche. Aquí se cuentan las
/// líneas.
fn write_hunk(patch: &mut String, ops: &[DiffOp], [left, right]: [&[&str]; 2]) {
    let start = match ops.first() {
        Some(&DiffOp::Equal {
            old_index,
            new_index,
            ..
        }) => [old_index, new_index],
        // Antes de un cambio siempre hay líneas iguales, salvo al principio de todo.
        _ => [0, 0],
    };
    let ranges = [DiffOp::old_range, DiffOp::new_range];
    let [old, new] = [0, 1].map(|side| {
        let count: usize = ops.iter().map(|op| ranges[side](op).len()).sum();
        // Si no tiene líneas de un lado, va detrás de la que dice.
        let first = start[side] + usize::from(count > 0);
        format!("{first},{count}")
    });
    patch.extend(["@@ -", &old, " +", &new, " @@\n"]);
    for (tag, lines) in ops.iter().flat_map(|op| op.iter_slices(left, right)) {
        let tag = tag.to_string();
        for line in lines {
            patch.extend([&tag, *line, "\n"]);
        }
    }
}

/// Las líneas de un texto, sin el salto. Las larguísimas, que suelen ser de código minificado, se
/// parten donde acaba cada cosa: así un cambio no mueve lo que viene detrás.
fn lines(text: &str) -> impl Iterator<Item = &str> {
    text.split_terminator('\n').flat_map(|line| {
        let long = line.len() > MAX_LINE;
        let mut rest = Some(line);
        iter::from_fn(move || {
            let line = rest.take()?;
            if !long {
                return Some(line);
            }
            let limit = line.floor_char_boundary(MAX_LINE);
            let end = line[..limit].find([',', ';', '{', '}', '>']);
            let (piece, after) = line.split_at(end.map_or(limit, |end| end + 1));
            rest = Some(after).filter(|after| !after.is_empty());
            Some(piece)
        })
    })
}

/// Por qué se queda un texto sin formato.
#[derive(Debug, PartialEq, Eq)]
enum Unformatted {
    /// No es JSON, o está tan anidado que el sangrado ocuparía más que los datos.
    NotJson,
    TooLarge,
}

/// Da una línea a cada valor de un JSON, para comparar dos aunque solo uno venga así de origen. No
/// cambia nada más que los espacios.
///
/// Descuenta de `room` cada byte antes de escribirlo: con el sangrado, unos pocos megabytes pueden
/// ocupar cientos.
fn format_json(text: &str, room: &mut usize) -> Result<String, Unformatted> {
    const MAX_DEPTH: usize = 64;
    const INDENT: &str = "  ";
    let mut output = String::new();
    let mut open = Vec::new();
    let mut previous = "";
    let mut rest = text.trim_ascii_start();
    while !rest.is_empty() {
        let token = json_token(rest).ok_or(Unformatted::NotJson)?;
        rest = rest[token.len()..].trim_ascii_start();
        let opens = matches!(token, "{" | "[");
        let closes = matches!(token, "}" | "]");
        // Varios valores seguidos valen, pero fuera de ellos no puede haber nada.
        let next_value = open.is_empty() && opens && !previous.is_empty();
        if open.is_empty() && !opens {
            return Err(Unformatted::NotJson);
        }
        if closes && open.pop() != Some(if token == "}" { "{" } else { "[" }) {
            return Err(Unformatted::NotJson);
        }
        let empty = closes && matches!(previous, "{" | "[");
        let new_line = next_value || !empty && (closes || matches!(previous, "{" | "[" | ","));
        let (line, depth) = if new_line {
            ("\n", open.len())
        } else {
            ("", 0)
        };
        let space = if token == ":" { " " } else { "" };
        let size = line.len() + INDENT.len() * depth + token.len() + space.len();
        *room = room.checked_sub(size).ok_or(Unformatted::TooLarge)?;
        output.push_str(line);
        output.extend(iter::repeat_n(INDENT, depth));
        output.push_str(token);
        output.push_str(space);
        if opens {
            open.push(token);
            if open.len() > MAX_DEPTH {
                return Err(Unformatted::NotJson);
            }
        }
        previous = token;
    }
    if open.is_empty() {
        Ok(output)
    } else {
        Err(Unformatted::NotJson)
    }
}

/// Lo primero que hay en un JSON. Los valores que tapa la captura son asteriscos, también los que no
/// iban entre comillas.
fn json_token(text: &str) -> Option<&str> {
    let bytes = text.as_bytes();
    let length = match bytes.first()? {
        b'{' | b'}' | b'[' | b']' | b',' | b':' => 1,
        b'"' => {
            let mut escaped = false;
            let end = bytes.iter().skip(1).position(|&byte| {
                let closes = byte == b'"' && !escaped;
                escaped = byte == b'\\' && !escaped;
                closes
            });
            end? + 2
        }
        _ => {
            let ends = |byte: &u8| !byte.is_ascii_alphanumeric() && !b"+-.*".contains(byte);
            let word = &text[..bytes.iter().position(ends).unwrap_or(text.len())];
            let number = word.bytes().all(|byte| b"0123456789+-.eE*".contains(&byte));
            if word.is_empty() || !number && !matches!(word, "true" | "false" | "null") {
                return None;
            }
            word.len()
        }
    };
    text.get(..length)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use gpui_component::diff::DiffSide;

    use super::*;
    use crate::fixture::Fixture;

    fn content(headers: &str, body: &[u8]) -> Content {
        Content {
            headers: headers.to_owned(),
            body: body.to_vec(),
            size: body.len(),
            incomplete: false,
        }
    }

    /// Un `GET` terminado con esta respuesta.
    fn exchange(response: &[u8]) -> Exchange {
        Exchange {
            row: Fixture::default().take_batch(1).remove(0),
            content: [
                content("accept: */*", b""),
                content("server: test", response),
            ],
        }
    }

    fn section(name: &str, sides: [&Exchange; 2]) -> Section {
        let mut sections = compare(sides).into_iter();
        let section = sections.find(|section| section.file.path() == name);
        section.unwrap_or_else(|| panic!("falta «{name}»"))
    }

    fn bodies(left: impl AsRef<[u8]>, right: impl AsRef<[u8]>) -> Section {
        let sides = [exchange(left.as_ref()), exchange(right.as_ref())];
        section("Response body", [&sides[0], &sides[1]])
    }

    /// Líneas quitadas y añadidas.
    fn changes(section: &Section) -> (usize, usize) {
        assert_eq!(section.notice, None);
        (section.file.deletions(), section.file.additions())
    }

    /// Lo que se enseña de la derecha: las líneas que no cambian y las añadidas.
    fn right(section: &Section) -> Vec<&str> {
        let lines = section.file.source_lines();
        lines
            .filter(|(position, _)| position.side() == DiffSide::Modified)
            .map(|(_, text)| text.as_ref())
            .collect()
    }

    /// El número de cada una de las líneas de `right`.
    fn numbers(section: &Section) -> Vec<usize> {
        let lines = section.file.source_lines();
        lines
            .filter(|(position, _)| position.side() == DiffSide::Modified)
            .map(|(position, _)| position.line())
            .collect()
    }

    fn removed(section: &Section) -> Vec<&str> {
        let lines = section.file.source_lines();
        lines
            .filter(|(position, _)| position.side() == DiffSide::Original)
            .map(|(_, text)| text.as_ref())
            .collect()
    }

    #[test]
    fn insertions_and_replacements_are_aligned() {
        let section = bodies("a\nb\nc", "a\nx\ny\nc");
        assert_eq!(changes(&section), (1, 2));
        assert_eq!(removed(&section), ["b"]);
        assert_eq!(right(&section), ["a", "x", "y", "c"]);
    }

    /// Con líneas repetidas se puede elegir cuál se da por añadida, y `similar` mueve los cambios para
    /// juntarlos.
    #[test]
    fn repeated_lines_are_aligned() {
        for (left, other) in [
            ("6\n1", "1\n1"),
            ("1\n1", "6\n1"),
            ("a\nb\nc\nc", "c\nc\nc\nd"),
            (
                "data: a\n\ndata: b\n\n",
                "data: b\n\ndata: b\n\ndata: b\n\n",
            ),
            ("<li>\n</li>\n<li>\n</li>", "</li>\n<li>\n</li>\n</li>"),
        ] {
            for sides in [[left, other], [other, left]] {
                let section = bodies(sides[0], sides[1]);
                let (deletions, additions) = changes(&section);
                let [old, new] = sides.map(|side| side.split_terminator('\n').collect::<Vec<_>>());
                assert_eq!(right(&section), new, "{sides:?}");
                assert_eq!(removed(&section).len(), deletions);
                assert_eq!(new.len() - additions, old.len() - deletions, "{sides:?}");
                assert!(numbers(&section).into_iter().eq(1..=new.len()));
            }
        }
    }

    #[test]
    fn one_change_is_found_in_a_large_body() {
        let body = |changed: &str| {
            let line = |n| match n {
                15_000 => format!("línea {changed}\n"),
                _ => format!("línea {n}\n"),
            };
            (0..20_000).map(line).collect::<String>()
        };
        let section = bodies(body("antes"), body("después"));
        assert_eq!(changes(&section), (1, 1));
        assert_eq!(removed(&section), ["línea antes"]);
        assert_eq!(right(&section)[15_000], "línea después");
        // Las que no cambian también están, para poder desplegarlas.
        assert_eq!(right(&section).len(), 20_000);
    }

    /// Es el caso más lento: no hay nada que alinear.
    #[test]
    fn unrelated_large_bodies_take_a_bounded_time() {
        let body = |first: usize| {
            let line = |n: usize| format!("{}\n", first + n * 2);
            (0..100_000).map(line).collect::<String>()
        };
        let (even, odd) = (body(0), body(1));
        let start = Instant::now();
        assert_eq!(changes(&bodies(even, odd)), (100_000, 100_000));
        assert!(start.elapsed() < DEADLINE * 5, "{:?}", start.elapsed());
    }

    /// El visor no puede con todas las líneas, pero sí con las que cambian.
    #[test]
    fn only_the_changes_of_a_huge_body_are_shown() {
        let body = |changed: [&str; 2]| {
            let line = |n| match n {
                0 => format!("línea {}\n", changed[0]),
                200_000 => format!("línea {}\n", changed[1]),
                _ => format!("línea {n}\n"),
            };
            (0..MAX_LINES / 2 + 1).map(line).collect::<String>()
        };
        let section = bodies(body(["a", "b"]), body(["c", "d"]));
        assert_eq!(changes(&section), (2, 2));
        let shown = [
            "línea c",
            "línea 1",
            "línea 2",
            "línea 3",
            "línea 199997",
            "línea 199998",
            "línea 199999",
            "línea d",
        ];
        assert_eq!(right(&section), shown);
        assert!(section.info.ends_with("changes only"), "{}", section.info);
    }

    #[test]
    fn enormous_bodies_get_a_notice_instead() {
        for lines in [MAX_LINES, MAX_COMPARED] {
            let section = bodies("\n".repeat(lines), "a\n");
            assert_eq!(section.notice, Some(TOO_LARGE.to_owned()));
            assert_eq!(section.file.source_lines().count(), 0);
        }
    }

    /// Cada lado cabe por su cuenta. Los dos son JSON de poco más de un megabyte, pero con el sangrado
    /// de 64 niveles pasan de 70.
    #[test]
    fn both_sides_share_the_limits() {
        let deep = |last| {
            let (open, close) = ("[".repeat(64), "]".repeat(64));
            format!("{open}{}{last}{close}", "0,".repeat(600_000))
        };
        for (left, right) in [
            (deep(1), deep(2)),
            (
                "a\n".repeat(MAX_COMPARED / 2),
                "a\n".repeat(MAX_COMPARED / 2 + 1),
            ),
        ] {
            assert_eq!(bodies(left, right).notice, Some(TOO_LARGE.to_owned()));
        }
    }

    #[test]
    fn headers_are_compared_by_name_and_with_the_url_and_the_status() {
        let mut left = exchange(b"");
        left.content[0].headers = "accept: */*\nhost: a\nx-only: 1".to_owned();
        let mut other = exchange(b"");
        other.content[0].headers = "host: b\naccept: */*".to_owned();
        let headers = section("Request headers", [&left, &other]);
        assert_eq!(changes(&headers), (2, 1));
        assert_eq!(removed(&headers), ["host: a", "x-only: 1"]);
        let url = left.row.url();
        assert_eq!(
            right(&headers),
            [&format!("GET {url}"), "accept: */*", "host: b"]
        );

        // En otro orden son las mismas.
        other.content[0].headers = "x-only: 1\nhost: a\naccept: */*".to_owned();
        let headers = section("Request headers", [&left, &other]);
        assert_eq!(headers.notice, Some(SAME.to_owned()));
        other.row.path.push_str("?page=2");
        other.row.status = Some(500);
        let request = section("Request headers", [&left, &other]);
        assert_eq!(right(&request)[0], format!("GET {url}?page=2"));
        assert_eq!(changes(&request), (1, 1));
        let response = section("Response headers", [&left, &other]);
        assert_eq!(right(&response), ["Status 500", "server: test"]);
        assert_eq!(changes(&response), (1, 1));
        // Ninguna de las dos lleva cuerpo.
        assert_eq!(compare([&left, &other]).len(), 2);
    }

    #[test]
    fn json_has_the_same_format_on_both_sides() {
        // Con los valores que tapa la captura, que dejan de ser JSON.
        let compact = r#"{"id":1,"token":****,"tags":["a, b","{\"c\"}"],"none":{},"empty":[ ]}"#;
        let pretty = "{\r\n\t\"id\" : 1,\r\n\t\"token\": ****, \"tags\": [\"a, b\", \"{\\\"c\\\"}\"],\n\"none\": {}, \"empty\": []}\n";
        let section = bodies(compact, pretty);
        assert_eq!(section.notice, Some(SAME_TEXT.to_owned()));

        let section = bodies(compact, pretty.replace("a, b", "a, c"));
        assert_eq!(changes(&section), (1, 1));
        assert_eq!(
            right(&section),
            [
                "{",
                "  \"id\": 1,",
                "  \"token\": ****,",
                "  \"tags\": [",
                "    \"a, c\",",
                "    \"{\\\"c\\\"}\"",
                "  ],",
                "  \"none\": {},",
                "  \"empty\": []",
                "}",
            ]
        );
        // Varios valores seguidos, uno por línea.
        let section = bodies("{\"a\":1}\n{\"b\":2}\n", "{\"a\":1}\n{\"b\":3}\n");
        assert_eq!(
            right(&section),
            ["{", "  \"a\": 1", "}", "{", "  \"b\": 3", "}"]
        );
    }

    /// El límite es de lo que se escribe, que con el sangrado puede ser mucho más que lo que se lee.
    #[test]
    fn formatting_takes_the_room_of_what_it_writes() {
        let json = r#"[{"a":1},[],{"b":[true]}]"#;
        let format = |mut room| {
            let written = format_json(json, &mut room).map(|text| text.len());
            (written, room)
        };
        let size = format(usize::MAX).0.unwrap();
        assert!(size > json.len());
        assert_eq!(format(size), (Ok(size), 0));
        assert_eq!(format(size - 1).0, Err(Unformatted::TooLarge));
    }

    /// Formatear solo un lado haría parecer distinto lo que es igual.
    #[test]
    fn what_is_not_json_on_both_sides_is_compared_as_it_is() {
        let json = r#"{"a":1}"#;
        for other in [
            "<p>{\"a\":1}</p>",
            "{\"a\":1",
            "{\"a\":1}}",
            "{\"a\":1]",
            "{\"a\":\"1}",
            "{\"a\":nada}",
            "{\"a\":1} fin",
            "{\"a\";1}",
            &"[".repeat(200),
        ] {
            let section = bodies(json, other);
            assert_eq!(removed(&section), [json], "{other}");
            assert_eq!(right(&section), [other]);
        }
    }

    /// Una sola línea de 300 KB no se puede leer, y el visor la mide entera en el hilo de la interfaz.
    #[test]
    fn minified_code_is_compared_in_pieces() {
        let code = |value: usize| {
            let function = |n| match n {
                3_000 => format!("function f{n}(){{return {value}}}"),
                _ => format!("function f{n}(){{return {n};}}var a{n}=[{n},{n}];"),
            };
            (0..6_000).map(function).collect::<String>()
        };
        let section = bodies(code(1), code(22));
        assert_eq!(changes(&section), (1, 1));
        assert_eq!(removed(&section), ["return 1}"]);
        assert_eq!(right(&section).concat(), code(22));

        // Sin nada por donde partirlo, y con letras de varios bytes en los cortes.
        let long = "ñ".repeat(MAX_LINE * 3) + "🧪";
        let section = bodies("", &long);
        assert_eq!(right(&section).concat(), long);
        assert!(right(&section).iter().all(|line| line.len() <= MAX_LINE));
    }

    #[test]
    fn lines_that_look_like_a_patch_are_just_text() {
        let left = "--- a\n+++ b\n@@ -1 +1 @@\n\\ No newline at end of file\n\nfin\r\n";
        let other = "--- a\n-- x\n++ y\n@@ -1 +1 @@\ndiff --git a/x b/x\n\nfin\rde verdad\r\n\n";
        let section = bodies(left, other);
        assert_eq!(
            removed(&section),
            ["+++ b", "\\ No newline at end of file", "fin"]
        );
        assert_eq!(
            right(&section),
            [
                "--- a",
                "-- x",
                "++ y",
                "@@ -1 +1 @@",
                "diff --git a/x b/x",
                "",
                "fin\rde verdad",
                "",
            ]
        );
    }

    #[test]
    fn content_that_is_not_text_is_only_said_to_be_the_same_or_not() {
        let gzip = b"\x1f\x8b\x08\x00\x01";
        let section = bodies(gzip, b"\x1f\x8b\x08\x00\x02");
        assert!(section.notice.unwrap().contains("Binary"));
        assert_eq!(bodies(gzip, gzip).notice, Some(SAME.to_owned()));
        // Un lado es texto y el otro no.
        assert!(bodies(gzip, "texto").notice.unwrap().contains("Binary"));
    }

    /// En el detalle se ven igual, `caf�`, y no lo son.
    #[test]
    fn bytes_that_are_not_text_are_compared_too() {
        let section = bodies(b"un caf\xe9\nfin", b"un caf\xe8\nfin");
        assert_eq!(changes(&section), (1, 1));
        assert_eq!(removed(&section), [r"un caf\xE9"]);
        assert_eq!(right(&section), [r"un caf\xE8", "fin"]);
        assert_eq!(
            section.info,
            r"11 B → 11 B · bytes shown as \xNN are not UTF-8"
        );
        // También si hay otro cambio, que no puede hacer pasar este por una línea igual.
        let section = bodies(b"caf\xe9\nuno", b"caf\xe8\ndos");
        assert_eq!(changes(&section), (2, 2));
        // Y dentro de un JSON.
        let section = bodies(b"{\"a\":\"\xe9\",\"b\":1}", b"{\"a\":\"\xe8\",\"b\":1}");
        assert_eq!(changes(&section), (1, 1));
        assert_eq!(removed(&section), [r#"  "a": "\xE9","#]);
        // Lo que es UTF-8 se lee como siempre, aunque a su lado haya algo que no lo es.
        let section = bodies("ñandú 🧪", [b"\xf1and\xfa ", "🧪".as_bytes()].concat());
        assert_eq!(removed(&section), ["ñandú 🧪"]);
        assert_eq!(right(&section), [r"\xF1and\xFA 🧪"]);
    }

    /// Un byte y el texto con el que se enseña se ven igual. No se puede decir que lo sean.
    #[test]
    fn what_looks_the_same_is_not_said_to_be() {
        for (left, other) in [
            (&b"caf\xe9"[..], &br"caf\xE9"[..]),
            (b"{\"a\":\"\xe9\"}", br#"{ "a": "\xE9" }"#),
        ] {
            for sides in [[left, other], [other, left]] {
                let section = bodies(sides[0], sides[1]);
                assert_eq!(section.notice, Some(LOOK_THE_SAME.to_owned()));
                let sizes = sides.map(|side| format!("{} B", side.len())).join(" → ");
                assert!(section.info.contains(&sizes), "{}", section.info);
            }
        }
    }

    #[test]
    fn failures_are_compared_by_their_reason() {
        let failed = |status, reason: &str| {
            let mut exchange = exchange(b"");
            exchange.row.status = status;
            exchange.row.state = ExchangeState::Failed(reason.to_owned());
            exchange
        };
        let headers = |left, other| section("Response headers", [&left, &other]);
        let section = headers(failed(None, "sin conexión"), failed(None, "sin respuesta"));
        assert_eq!(removed(&section), ["Status Failed: sin conexión"]);
        assert_eq!(
            right(&section),
            ["Status Failed: sin respuesta", "server: test"]
        );
        let section = headers(exchange(b""), failed(Some(200), "se cortó"));
        assert_eq!(removed(&section), ["Status 200"]);
        assert_eq!(right(&section), ["Status 200 ✕: se cortó", "server: test"]);
        let section = headers(failed(None, "sin conexión"), failed(None, "sin conexión"));
        assert_eq!(section.notice, Some(SAME.to_owned()));
    }

    /// La captura cambia por `�` los bytes de una cabecera que no son UTF-8, y ya no se sabe cuáles eran.
    #[test]
    fn headers_that_lost_bytes_are_not_said_to_be_the_same() {
        let with = |value: &str| {
            let mut exchange = exchange(b"");
            exchange.content[0].headers = format!("accept: */*\nx-name: {value}");
            exchange
        };
        let headers = |left, other| section("Request headers", [&with(left), &with(other)]);
        let same = headers("caf\u{fffd}", "caf\u{fffd}");
        assert_eq!(same.notice, Some(LOST_BYTES.to_owned()));
        // Con otros cambios, la línea se ve igual en los dos lados.
        let mixed = headers("caf\u{fffd}\nz: 1", "caf\u{fffd}\nz: 2");
        assert_eq!(changes(&mixed), (1, 1));
        for section in [same, mixed] {
            assert!(section.info.contains('\u{fffd}'), "{}", section.info);
        }

        let same = headers("café", "café");
        assert_eq!(
            (same.notice, same.info),
            (Some(SAME.to_owned()), String::new())
        );
    }

    /// Aunque lo que hay sea igual, los cuerpos no tienen por qué serlo.
    #[test]
    fn what_the_capture_does_not_have_is_not_compared() {
        let whole = exchange(b"hola");
        // No cupo, se cortó después de los mismos bytes o antes del primero.
        for (part, start, size) in [
            (1, &b"hola"[..], 20 * 1024 * 1024),
            (1, b"hola", 4),
            (1, b"", 0),
            (0, b"", 0),
        ] {
            let mut cut = exchange(b"hola");
            cut.content[part] = Content {
                size,
                incomplete: true,
                ..content("", start)
            };
            let name = ["Request body", "Response body"][part];
            for sides in [[&whole, &cut], [&cut, &whole], [&cut, &cut]] {
                let notice = section(name, sides).notice.unwrap();
                assert!(notice.contains("whole body"), "{part} {size}: {notice}");
            }
        }

        let section = |other| section("Response body", [&whole, other]);
        let mut open = exchange(b"");
        open.row.state = ExchangeState::InProgress;
        assert!(section(&open).notice.unwrap().contains("in progress"));
        // Vacío, en cambio, es una respuesta como otra cualquiera.
        assert_eq!(changes(&section(&exchange(b""))), (1, 0));
    }
}
