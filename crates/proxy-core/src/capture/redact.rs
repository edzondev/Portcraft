//! Tapa credenciales en las URL, en los handshakes de WebSocket y en los cuerpos que se guardan.

use std::{borrow::Cow, mem, ops::Range};

use hyper::{
    HeaderMap,
    header::{CONTENT_ENCODING, CONTENT_TYPE},
};

use super::REDACTED;
use crate::forward::has_transfer_coding;

/// Nombres que casi siempre llevan una credencial, en minúsculas y sin separadores. Las contraseñas
/// van aparte porque su nombre varía mucho: `newPassword`, `password_confirmation`…
const SECRETS: [&str; 11] = [
    "accesstoken",
    "refreshtoken",
    "idtoken",
    "token",
    "apikey",
    "secret",
    "clientsecret",
    // Un navegador no deja poner cabeceras en un WebSocket: viajan en la URL o en un mensaje.
    "authorization",
    "authtoken",
    "jwt",
    "xapikey",
];

/// Solo en URL y formularios: en JSON, `code` suele ser un código de error y `key`, una clave de
/// lista, y taparlos dejaría inservible la mayoría de las respuestas.
const FORM_SECRETS: [&str; 6] = [
    "code",
    "key",
    "sig",
    "signature",
    "xamzsignature",
    "xamzsecuritytoken",
];

/// Así empieza `{"` en Base64, y con él los JWT y los objetos JSON que se codifican para meterlos en
/// una URL.
const BASE64_JSON: &str = "eyJ";

/// Finales de los nombres tras los que va una credencial en la lista de subprotocolos.
const TOKEN_LABELS: [&str; 6] = ["bearer", "authorization", "auth", "token", "jwt", "apikey"];

/// Un nombre con más caracteres ASCII no se examina. Se cuentan después de deshacer los escapes, para
/// que no dependa de cómo esté escrito.
const MAX_NAME: usize = 768;

/// Tramos tapados que se anotan de un cuerpo. Nadie completaría más a mano, y cuántos hay lo decide
/// quien lo envía.
const MAX_HIDDEN: usize = 256;

/// `access_token`, `accessToken` y `access%5Ftoken` son el mismo nombre. En `user[password]` y
/// `token[]` cuenta cada parte por separado.
fn is_secret(name: &[u8], more: &[&str]) -> bool {
    is_decoded_secret(&percent_decode(name), more)
}

/// Como [`is_secret`], con un nombre al que ya se le deshicieron los escapes.
fn is_decoded_secret(name: &[u8], more: &[&str]) -> bool {
    name.split(|byte| matches!(byte, b'[' | b']')).any(|part| {
        let part: String = part
            .iter()
            .filter(|byte| byte.is_ascii_alphanumeric())
            .map(|byte| char::from(byte.to_ascii_lowercase()))
            .collect();
        part.contains("password")
            || SECRETS.contains(&part.as_str())
            || more.contains(&part.as_str())
    })
}

/// Deshace los escapes `%XX`.
fn percent_decode(mut text: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::with_capacity(text.len());
    while let Some((byte, rest)) = next_in_form(text) {
        decoded.push(byte);
        text = rest;
    }
    // Un escape a medias se queda como está.
    decoded.extend_from_slice(text);
    decoded
}

/// Una de las dos funciones que siguen.
type NextChar = fn(&[u8]) -> Option<(u8, &[u8])>;

/// Primer carácter de un texto con escapes `%XX`, y lo que lo sigue. `None` si está a medias.
///
/// Un `%` sin dos dígitos hexadecimales detrás se queda como está y no se lleva lo que lo sigue.
fn next_in_form(text: &[u8]) -> Option<(u8, &[u8])> {
    match text {
        [] | [b'%'] | [b'%', _] => None,
        [b'%', high, low, rest @ ..]
            if let Some(byte) = hex(&[*high, *low]).and_then(|code| u8::try_from(code).ok()) =>
        {
            Some((byte, rest))
        }
        [byte, rest @ ..] => Some((*byte, rest)),
    }
}

/// Como [`next_in_form`], dentro de una cadena JSON: `"to\u006ben"` es el nombre `token`. Lo que no
/// cabe en un byte se cambia por uno que tampoco es ASCII.
fn next_in_json(text: &[u8]) -> Option<(u8, &[u8])> {
    match text {
        []
        | [b'\\']
        | [b'\\', b'u']
        | [b'\\', b'u', _]
        | [b'\\', b'u', _, _]
        | [b'\\', b'u', _, _, _] => None,
        [b'\\', b'u', a, b, c, d, rest @ ..] if let Some(code) = hex(&[*a, *b, *c, *d]) => {
            Some((u8::try_from(code).unwrap_or(u8::MAX), rest))
        }
        // Un carácter de control.
        [b'\\', b'b' | b'f' | b'n' | b'r' | b't', rest @ ..] => Some((0, rest)),
        [b'\\', byte, rest @ ..] | [byte, rest @ ..] => Some((*byte, rest)),
    }
}

/// Valor de unas pocas cifras hexadecimales. `None` si alguna no lo es.
fn hex(digits: &[u8]) -> Option<u32> {
    digits.iter().try_fold(0, |value: u32, digit| {
        let digit = char::from(*digit).to_digit(16)?;
        Some(value.wrapping_shl(4) | digit)
    })
}

/// Cambia `https://usuario:clave@host/…` por `https://[REDACTADO]@host/…`. `None` si no hay
/// credenciales.
fn without_userinfo(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    // Más adelante sería de otra URL, que viaja en la ruta o en un parámetro.
    if scheme.contains(['/', '?', '#']) {
        return None;
    }
    let authority = rest.split(['/', '?', '#']).next()?;
    let (userinfo, _) = authority.rsplit_once('@')?;
    let host_onwards = rest.strip_prefix(userinfo)?;
    Some(format!("{scheme}://{REDACTED}{host_onwards}"))
}

/// Sustituye las credenciales que van antes del host y los valores sensibles de la query y del
/// fragmento; el resto queda igual.
pub(super) fn url(url: &str) -> String {
    let url = without_userinfo(url).map_or(Cow::Borrowed(url), Cow::Owned);
    let Some(start) = url.find(['?', '#']) else {
        return url.into_owned();
    };
    let (base, params) = url.split_at(start.saturating_add(1));
    let mut redacted = base.to_owned();
    for piece in params.split_inclusive(['&', '#']) {
        let param = piece.trim_end_matches(['&', '#']);
        match param.split_once('=') {
            // Un fragmento puede llevar su propia ruta: `#/callback?token=…`.
            Some((name, value))
                if value.starts_with(BASE64_JSON)
                    || is_secret(
                        name.rsplit('?').next().unwrap_or(name).as_bytes(),
                        &FORM_SECRETS,
                    ) =>
            {
                redacted.push_str(name);
                redacted.push('=');
                redacted.push_str(REDACTED);
                redacted.push_str(piece.strip_prefix(param).unwrap_or_default());
            }
            _ => redacted.push_str(piece),
        }
    }
    redacted
}

/// Tapa las credenciales de `Sec-WebSocket-Protocol`.
///
/// Es la única cabecera del handshake que un navegador deja elegir, así que muchos servicios piden
/// el token ahí: detrás de un nombre (`bearer, eyJ…`) o pegado a él
/// (`openai-insecure-api-key.sk-…`). `awaiting` indica que el elemento anterior era uno de esos
/// nombres, porque la lista puede venir repartida en varias cabeceras.
pub(super) fn subprotocols(list: &str, awaiting: &mut bool) -> String {
    let mut redacted = String::new();
    for item in list.split(',').map(str::trim) {
        if !redacted.is_empty() {
            redacted.push_str(", ");
        }
        let parts = split_credential(item);
        let announced = mem::replace(awaiting, matches!(parts, Some((_, ""))));
        let (visible, hidden) = match parts {
            _ if announced => ("", true),
            Some((label, credential)) => (label, !credential.is_empty()),
            None if looks_like_a_protocol(item) => (item, false),
            None => ("", true),
        };
        redacted.push_str(visible);
        if hidden {
            redacted.push_str(REDACTED);
        }
    }
    redacted
}

/// Separa `api-key.sk-1` en `api-key.` y `sk-1`. `None` si nada anuncia una credencial.
fn split_credential(item: &str) -> Option<(&str, &str)> {
    let mut name = String::new();
    let announces = |name: &str| TOKEN_LABELS.iter().any(|label| name.ends_with(label));
    for (index, char) in item.char_indices() {
        if char.is_ascii_alphanumeric() {
            name.push(char.to_ascii_lowercase());
        } else if announces(&name) {
            return item.split_at_checked(index.saturating_add(char.len_utf8()));
        }
    }
    announces(&name).then_some((item, ""))
}

/// Un subprotocolo es un nombre corto y casi sin cifras, como `graphql-transport-ws` u
/// `ocpp2.0.1`. Un token suelto no lo parece.
fn looks_like_a_protocol(item: &str) -> bool {
    item.len() <= 40
        && item.bytes().filter(u8::is_ascii_digit).count() < 6
        && item
            .split(|char: char| !char.is_ascii_alphanumeric())
            .all(|word| word.len() < 20)
}

/// Tapa el subprotocolo que eligió el servidor si es una de las credenciales que envió el cliente.
/// `requested` es la lista del cliente con las suyas ya tapadas.
pub(super) fn selected_subprotocol<'a>(
    requested: impl Iterator<Item = &'a str>,
    selected: &str,
) -> String {
    let mut hidden = false;
    for item in requested.flat_map(|list| list.split(',')).map(str::trim) {
        if item == selected.trim() {
            return selected.to_owned();
        }
        hidden |= item.ends_with(REDACTED);
    }
    if hidden {
        REDACTED.to_owned()
    } else {
        subprotocols(selected, &mut false)
    }
}

/// Qué hacer con un cuerpo cuando se tapan los secretos.
pub(super) enum BodyRedaction {
    /// No es JSON, SSE ni un formulario.
    Unneeded,
    Mask(Masker),
    /// Está comprimido, o las cabeceras dicen que es más de una cosa entre JSON, SSE y un formulario: no
    /// se puede saber qué hay que tapar.
    Impossible,
}

/// Lo que dicen de un cuerpo las cabeceras con las que salió. Va aparte de ellas porque `Connection`
/// puede nombrarlas, y entonces no llegan a quien captura o repite el cuerpo.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct BodyFormat {
    json: bool,
    form: bool,
    is_event_stream: bool,
    is_compressed: bool,
}

impl BodyFormat {
    pub(crate) fn of(headers: &HeaderMap) -> Self {
        let mut format = Self {
            is_compressed: is_compressed(headers),
            ..Self::default()
        };
        for name in content_types(headers) {
            format.is_event_stream |= name == b"text/event-stream";
            // También `application/problem+json` y `application/x-ndjson`.
            format.json |= name.ends_with(b"json");
            format.form |= name == b"application/x-www-form-urlencoded";
        }
        format
    }

    /// El del cuerpo que se envía en lugar de este con `headers`. Si no dicen su tipo, es el mismo.
    pub(crate) fn replaced_with(self, headers: &HeaderMap) -> Self {
        let sent = Self::of(headers);
        if headers.contains_key(CONTENT_TYPE) {
            return sent;
        }
        Self {
            is_compressed: sent.is_compressed,
            ..self
        }
    }

    pub(super) fn is_event_stream(self) -> bool {
        self.is_event_stream
    }

    /// Se pueden separar sus eventos.
    pub(super) fn has_readable_events(self) -> bool {
        self.is_event_stream && !self.is_compressed
    }

    pub(super) fn redaction(self) -> BodyRedaction {
        let state = match (self.json, self.is_event_stream, self.form) {
            (false, false, false) => return BodyRedaction::Unneeded,
            _ if self.is_compressed => return BodyRedaction::Impossible,
            // Los eventos SSE suelen llevar JSON, pero solo se tapan sus líneas `data`: si además puede ser
            // JSON sin más, no se sabe qué parte mirar.
            (true, false, false) | (false, true, false) => State::Json(Json::Outside),
            (false, false, true) => State::Form(Form::Name),
            _ => return BodyRedaction::Impossible,
        };
        BodyRedaction::Mask(Masker::new(state))
    }
}

/// Tipos que anuncian las cabeceras, en minúsculas y sin parámetros.
///
/// Solo debería haber uno, pero pueden llegar varios, en cabeceras distintas o juntos en una, y cada
/// programa hace caso a uno (RFC 9110 §8.3). Cuentan todos.
fn content_types(headers: &HeaderMap) -> Vec<Vec<u8>> {
    let mut names = Vec::new();
    for value in headers.get_all(CONTENT_TYPE) {
        let mut rest = Some(value.as_bytes());
        while let Some(list) = rest {
            let (name, next) = media_type(list).unwrap_or_else(|| {
                // No es válido. Cualquier coma puede separar tipos: de más, solo se tapa de más.
                let end = list.iter().position(|byte| *byte == b',');
                let (first, next) = list.split_at(end.unwrap_or(list.len()));
                let name = first.split(|byte| *byte == b';').next();
                (name.unwrap_or_default().trim_ascii(), next)
            });
            names.push(name.to_ascii_lowercase());
            rest = next.strip_prefix(b",");
        }
    }
    names
}

/// Separa el primer tipo de un `Content-Type`, sin parámetros, y lo que sigue a estos: nada, o la coma
/// que lo separa de otro. `None` si no es válido entero (RFC 9110 §8.3.1). Una coma entre comillas es
/// parte de un parámetro.
pub(crate) fn media_type(value: &[u8]) -> Option<(&[u8], &[u8])> {
    let value = value.trim_ascii();
    let (_, rest) = token(value)?;
    let (_, mut rest) = token(rest.strip_prefix(b"/")?)?;
    let name = value.strip_suffix(rest)?;
    loop {
        rest = rest.trim_ascii_start();
        if rest.is_empty() || rest.starts_with(b",") {
            return Some((name, rest));
        }
        rest = rest.strip_prefix(b";")?.trim_ascii_start();
        // Se admite un `;` sin nada detrás.
        if rest.is_empty() || rest.starts_with(b";") || rest.starts_with(b",") {
            continue;
        }
        let (_, value) = token(rest)?;
        let value = value.strip_prefix(b"=")?;
        rest = match value.strip_prefix(b"\"") {
            Some(quoted) => after_quotes(quoted)?,
            None => token(value)?.1,
        };
    }
}

/// Separa el nombre o valor sin comillas con el que empieza `text` (RFC 9110 §5.6.2).
fn token(text: &[u8]) -> Option<(&[u8], &[u8])> {
    let is_token = |byte: &u8| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(byte);
    let end = text.iter().position(|byte| !is_token(byte));
    let (token, rest) = text.split_at_checked(end.unwrap_or(text.len()))?;
    (!token.is_empty()).then_some((token, rest))
}

/// Lo que sigue a las comillas que cierran. `None` si faltan.
fn after_quotes(mut text: &[u8]) -> Option<&[u8]> {
    loop {
        text = match text {
            [b'"', rest @ ..] => return Some(rest),
            [b'\\', _, rest @ ..] | [_, rest @ ..] => rest,
            [] => return None,
        };
    }
}

/// Lo que solo se comprime para la transferencia cuenta igual: la copia se hace antes de deshacerlo.
fn is_compressed(headers: &HeaderMap) -> bool {
    has_transfer_coding(headers)
        || headers
            .get_all(CONTENT_ENCODING)
            .iter()
            .any(|encoding| !encoding.as_bytes().eq_ignore_ascii_case(b"identity"))
}

/// Tapa con `*` los valores sensibles de un cuerpo que llega a trozos.
///
/// Conserva la longitud para que los tamaños y las posiciones de la copia sigan siendo los del
/// cuerpo original. No valida el formato: con datos mal formados solo tapa de más o de menos.
#[derive(Debug)]
pub(super) struct Masker {
    state: State,
    /// Principio del nombre que se está leyendo, sin escapes y solo con sus caracteres ASCII: los demás
    /// no aparecen en ningún nombre sensible.
    name: Vec<u8>,
    /// Lo que se ha leído de un escape a medias.
    escape: Vec<u8>,
    /// Bytes leídos.
    position: u64,
    /// Tramos tapados, en orden.
    hidden: Vec<Range<u64>>,
}

#[derive(Clone, Copy, Debug)]
enum State {
    Json(Json),
    Form(Form),
}

#[derive(Clone, Copy, Debug)]
enum Json {
    Outside,
    /// Dentro de una cadena que puede ser el nombre de un campo.
    Text {
        escaped: bool,
    },
    /// Tras una cadena, que era un nombre si siguen dos puntos.
    AfterText,
    /// Tras un nombre sensible. Un objeto o una lista no se tapan, pero sí sus campos sensibles.
    Value,
    SecretText {
        escaped: bool,
    },
    SecretNumber,
}

#[derive(Clone, Copy, Debug)]
enum Form {
    Name,
    Value,
    Secret,
}

impl Masker {
    fn new(state: State) -> Self {
        Self {
            state,
            name: Vec::new(),
            escape: Vec::new(),
            position: 0,
            hidden: Vec::new(),
        }
    }

    /// Para JSON, o para texto en el que puede aparecer.
    pub(super) fn json_text() -> Self {
        Self::new(State::Json(Json::Outside))
    }

    /// Dónde puso los `*`: el original también puede llevarlos. `None` si son demasiados tramos.
    pub(super) fn into_hidden(self) -> Option<Vec<Range<u64>>> {
        (self.hidden.len() <= MAX_HIDDEN).then_some(self.hidden)
    }

    /// Salto entre dos líneas `data` de un evento SSE. Una cadena de JSON no puede seguir en la
    /// línea siguiente, así que unas comillas sin cerrar eran texto y no esconden lo que venga.
    pub(super) fn next_line(&mut self) {
        if matches!(self.state, State::Json(Json::Text { .. })) {
            self.state = State::Json(Json::Outside);
        }
    }

    pub(super) fn mask(&mut self, data: &mut [u8]) {
        for byte in data {
            let (state, secret) = match self.state {
                State::Json(state) => {
                    let (state, secret) = self.json(state, *byte);
                    (State::Json(state), secret)
                }
                State::Form(state) => {
                    let (state, secret) = self.form(state, *byte);
                    (State::Form(state), secret)
                }
            };
            self.state = state;
            if secret {
                *byte = b'*';
                self.note_hidden();
            }
            self.position = self.position.saturating_add(1);
        }
    }

    /// Anota un tramo más de los que caben para saber que hubo demasiados.
    fn note_hidden(&mut self) {
        let end = self.position.saturating_add(1);
        let has_room = self.hidden.len() <= MAX_HIDDEN;
        match self.hidden.last_mut() {
            Some(last) if last.end == self.position => last.end = end,
            _ if has_room => self.hidden.push(self.position..end),
            _ => {}
        }
    }

    /// Estado tras leer `byte` y si hay que taparlo.
    fn json(&mut self, state: Json, byte: u8) -> (Json, bool) {
        let blank = matches!(byte, b' ' | b'\t' | b'\r' | b'\n');
        match state {
            Json::Outside | Json::AfterText if byte == b'"' => {
                self.start_name();
                (Json::Text { escaped: false }, false)
            }
            Json::Outside => (Json::Outside, false),
            Json::Text { escaped: false } if byte == b'"' => (Json::AfterText, false),
            Json::Text { escaped } => {
                self.push_name(byte, next_in_json);
                let escaped = byte == b'\\' && !escaped;
                (Json::Text { escaped }, false)
            }
            Json::AfterText | Json::Value if blank => (state, false),
            Json::AfterText if byte == b':' && self.name_is_secret(&[]) => (Json::Value, false),
            Json::AfterText => (Json::Outside, false),
            Json::Value => match byte {
                b'"' => (Json::SecretText { escaped: false }, false),
                b'-' | b'0'..=b'9' => (Json::SecretNumber, true),
                _ => (Json::Outside, false),
            },
            Json::SecretText { escaped: false } if byte == b'"' => (Json::Outside, false),
            Json::SecretText { escaped } => {
                let escaped = byte == b'\\' && !escaped;
                (Json::SecretText { escaped }, true)
            }
            Json::SecretNumber => match byte {
                b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9' => (Json::SecretNumber, true),
                _ => (Json::Outside, false),
            },
        }
    }

    fn form(&mut self, state: Form, byte: u8) -> (Form, bool) {
        match (state, byte) {
            (_, b'&') => {
                self.start_name();
                (Form::Name, false)
            }
            (Form::Name, b'=') if self.name_is_secret(&FORM_SECRETS) => (Form::Secret, false),
            (Form::Name, b'=') => (Form::Value, false),
            (Form::Name, _) => {
                self.push_name(byte, next_in_form);
                (Form::Name, false)
            }
            (Form::Value, _) => (Form::Value, false),
            (Form::Secret, _) => (Form::Secret, true),
        }
    }

    fn start_name(&mut self) {
        self.name.clear();
        self.escape.clear();
    }

    /// Añade un byte al nombre. `next` separa el primer carácter según el formato.
    fn push_name(&mut self, byte: u8, next: NextChar) {
        // Se guarda un carácter más de los que caben para saber que el nombre se pasó.
        if self.name.len() > MAX_NAME {
            return;
        }
        self.escape.push(byte);
        while let Some((char, rest)) = next(&self.escape) {
            let read = self.escape.len().saturating_sub(rest.len());
            if char.is_ascii() {
                self.name.push(char);
            }
            self.escape.drain(..read);
        }
    }

    fn name_is_secret(&self, more: &[&str]) -> bool {
        // Un escape que se quedó a medias es parte del nombre tal cual.
        self.name.len() <= MAX_NAME
            && is_decoded_secret(&[&*self.name, &*self.escape].concat(), more)
    }
}

#[cfg(test)]
mod tests {
    use hyper::header::TRANSFER_ENCODING;

    use super::*;

    fn masked(content_type: &str, body: &str) -> String {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, content_type.parse().unwrap());
        let whole = {
            let BodyRedaction::Mask(mut masker) = BodyFormat::of(&headers).redaction() else {
                panic!("{content_type} no se tapa");
            };
            let mut data = body.as_bytes().to_vec();
            masker.mask(&mut data);
            data
        };
        // La red puede cortar el cuerpo en cualquier punto.
        let BodyRedaction::Mask(mut masker) = BodyFormat::of(&headers).redaction() else {
            unreachable!()
        };
        let mut bytes = body.as_bytes().to_vec();
        bytes.chunks_mut(1).for_each(|byte| masker.mask(byte));
        assert_eq!(whole, bytes);
        // Los tramos que anota son justo lo que tapó, cada uno entero.
        let hidden = masker.into_hidden().unwrap();
        assert!(hidden.windows(2).all(|pair| pair[0].end < pair[1].start));
        let mut expected = body.as_bytes().to_vec();
        for range in hidden {
            expected[range.start as usize..range.end as usize].fill(b'*');
        }
        assert_eq!(whole, expected);
        String::from_utf8(whole).unwrap()
    }

    #[test]
    fn too_many_hidden_values_are_not_noted() {
        for (count, noted) in [
            (MAX_HIDDEN, Some(MAX_HIDDEN)),
            (MAX_HIDDEN + 1, None),
            (MAX_HIDDEN * 4, None),
        ] {
            let mut masker = Masker::json_text();
            masker.mask(&mut r#"{"token":"a"}"#.repeat(count).into_bytes());
            assert_eq!(masker.into_hidden().map(|hidden| hidden.len()), noted);
        }
    }

    #[test]
    fn json_fields() {
        for (body, expected) in [
            (r#"{"a":{"password":"x"}}"#, r#"{"a":{"password":"*"}}"#),
            (r#"{"token":-1.5e3,"b":2}"#, r#"{"token":******,"b":2}"#),
            (r#"{"token":null}"#, r#"{"token":null}"#),
            (r#"{"token":{"secret":"x"}}"#, r#"{"token":{"secret":"*"}}"#),
            (r#"["token","password"]"#, r#"["token","password"]"#),
            (r#"{"a":"token","b":"c"}"#, r#"{"a":"token","b":"c"}"#),
            (r#"{"a\"":"b","token":"\\"}"#, r#"{"a\"":"b","token":"**"}"#),
            (r#"{"code":"E1","key":"k"}"#, r#"{"code":"E1","key":"k"}"#),
            (r#"{"token":"ñ"}"#, r#"{"token":"**"}"#),
            (r#"{"newPassword": "x"}"#, r#"{"newPassword": "*"}"#),
            // Lo que envían los clientes de GraphQL al abrir un WebSocket.
            (
                r#"{"Authorization":"a","authToken":"b","x-api-key":"c"}"#,
                r#"{"Authorization":"*","authToken":"*","x-api-key":"*"}"#,
            ),
            (r#"{"nextPageToken":"x"}"#, r#"{"nextPageToken":"x"}"#),
            // El mismo nombre escrito con escapes, que se conservan en la copia.
            (r#"{"to\u006ben":"x"}"#, r#"{"to\u006ben":"*"}"#),
            (
                r#"{"\u0054\u004F\u004b\u0065n":"x"}"#,
                r#"{"\u0054\u004F\u004b\u0065n":"*"}"#,
            ),
            (
                r#"{"api\/key":"x","to\nken":"y"}"#,
                r#"{"api\/key":"*","to\nken":"*"}"#,
            ),
            (
                r#"{"\u00e1token":"x","\u4e00":"y"}"#,
                r#"{"\u00e1token":"*","\u4e00":"y"}"#,
            ),
            // Escapes que no son válidos.
            (
                r#"{"to\u00ken":"x","\u":"y"}"#,
                r#"{"to\u00ken":"x","\u":"y"}"#,
            ),
            (
                "\"token\"\n{\"token\":\"x\"}",
                "\"token\"\n{\"token\":\"*\"}",
            ),
        ] {
            assert_eq!(masked("application/json", body), expected);
        }
    }

    /// El límite de los nombres no depende de cómo estén escritos.
    #[test]
    fn long_names_are_the_same_with_and_without_escapes() {
        let json = |byte: u8| format!("\\u{byte:04x}");
        let form = |byte: u8| format!("%{byte:02X}");
        for (padding, secret) in [
            (0, true),
            (128, true),
            (MAX_NAME - "Password".len(), true),
            (MAX_NAME, false),
        ] {
            let name = format!("{}Password", "a".repeat(padding));
            let value = if secret { "*" } else { "x" };
            let escaped: String = name.bytes().map(json).collect();
            // Lo que no es ASCII no cuenta, tampoco escrito de una forma o de otra.
            let accents =
                ["ñ", "\\u00f1", "\\ud83d\\ude00"].map(|char| char.repeat(MAX_NAME) + &name);
            for name in [&name, &escaped].into_iter().chain(&accents) {
                assert_eq!(
                    masked("application/json", &format!("{{\"{name}\":\"x\"}}")),
                    format!("{{\"{name}\":\"{value}\"}}")
                );
            }
            let escaped: String = name.bytes().map(form).collect();
            for name in [name, escaped] {
                assert_eq!(
                    masked(
                        "application/x-www-form-urlencoded",
                        &format!("{name}=x&b=y")
                    ),
                    format!("{name}={value}&b=y")
                );
            }
        }
    }

    #[test]
    fn form_fields() {
        let long = "x".repeat(MAX_NAME * 2);
        let body = format!(
            "user%5Bpassword%5D=a%20b&{long}=1&token&key=k=v&b=token&token[]=x&%toke%6e=y&%%6bey=z&toke%6=x&cod%e=y&%25ACCESS_TOKEN%25=secreto"
        );
        assert_eq!(
            masked("application/x-www-form-urlencoded; charset=utf-8", &body),
            format!(
                "user%5Bpassword%5D=*****&{long}=1&token&key=***&b=token&token[]=*&%toke%6e=*&%%6bey=*&toke%6=x&cod%e=*&%25ACCESS_TOKEN%25=*******"
            )
        );
    }

    /// Los nombres se siguen viendo y los tokens no, con las formas de enviarlos de servicios reales.
    #[test]
    fn websocket_subprotocols() {
        const HEX: &str = "0123456789abcdef0123456789abcdef";
        for visible in [
            "",
            "chat",
            "graphql-transport-ws, graphql-ws",
            "ocpp2.0.1, ocpp1.6",
            "v1.kernel.websocket.jupyter.org",
            "protobuf.reliable.webpubsub.azure.v1",
            "realtime, openai-beta.realtime-v1",
        ] {
            assert_eq!(subprotocols(visible, &mut false), visible);
        }
        for (list, expected) in [
            ("graphql-ws,Bearer,a.b", "graphql-ws, Bearer, [REDACTADO]"),
            ("access_token, a, chat", "access_token, [REDACTADO], chat"),
            ("Bearer a", "Bearer [REDACTADO]"),
            (
                "authorization, bearer, a",
                "authorization, [REDACTADO], [REDACTADO]",
            ),
            (
                "realtime, openai-insecure-api-key.sk-1",
                "realtime, openai-insecure-api-key.[REDACTADO]",
            ),
            (
                "base64url.bearer.authorization.k8s.io.YQ, base64.binary.k8s.io",
                "base64url.bearer.[REDACTADO], base64.binary.k8s.io",
            ),
            ("v1.token.websocket.jupyter.org.a", "v1.token.[REDACTADO]"),
            // Sin nada que lo anuncie, un token se reconoce por su aspecto.
            (HEX, "[REDACTADO]"),
            ("550e8400-e29b-41d4-a716-446655440000", "[REDACTADO]"),
            (
                "graphql-ws, header-eyJBdXRob3JpemF0aW9uIjoiYSJ9",
                "graphql-ws, [REDACTADO]",
            ),
        ] {
            assert_eq!(subprotocols(list, &mut false), expected, "{list}");
        }
        // La lista puede llegar en dos cabeceras.
        let mut awaiting = false;
        assert_eq!(subprotocols("chat, bearer", &mut awaiting), "chat, bearer");
        assert_eq!(subprotocols("a, chat", &mut awaiting), "[REDACTADO], chat");
    }

    #[test]
    fn the_selected_subprotocol_is_compared_with_the_requested_ones() {
        for (requested, selected, expected) in [
            (&["chat, bearer, [REDACTADO]"][..], "chat", "chat"),
            (&["chat, bearer, [REDACTADO]"], "a", "[REDACTADO]"),
            (&["chat, bearer", "[REDACTADO]"], "a", "[REDACTADO]"),
            (&["api-key.[REDACTADO]"], "api-key.a", "[REDACTADO]"),
            // Uno que nadie pidió es un error del servidor que conviene ver.
            (&["chat"], "otro", "otro"),
            (&[], "otro", "otro"),
        ] {
            assert_eq!(
                selected_subprotocol(requested.iter().copied(), selected),
                expected,
                "{requested:?}"
            );
        }
    }

    /// Un JWT se reconoce aunque el parámetro tenga cualquier nombre.
    #[test]
    fn url_tokens() {
        assert_eq!(
            url("/graphql?header=eyJBIjoxfQ==&payload=e30=&ticket=eyJhbGci.a.b"),
            format!("/graphql?header={REDACTED}&payload=e30=&ticket={REDACTED}")
        );
        assert_eq!(
            url("/mqtt?X-Amz-Date=1&X-Amz-Signature=a&X-Amz-Security-Token=b"),
            format!(
                "/mqtt?X-Amz-Date=1&X-Amz-Signature={REDACTED}&X-Amz-Security-Token={REDACTED}"
            )
        );
    }

    #[test]
    fn url_fragments_with_a_route() {
        assert_eq!(
            url("https://a.example/#/cb?token=x&b=1"),
            format!("https://a.example/#/cb?token={REDACTED}&b=1")
        );
        assert_eq!(url("/a=token/%zz"), "/a=token/%zz");
        assert_eq!(url("/?%zz=1&%=2&%4"), "/?%zz=1&%=2&%4");
    }

    /// Un `%` suelto no puede esconder las letras que lo siguen.
    #[test]
    fn invalid_percent_escapes_do_not_hide_names() {
        for name in ["%token", "a%gpassword", "%%74oken"] {
            assert_eq!(
                url(&format!("/?{name}=secreto&b=1")),
                format!("/?{name}={REDACTED}&b=1")
            );
            assert_eq!(
                masked(
                    "application/x-www-form-urlencoded",
                    &format!("{name}=secreto&b=1")
                ),
                format!("{name}=*******&b=1")
            );
        }
    }

    #[test]
    fn url_credentials() {
        for (original, expected) in [
            (
                "https://ana:clave@a.example:8443/x?y=1",
                "https://[REDACTADO]@a.example:8443/x?y=1",
            ),
            ("ftp://ana@a.example", "ftp://[REDACTADO]@a.example"),
            // La contraseña puede llevar arrobas sin codificar: el host va tras la última.
            (
                "https://ana:cl@ve@a.example?token=x#code=y",
                "https://[REDACTADO]@a.example?token=[REDACTADO]#code=[REDACTADO]",
            ),
        ] {
            assert_eq!(url(original), expected);
        }
        // Estas arrobas no separan credenciales.
        for same in [
            "https://a.example/@ana",
            "https://a.example?correo=ana@b.example",
            "https://a.example#ana@b.example",
            "/salir?a=https://b.example&correo=ana@c.example",
            "mailto:ana@a.example",
        ] {
            assert_eq!(url(same), same);
        }
    }

    #[test]
    fn repeated_content_types() {
        const JSON: &str = "application/json";
        const FORM: &str = "application/x-www-form-urlencoded";
        let redaction = |types: &[&str], encoding: Option<&str>| {
            let mut headers = HeaderMap::new();
            for value in types {
                headers.append(CONTENT_TYPE, value.parse().unwrap());
            }
            if let Some(encoding) = encoding {
                headers.insert(CONTENT_ENCODING, encoding.parse().unwrap());
            }
            match BodyFormat::of(&headers).redaction() {
                BodyRedaction::Unneeded => "guardar",
                BodyRedaction::Impossible => "descartar",
                BodyRedaction::Mask(masker) => match masker.state {
                    State::Json(_) => "json",
                    State::Form(_) => "formulario",
                },
            }
        };
        for (types, expected) in [
            (&["text/plain", JSON][..], "json"),
            (&[JSON, "text/plain"], "json"),
            (&["text/plain", FORM], "formulario"),
            (&[JSON, "application/problem+json; charset=utf-8"], "json"),
            (&[JSON, FORM], "descartar"),
            (&[FORM, "text/plain", JSON], "descartar"),
            (&["text/plain", "image/png"], "guardar"),
            (&["Text/Event-Stream;charset=utf-8"], "json"),
            (&["text/event-stream", FORM], "descartar"),
            (&["text/event-stream", JSON], "descartar"),
            // Un intermediario puede juntar las cabeceras en una.
            (&["application/json, text/plain"], "json"),
            (&["text/plain;, Application/JSON ;x=1"], "json"),
            (&["application/json,text/event-stream"], "descartar"),
            // Una coma entre comillas no separa nada.
            (
                &[r#"application/json; note="a, text/event-stream, b""#],
                "json",
            ),
            (&[r#"text/plain; note="\", application/json""#], "guardar"),
            (
                &[r#"text/plain; note="a, text/html"; x=1, application/json"#],
                "json",
            ),
            // Si no se cierran, o no están donde deben, puede separarlos cualquiera.
            (&[r#"text/plain; note="a, application/json"#], "json"),
            (&[r#"text/plain; note=a"b, application/json, c""#], "json"),
            (&["text/plain; charset, , application/json"], "json"),
            (
                &["application/json, application/x-www-form-urlencoded"],
                "descartar",
            ),
        ] {
            assert_eq!(redaction(types, None), expected, "{types:?}");
        }
        assert_eq!(redaction(&["text/plain", JSON], Some("br")), "descartar");
        assert_eq!(redaction(&["text/plain"], Some("br")), "guardar");

        // Comprimido solo para la transferencia, tampoco se puede leer.
        for (coding, expected) in [("chunked", false), ("gzip, chunked", true)] {
            let mut headers = HeaderMap::new();
            headers.insert(CONTENT_TYPE, JSON.parse().unwrap());
            headers.insert(TRANSFER_ENCODING, coding.parse().unwrap());
            let impossible = matches!(
                BodyFormat::of(&headers).redaction(),
                BodyRedaction::Impossible
            );
            assert_eq!(impossible, expected, "{coding}");
        }
    }
}
