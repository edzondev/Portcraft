//! Tapa credenciales en las URL y en los cuerpos que se guardan.

use hyper::{
    HeaderMap,
    header::{CONTENT_ENCODING, CONTENT_TYPE},
};

use super::REDACTED;

/// Nombres que casi siempre llevan una credencial, en minúsculas y sin separadores. Las contraseñas
/// van aparte porque su nombre varía mucho: `newPassword`, `password_confirmation`…
const SECRETS: [&str; 7] = [
    "accesstoken",
    "refreshtoken",
    "idtoken",
    "token",
    "apikey",
    "secret",
    "clientsecret",
];

/// Solo en URL y formularios: en JSON, `code` suele ser un código de error y `key`, una clave de
/// lista, y taparlos dejaría inservible la mayoría de las respuestas.
const FORM_SECRETS: [&str; 4] = ["code", "key", "sig", "signature"];

/// Un nombre de más bytes no se examina. Sobra incluso para los anteriores codificados como `%XX`.
const MAX_NAME: usize = 128;

/// `access_token`, `accessToken` y `access%5Ftoken` son el mismo nombre. En `user[password]` y
/// `token[]` cuenta cada parte por separado.
fn is_secret(name: &[u8], more: &[&str]) -> bool {
    percent_decode(name)
        .split(|byte| matches!(byte, b'[' | b']'))
        .any(|part| {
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

fn percent_decode(text: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::with_capacity(text.len());
    let mut bytes = text.iter().copied();
    while let Some(byte) = bytes.next() {
        let mut digit = || char::from(bytes.next()?).to_digit(16);
        decoded.push(if byte == b'%' {
            digit()
                .zip(digit())
                .and_then(|(high, low)| u8::try_from(high * 16 + low).ok())
                .unwrap_or(byte)
        } else {
            byte
        });
    }
    decoded
}

/// Sustituye los valores sensibles de la query y del fragmento; el resto queda igual.
pub(super) fn url(url: &str) -> String {
    let Some(start) = url.find(['?', '#']) else {
        return url.to_owned();
    };
    let (base, params) = url.split_at(start.saturating_add(1));
    let mut redacted = base.to_owned();
    for piece in params.split_inclusive(['&', '#']) {
        let param = piece.trim_end_matches(['&', '#']);
        match param.split_once('=') {
            // Un fragmento puede llevar su propia ruta: `#/callback?token=…`.
            Some((name, _))
                if is_secret(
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

/// Qué hacer con un cuerpo cuando se tapan los secretos.
pub(super) enum BodyRedaction {
    /// No es JSON ni un formulario.
    Unneeded,
    Mask(Masker),
    /// Es JSON o un formulario, pero comprimido: no se puede saber qué contiene.
    Impossible,
}

pub(super) fn body(headers: &HeaderMap) -> BodyRedaction {
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    // También `application/problem+json` y `application/x-ndjson`.
    let state = if content_type.ends_with("json") {
        State::Json(Json::Outside)
    } else if content_type == "application/x-www-form-urlencoded" {
        State::Form(Form::Name)
    } else {
        return BodyRedaction::Unneeded;
    };
    let compressed = headers
        .get_all(CONTENT_ENCODING)
        .iter()
        .any(|encoding| !encoding.as_bytes().eq_ignore_ascii_case(b"identity"));
    if compressed {
        BodyRedaction::Impossible
    } else {
        BodyRedaction::Mask(Masker {
            state,
            name: Vec::new(),
        })
    }
}

/// Tapa con `*` los valores sensibles de un cuerpo que llega a trozos.
///
/// Conserva la longitud para que los tamaños y las posiciones de la copia sigan siendo los del
/// cuerpo original. No valida el formato: con datos mal formados solo tapa de más o de menos.
#[derive(Debug)]
pub(super) struct Masker {
    state: State,
    /// Principio del nombre que se está leyendo.
    name: Vec<u8>,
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
            }
        }
    }

    /// Estado tras leer `byte` y si hay que taparlo.
    fn json(&mut self, state: Json, byte: u8) -> (Json, bool) {
        let blank = matches!(byte, b' ' | b'\t' | b'\r' | b'\n');
        match state {
            Json::Outside | Json::AfterText if byte == b'"' => {
                self.name.clear();
                (Json::Text { escaped: false }, false)
            }
            Json::Outside => (Json::Outside, false),
            Json::Text { escaped: false } if byte == b'"' => (Json::AfterText, false),
            Json::Text { escaped } => {
                self.push_name(byte);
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
                self.name.clear();
                (Form::Name, false)
            }
            (Form::Name, b'=') if self.name_is_secret(&FORM_SECRETS) => (Form::Secret, false),
            (Form::Name, b'=') => (Form::Value, false),
            (Form::Name, _) => {
                self.push_name(byte);
                (Form::Name, false)
            }
            (Form::Value, _) => (Form::Value, false),
            (Form::Secret, _) => (Form::Secret, true),
        }
    }

    /// Guarda un byte más de los que caben para saber que el nombre se pasó.
    fn push_name(&mut self, byte: u8) {
        if self.name.len() <= MAX_NAME {
            self.name.push(byte);
        }
    }

    fn name_is_secret(&self, more: &[&str]) -> bool {
        self.name.len() <= MAX_NAME && is_secret(&self.name, more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn masked(content_type: &str, body: &str) -> String {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, content_type.parse().unwrap());
        let whole = {
            let BodyRedaction::Mask(mut masker) = super::body(&headers) else {
                panic!("{content_type} no se tapa");
            };
            let mut data = body.as_bytes().to_vec();
            masker.mask(&mut data);
            data
        };
        // La red puede cortar el cuerpo en cualquier punto.
        let BodyRedaction::Mask(mut masker) = super::body(&headers) else {
            unreachable!()
        };
        let mut bytes = body.as_bytes().to_vec();
        bytes.chunks_mut(1).for_each(|byte| masker.mask(byte));
        assert_eq!(whole, bytes);
        String::from_utf8(whole).unwrap()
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
            (r#"{"nextPageToken":"x"}"#, r#"{"nextPageToken":"x"}"#),
            (
                "\"token\"\n{\"token\":\"x\"}",
                "\"token\"\n{\"token\":\"*\"}",
            ),
        ] {
            assert_eq!(masked("application/json", body), expected);
        }
    }

    #[test]
    fn form_fields() {
        let long = "x".repeat(MAX_NAME * 2);
        let body = format!("user%5Bpassword%5D=a%20b&{long}=1&token&key=k=v&b=token&token[]=x");
        assert_eq!(
            masked("application/x-www-form-urlencoded; charset=utf-8", &body),
            format!("user%5Bpassword%5D=*****&{long}=1&token&key=***&b=token&token[]=*")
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
}
