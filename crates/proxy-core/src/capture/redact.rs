//! Tapa credenciales en las URL y en los cuerpos que se guardan.

use std::borrow::Cow;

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

/// Un `%` sin dos dígitos hexadecimales detrás se queda como está y no se lleva lo que lo sigue.
fn percent_decode(mut text: &[u8]) -> Vec<u8> {
    let digit = |byte: u8| char::from(byte).to_digit(16);
    let mut decoded = Vec::with_capacity(text.len());
    while let [byte, rest @ ..] = text {
        let escape = match text {
            [b'%', high, low, rest @ ..] => digit(*high)
                .zip(digit(*low))
                .and_then(|(high, low)| u8::try_from(high * 16 + low).ok())
                .map(|byte| (byte, rest)),
            _ => None,
        };
        let (byte, rest) = escape.unwrap_or((*byte, rest));
        decoded.push(byte);
        text = rest;
    }
    decoded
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
    /// Está comprimido, o las cabeceras dicen que es JSON y también un formulario: no se puede saber
    /// qué hay que tapar.
    Impossible,
}

pub(super) fn body(headers: &HeaderMap) -> BodyRedaction {
    let (mut json, mut form) = (false, false);
    // Solo debería haber un tipo, pero pueden llegar varios, en cabeceras distintas o juntos en una,
    // y cada programa hace caso a uno (RFC 9110 §8.3). Cuentan todos.
    for content_type in headers
        .get_all(CONTENT_TYPE)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
    {
        let name = content_type
            .split(|byte| *byte == b';')
            .next()
            .unwrap_or_default()
            .trim_ascii()
            .to_ascii_lowercase();
        // También `application/problem+json` y `application/x-ndjson`.
        json |= name.ends_with(b"json");
        form |= name == b"application/x-www-form-urlencoded";
    }
    let compressed = headers
        .get_all(CONTENT_ENCODING)
        .iter()
        .any(|encoding| !encoding.as_bytes().eq_ignore_ascii_case(b"identity"));
    let state = match (json, form) {
        (false, false) => return BodyRedaction::Unneeded,
        (true, false) if !compressed => State::Json(Json::Outside),
        (false, true) if !compressed => State::Form(Form::Name),
        _ => return BodyRedaction::Impossible,
    };
    BodyRedaction::Mask(Masker {
        state,
        name: Vec::new(),
    })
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
            match super::body(&headers) {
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
            // Un intermediario puede juntar las cabeceras en una.
            (&["application/json, text/plain"], "json"),
            (
                &["application/json, application/x-www-form-urlencoded"],
                "descartar",
            ),
        ] {
            assert_eq!(redaction(types, None), expected, "{types:?}");
        }
        assert_eq!(redaction(&["text/plain", JSON], Some("br")), "descartar");
        assert_eq!(redaction(&["text/plain"], Some("br")), "guardar");
    }
}
