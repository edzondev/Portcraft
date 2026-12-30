//! Contrato de la redacción: los secretos de la URL y de los cuerpos no llegan a la captura, pero
//! el cliente y el origen los reciben intactos.

use std::{fs, path::Path, time::Duration};

use proxy_core::{
    BodyPolicy, CaptureConfig, CaptureEvent, CaptureStore, ExchangeDetail, Header, Proxy,
    ProxyConfig,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

/// Reenvía una petición y devuelve lo capturado, después de comprobar que el tráfico no cambia.
async fn capture(
    test: &str,
    adjust: impl FnOnce(&mut CaptureConfig),
    path: &str,
    (request_headers, request_body): (&str, &[u8]),
    (response_headers, response_body): (&str, &[u8]),
) -> ExchangeDetail {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
    let _ = fs::remove_dir_all(&directory);
    let mut config = CaptureConfig {
        directory,
        ..CaptureConfig::default()
    };
    adjust(&mut config);
    let store = CaptureStore::open(config).await.unwrap();
    let proxy = Proxy::start_with(
        LOOPBACK.parse().unwrap(),
        ProxyConfig::default(),
        store.clone(),
    )
    .await
    .unwrap();
    let mut events = store.subscribe();

    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut response = format!(
        "HTTP/1.1 200 OK\r\n{response_headers}Connection: close\r\nContent-Length: {}\r\n\r\n",
        response_body.len()
    )
    .into_bytes();
    response.extend_from_slice(response_body);
    let body_len = request_body.len();
    let origin = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
        let mut body = vec![0; body_len];
        stream.read_exact(&mut body).await.unwrap();
        stream.write_all(&response).await.unwrap();
        (String::from_utf8(head).unwrap(), body)
    });

    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let head = format!(
        "POST http://{addr}{path} HTTP/1.1\r\nHost: {addr}\r\n{request_headers}\
         Connection: close\r\nContent-Length: {body_len}\r\n\r\n"
    );
    client.write_all(head.as_bytes()).await.unwrap();
    client.write_all(request_body).await.unwrap();
    let mut received = Vec::new();
    timeout(LIMIT, client.read_to_end(&mut received))
        .await
        .expect("el proxy no cerró la conexión")
        .unwrap();
    assert!(received.ends_with(response_body), "se alteró la respuesta");
    let (head, body) = origin.await.unwrap();
    assert!(head.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
    assert_eq!(body, request_body, "se alteró la petición");

    let started = timeout(LIMIT, events.recv()).await.unwrap().unwrap();
    let ended = timeout(LIMIT, events.recv()).await.unwrap().unwrap();
    let (CaptureEvent::Started(started), CaptureEvent::Completed(ended)) = (started, ended) else {
        panic!("el intercambio no se completó");
    };
    let detail = store.get_detail(ended.id).unwrap();
    assert_eq!(started.path, detail.summary.path);
    detail
}

async fn path(test: &str, path: &str) -> String {
    capture(test, |_| {}, path, ("", b""), ("", b""))
        .await
        .summary
        .path
}

#[tokio::test]
async fn sensitive_query_parameters_are_redacted() {
    assert_eq!(
        path("query", "/?access_token=secreto&page=2").await,
        "/?access_token=[REDACTADO]&page=2"
    );
    // Mayúsculas, codificación, valores vacíos, repetidos o con signos raros.
    assert_eq!(
        path(
            "query_variants",
            "/cb?CODE=a&code=b?c=d&api%5Fkey=e&Sig=&key&monkey=1&codec=2&a=token&password=x=y"
        )
        .await,
        "/cb?CODE=[REDACTADO]&code=[REDACTADO]&api%5Fkey=[REDACTADO]&Sig=[REDACTADO]&key\
         &monkey=1&codec=2&a=token&password=[REDACTADO]"
    );
    for name in [
        "refresh_token",
        "id_token",
        "token",
        "apikey",
        "key",
        "secret",
        "signature",
    ] {
        assert_eq!(
            path(&format!("query_{name}"), &format!("/?{name}=valor")).await,
            format!("/?{name}=[REDACTADO]")
        );
    }
}

/// Un `%` que no forma un escape válido no puede esconder el nombre que lo sigue.
#[tokio::test]
async fn invalid_percent_escapes_do_not_hide_secrets() {
    let form = "%token=secreto&a%gpassword=secreto&%%74oken=secreto&b%=1";
    let detail = capture(
        "invalid_escapes",
        |_| {},
        &format!("/?{form}"),
        (FORM.0, form.as_bytes()),
        ("", b""),
    )
    .await;
    assert_eq!(
        detail.summary.path,
        "/?%token=[REDACTADO]&a%gpassword=[REDACTADO]&%%74oken=[REDACTADO]&b%=1"
    );
    assert_eq!(
        detail.request_body.preview(),
        b"%token=*******&a%gpassword=*******&%%74oken=*******&b%=1"
    );
}

/// El código de un callback OAuth viaja antes en `Location` y después en `Referer`.
#[tokio::test]
async fn urls_in_headers_are_redacted() {
    let detail = capture(
        "url_headers",
        |_| {},
        "/",
        ("Referer: https://app.example/cb?code=abc&state=1\r\n", b""),
        (
            "Location: https://app.example/cb?state=1#access_token=abc&x=1\r\n",
            b"",
        ),
    )
    .await;
    assert!(detail.request_headers.contains(&Header {
        name: "referer".into(),
        value: "https://app.example/cb?code=[REDACTADO]&state=1".into(),
    }));
    assert!(detail.response_headers.contains(&Header {
        name: "location".into(),
        value: "https://app.example/cb?state=1#access_token=[REDACTADO]&x=1".into(),
    }));
}

/// `https://usuario:clave@host/` es una credencial aunque no haya nada que tapar en la query.
#[tokio::test]
async fn credentials_in_header_urls_are_redacted() {
    let detail = capture(
        "url_credentials",
        |_| {},
        "/",
        (
            "Referer: https://ana:s3creto@app.example/cb?code=abc&state=1\r\n",
            b"",
        ),
        ("Location: https://ana:s3creto@app.example:8443/\r\n", b""),
    )
    .await;
    assert!(detail.request_headers.contains(&Header {
        name: "referer".into(),
        value: "https://[REDACTADO]@app.example/cb?code=[REDACTADO]&state=1".into(),
    }));
    assert!(detail.response_headers.contains(&Header {
        name: "location".into(),
        value: "https://[REDACTADO]@app.example:8443/".into(),
    }));
    assert!(!format!("{detail:?}").contains("s3creto"), "{detail:?}");
}

#[tokio::test]
async fn query_redaction_can_be_disabled() {
    let detail = capture(
        "query_disabled",
        |config| config.redact_secrets = false,
        "/?token=visible",
        ("", b""),
        ("", b""),
    )
    .await;
    assert_eq!(detail.summary.path, "/?token=visible");
}

const FORM: (&str, &[u8]) = (
    "Content-Type: application/x-www-form-urlencoded\r\n",
    b"user=ana&password=abc&code=1234",
);
const JSON: (&str, &[u8]) = (
    "Content-Type: application/json; charset=utf-8\r\n",
    br#"{"accessToken" : "a\"b", "code": "E1", "id": 7}"#,
);

/// Por defecto se tapan los campos de JSON y formularios sin cambiar la longitud del cuerpo.
#[tokio::test]
async fn sensitive_body_fields_are_masked_by_default() {
    let detail = capture("body_default", |_| {}, "/", FORM, JSON).await;
    assert_eq!(
        detail.request_body.preview(),
        b"user=ana&password=***&code=****"
    );
    assert_eq!(
        detail.response_body.preview(),
        br#"{"accessToken" : "****", "code": "E1", "id": 7}"#
    );
    assert!(!detail.request_body.is_truncated() && !detail.response_body.is_truncated());
    assert_eq!(detail.response_body.size(), JSON.1.len() as u64);
}

/// Un secreto que cae entre dos bloques de SQLite no puede quedar a medias.
#[tokio::test]
async fn secrets_across_storage_blocks_are_masked() {
    let padding = "x".repeat(64 * 1024 - 30);
    let body = format!(
        r#"{{"padding":"{padding}","password":"{}"}}"#,
        "s".repeat(100)
    );
    let headers = "Content-Type: application/problem+json\r\n";
    let detail = capture(
        "body_blocks",
        |_| {},
        "/",
        ("", b""),
        (headers, body.as_bytes()),
    )
    .await;
    let stored = detail.response_body.read(0, usize::MAX).await.unwrap();
    assert_eq!(
        String::from_utf8(stored).unwrap(),
        body.replace(&"s".repeat(100), &"*".repeat(100))
    );
}

/// Comprimido no se puede saber qué contiene, así que se guarda el tamaño y no los datos.
#[tokio::test]
async fn compressed_json_is_not_stored_when_redacting() {
    let gzip = (
        "Content-Type: application/json\r\nContent-Encoding: gzip\r\n",
        &b"\x1f\x8b\x08\x00opaco"[..],
    );
    let detail = capture("body_gzip", |_| {}, "/", ("", b""), gzip).await;
    assert_eq!(detail.response_body.size(), gzip.1.len() as u64);
    assert!(detail.response_body.preview().is_empty());
    assert!(detail.response_body.is_truncated());

    let full = |config: &mut CaptureConfig| config.bodies = BodyPolicy::Full;
    let detail = capture("body_gzip_full", full, "/", ("", b""), gzip).await;
    assert_eq!(detail.response_body.preview(), gzip.1);
}

/// Con varios `Content-Type` cada programa hace caso a uno distinto, así que cuentan todos.
#[tokio::test]
async fn repeated_content_types_do_not_hide_secrets() {
    let form = format!("Content-Type: text/plain\r\n{}", FORM.0);
    let json = format!("Content-Type: text/plain\r\n{}", JSON.0);
    let detail = capture(
        "body_repeated_type",
        |_| {},
        "/",
        (&form, FORM.1),
        (&json, JSON.1),
    )
    .await;
    assert_eq!(
        detail.request_body.preview(),
        b"user=ana&password=***&code=****"
    );
    assert_eq!(
        detail.response_body.preview(),
        br#"{"accessToken" : "****", "code": "E1", "id": 7}"#
    );

    // Si puede ser las dos cosas, no se sabe qué tapar.
    let both = format!("{}{}", JSON.0, FORM.0);
    let detail = capture(
        "body_conflicting_type",
        |_| {},
        "/",
        (&both, FORM.1),
        (&both, JSON.1),
    )
    .await;
    for (body, sent) in [(detail.request_body, FORM), (detail.response_body, JSON)] {
        assert_eq!(body.size(), sent.1.len() as u64);
        assert!(body.preview().is_empty() && body.is_truncated());
    }
}

#[tokio::test]
async fn body_policy_is_configurable() {
    let full = |config: &mut CaptureConfig| config.bodies = BodyPolicy::Full;
    let detail = capture("body_full", full, "/", FORM, JSON).await;
    assert_eq!(detail.request_body.preview(), FORM.1);
    assert_eq!(detail.response_body.preview(), JSON.1);

    let omit = |config: &mut CaptureConfig| config.bodies = BodyPolicy::Omit;
    let detail = capture("body_omit", omit, "/", FORM, JSON).await;
    for (body, sent) in [(detail.request_body, FORM), (detail.response_body, JSON)] {
        assert_eq!(body.size(), sent.1.len() as u64);
        assert!(body.preview().is_empty() && body.is_truncated());
    }
}
