//! Casos límite del reenvío HTTP. Usan sockets directos para ver los bytes que cruzan el proxy.

use std::{net::SocketAddr, time::Duration};

use proxy_core::{CaptureConfig, CaptureStore, Proxy, ProxyConfig};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    task::JoinHandle,
    time::{sleep, timeout},
};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

async fn start_proxy() -> Proxy {
    Proxy::start(LOOPBACK.parse().unwrap()).await.unwrap()
}

async fn start_with(config: ProxyConfig) -> Proxy {
    let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
    Proxy::start_with(LOOPBACK.parse().unwrap(), config, store)
        .await
        .unwrap()
}

/// Lee hasta que lo recibido termina en `end`.
async fn read_until(stream: &mut TcpStream, end: &str) -> String {
    let mut received = Vec::new();
    timeout(LIMIT, async {
        while !received.ends_with(end.as_bytes()) {
            let byte = stream
                .read_u8()
                .await
                .expect("conexión cerrada antes de tiempo");
            received.push(byte);
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no llegó {end:?}: {:?}", String::from_utf8_lossy(&received)));
    String::from_utf8(received).unwrap()
}

/// Origen de una sola conexión: lee hasta `request_end`, responde y cierra.
async fn origin(
    request_end: &'static str,
    response: &'static str,
) -> (SocketAddr, JoinHandle<String>) {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let request = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_until(&mut stream, request_end).await;
        stream.write_all(response.as_bytes()).await.unwrap();
        request
    });
    (addr, request)
}

/// Envía `request` y lee la respuesta hasta que el proxy cierra la conexión.
async fn exchange(proxy: &Proxy, request: &str) -> String {
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    client.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(LIMIT, client.read_to_string(&mut response))
        .await
        .expect("el proxy no cerró la conexión")
        .unwrap();
    response
}

#[tokio::test]
async fn only_connection_headers_are_removed() {
    let (addr, seen) = origin(
        "\r\n\r\n",
        "HTTP/1.1 200 OK\r\nSet-Cookie: a=1\r\nset-cookie: b=2\r\nKeep-Alive: timeout=5\r\nProxy-Authenticate: Basic\r\nContent-Length: 2\r\n\r\nok",
    )
    .await;
    let proxy = start_proxy().await;

    let response = exchange(
        &proxy,
        &format!(
            "GET http://user:pass@{addr}/a%20b?x=1&x=2 HTTP/1.1\r\nHost: otro.example\r\nX-RaRo: 1\r\n\
             Accept: a\r\nAccept: b\r\nX-Salto: 1\r\nProxy-Connection: keep-alive\r\n\
             Proxy-Authorization: Basic c2VjcmV0bw==\r\nConnection: close, x-salto\r\n\r\n"
        ),
    )
    .await;

    assert_eq!(
        seen.await.unwrap(),
        format!(
            "GET /a%20b?x=1&x=2 HTTP/1.1\r\nHost: {addr}\r\nX-RaRo: 1\r\nAccept: a\r\nAccept: b\r\n\r\n"
        )
    );
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(
        response.contains("Set-Cookie: a=1\r\nset-cookie: b=2\r\n"),
        "{response}"
    );
    assert!(!response.contains("Keep-Alive"), "{response}");
    assert!(!response.contains("Proxy-Authenticate"), "{response}");
    assert!(!response.to_lowercase().contains("\r\ndate:"), "{response}");
    assert!(response.ends_with("\r\n\r\nok"), "{response}");
}

/// Un GET con cuerpo es raro pero válido; perderlo sería alterar el tráfico sin avisar.
#[tokio::test]
async fn chunked_body_arrives_even_on_get() {
    let (addr, seen) = origin("0\r\n\r\n", "HTTP/1.1 204 No Content\r\n\r\n").await;
    let proxy = start_proxy().await;

    let response = exchange(
        &proxy,
        &format!(
            "GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\
             Transfer-Encoding: chunked\r\n\r\n4\r\nhola\r\n0\r\n\r\n"
        ),
    )
    .await;

    assert!(
        seen.await
            .unwrap()
            .ends_with("\r\n\r\n4\r\nhola\r\n0\r\n\r\n")
    );
    assert!(response.starts_with("HTTP/1.1 204 "), "{response}");
}

/// Un origen HTTP/1.0 marca el final del cuerpo cerrando la conexión.
#[tokio::test]
async fn body_delimited_by_close_arrives_complete() {
    let (addr, _seen) = origin("\r\n\r\n", "HTTP/1.0 200 OK\r\n\r\nhasta el cierre").await;
    let proxy = start_proxy().await;

    let response = exchange(
        &proxy,
        &format!("GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
    )
    .await;

    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(
        response.contains("\r\nhasta el cierre\r\n") && response.ends_with("\r\n0\r\n\r\n"),
        "{response}"
    );
}

/// El cliente tiene que poder distinguir un cuerpo cortado de uno completo.
#[tokio::test]
async fn truncated_response_does_not_look_complete() {
    let (addr, _seen) = origin(
        "\r\n\r\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nmedio\r\n",
    )
    .await;
    let proxy = start_proxy().await;

    let response = exchange(
        &proxy,
        &format!("GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\n\r\n"),
    )
    .await;

    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(!response.ends_with("0\r\n\r\n"), "{response}");
}

#[tokio::test]
async fn unforwardable_requests_get_an_error_response() {
    // Atado y sin escuchar: si solo se cerrara, el puerto podría acabar en el origen de otro test.
    let reserved = TcpSocket::new_v4().unwrap();
    reserved.bind(LOOPBACK.parse().unwrap()).unwrap();
    let closed = reserved.local_addr().unwrap();
    let proxy = start_proxy().await;

    for (target, status) in [
        ("GET /sin-origen".to_owned(), 400),
        ("GET https://example.com/".to_owned(), 400),
        ("CONNECT sin-puerto".to_owned(), 400),
        (format!("CONNECT {closed}"), 502),
        (format!("GET http://{closed}/"), 502),
    ] {
        let request = format!("{target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        let response = exchange(&proxy, &request).await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status} ")),
            "{target}: {response}"
        );
    }
}

/// Un stream SSE llega evento a evento y, como no termina nunca, no puede impedir el cierre.
#[tokio::test]
async fn events_are_streamed_and_do_not_block_shutdown() {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_until(&mut stream, "\r\n\r\n").await;
        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: 1\n\n";
        stream.write_all(head.as_bytes()).await.unwrap();
        // El origen sigue abierto: solo termina cuando el proxy corta su conexión.
        let _ = stream.read(&mut [0; 1]).await;
    });
    let proxy = start_proxy().await;
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!("GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\n\r\n");
    client.write_all(request.as_bytes()).await.unwrap();

    read_until(&mut client, "data: 1\n\n").await;
    timeout(LIMIT, proxy.shutdown())
        .await
        .expect("shutdown espera a un stream que no termina")
        .unwrap();

    timeout(LIMIT, origin)
        .await
        .expect("el proxy dejó abierta la conexión con el origen")
        .unwrap();
}

#[tokio::test]
async fn dropping_the_proxy_releases_the_port() {
    let proxy = start_proxy().await;
    let addr = proxy.local_addr();
    drop(proxy);

    timeout(LIMIT, async {
        while TcpListener::bind(addr).await.is_err() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("el puerto sigue ocupado");
}

/// Cerrar la aplicación no puede esperar al plazo de las respuestas en curso si no hay ninguna.
#[tokio::test]
async fn idle_connections_close_immediately() {
    let (addr, _seen) = origin("\r\n\r\n", "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await;
    let proxy = start_proxy().await;
    let _never_used = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!("GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\n\r\n");
    client.write_all(request.as_bytes()).await.unwrap();
    read_until(&mut client, "\r\n\r\nok").await;

    timeout(Duration::from_secs(1), proxy.shutdown())
        .await
        .expect("shutdown espera a conexiones sin peticiones en curso")
        .unwrap();
}

/// Sin plazo, un origen que acepta y calla retendría la petición hasta cerrar el proxy.
#[tokio::test]
async fn silent_origin_gets_504_and_leaves_nothing_running() {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_until(&mut stream, "\r\n\r\n").await;
        // Nunca responde: esta lectura solo termina si el proxy cierra su conexión.
        stream.read(&mut [0; 1]).await
    });
    let proxy = start_with(ProxyConfig {
        response_timeout: Duration::from_millis(200),
        ..ProxyConfig::default()
    })
    .await;
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let request = format!("GET http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\n\r\n");
    client.write_all(request.as_bytes()).await.unwrap();

    let head = read_until(&mut client, "\r\n\r\n").await;
    assert!(head.starts_with("HTTP/1.1 504 "), "{head}");
    let closed = timeout(LIMIT, origin)
        .await
        .expect("el proxy dejó abierta la conexión con el origen")
        .unwrap();
    assert!(!matches!(closed, Ok(1..)), "{closed:?}");
    // Con una petición aún viva, el cierre tardaría los 2 segundos de gracia.
    timeout(Duration::from_secs(1), proxy.shutdown())
        .await
        .expect("quedó una tarea en curso")
        .unwrap();
}

/// El plazo mide la espera al origen: una subida más larga que él no se puede cortar.
#[tokio::test]
async fn slow_uploads_do_not_count_as_a_silent_origin() {
    let (addr, _seen) = origin("fin", "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await;
    let proxy = start_with(ProxyConfig {
        response_timeout: Duration::from_millis(300),
        ..ProxyConfig::default()
    })
    .await;
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let head = format!("POST http://{addr}/ HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 6\r\n\r\n");
    client.write_all(head.as_bytes()).await.unwrap();
    for part in ["a", "b", "c"] {
        sleep(Duration::from_millis(400)).await;
        client.write_all(part.as_bytes()).await.unwrap();
    }
    client.write_all(b"fin").await.unwrap();

    let head = read_until(&mut client, "\r\n\r\n").await;
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
}

/// Sin autenticación, escuchar fuera de loopback dejaría un proxy abierto a la red local.
#[tokio::test]
async fn non_loopback_addresses_are_rejected() {
    for addr in ["0.0.0.0:0", "[::]:0", "192.168.1.10:0"] {
        let error = Proxy::start(addr.parse().unwrap()).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{addr}");
    }
}

#[tokio::test]
async fn connections_over_the_limit_wait_for_a_free_slot() {
    let proxy = start_with(ProxyConfig {
        max_connections: 1,
        ..ProxyConfig::default()
    })
    .await;
    let occupying = TcpStream::connect(proxy.local_addr()).await.unwrap();
    // Windows completa la conexión en la cola de accept, pero nadie la atiende todavía.
    sleep(Duration::from_millis(100)).await;
    let mut waiting = TcpStream::connect(proxy.local_addr()).await.unwrap();
    waiting
        .write_all(b"GET /sin-origen HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    let early = timeout(Duration::from_millis(300), waiting.read_u8()).await;
    assert!(early.is_err(), "se atendió por encima del límite");

    drop(occupying);
    let head = read_until(&mut waiting, "\r\n\r\n").await;
    assert!(head.starts_with("HTTP/1.1 400 "), "{head}");
}
