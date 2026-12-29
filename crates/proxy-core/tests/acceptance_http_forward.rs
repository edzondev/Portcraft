//! Contrato del primer hito: reenviar una petición HTTP/1.1 en claro.
//!
//! 1. `Proxy::start` escucha en loopback y `local_addr` devuelve el puerto real.
//! 2. Una petición en absolute-form (la que envía un cliente con proxy configurado) llega una
//!    sola vez al origen y en origin-form, como exige RFC 9112 §3.2.
//! 3. El cliente recibe el status y el cuerpo del origen sin alterar.
//! 4. `Proxy::shutdown` termina aunque quede una conexión keep-alive inactiva, cierra esa
//!    conexión y deja el puerto libre.

use std::{convert::Infallible, net::SocketAddr, time::Duration};

use http_body_util::{BodyExt, Empty, Full};
use hyper::{Request, Response, StatusCode, body::Bytes, service::service_fn};
use hyper_util::rt::TokioIo;
use proxy_core::Proxy;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};

const LOOPBACK: SocketAddr = SocketAddr::new(
    std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
    0, // puerto libre
);
const LIMIT: Duration = Duration::from_secs(5);

// No es 200 para que un proxy que invente la respuesta no pueda pasar el test.
const ORIGIN_STATUS: StatusCode = StatusCode::CREATED;
const ORIGIN_BODY: &str = "respuesta del origen";

/// Servidor de origen. Envía por el canal el request-target de cada petición recibida.
async fn start_origin() -> (SocketAddr, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (seen_tx, seen_rx) = mpsc::unbounded_channel();

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let seen_tx = seen_tx.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<_>| {
                    let _: &hyper::body::Incoming = request.body();
                    let _ = seen_tx.send(request.uri().to_string());
                    async {
                        let mut response = Response::new(Full::new(Bytes::from(ORIGIN_BODY)));
                        *response.status_mut() = ORIGIN_STATUS;
                        Ok::<_, Infallible>(response)
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    (addr, seen_rx)
}

/// Cliente keep-alive: la conexión sigue abierta después de `get` hasta que la cierre el servidor.
struct Client {
    sender: hyper::client::conn::http1::SendRequest<Empty<Bytes>>,
    connection: JoinHandle<hyper::Result<()>>,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        Self {
            sender,
            connection: tokio::spawn(connection),
        }
    }

    async fn get(&mut self, target: &str, host: SocketAddr) -> (StatusCode, Bytes) {
        let request = Request::get(target)
            .header("host", host.to_string())
            .body(Empty::new())
            .unwrap();
        let response = self.sender.send_request(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, body)
    }
}

/// Control: el origen y el cliente de prueba funcionan sin proxy de por medio, así que un fallo
/// del test de aceptación apunta a `proxy-core` y no a estos auxiliares.
#[tokio::test]
async fn fixtures_work_without_proxy() {
    let (origin, mut seen) = start_origin().await;
    let mut client = Client::connect(origin).await;

    let (status, body) = timeout(LIMIT, client.get("/hello?n=1", origin))
        .await
        .expect("el origen no respondió a tiempo");

    assert_eq!(status, ORIGIN_STATUS);
    assert_eq!(body, ORIGIN_BODY);
    assert_eq!(seen.try_recv().as_deref(), Ok("/hello?n=1"));
}

#[tokio::test]
#[ignore = "contrato del hito 1 pendiente de revisión; quitar este atributo al aprobarlo"]
async fn forwards_http_request_and_shuts_down_cleanly() {
    let (origin, mut seen) = start_origin().await;
    let proxy = Proxy::start(LOOPBACK).await.expect("el proxy no arrancó");
    let proxy_addr = proxy.local_addr();
    assert!(proxy_addr.ip().is_loopback());
    assert_ne!(proxy_addr.port(), 0);

    let mut client = Client::connect(proxy_addr).await;
    let target = format!("http://{origin}/hello?n=1");
    let (status, body) = timeout(LIMIT, client.get(&target, origin))
        .await
        .expect("el proxy no respondió a tiempo");

    assert_eq!(status, ORIGIN_STATUS);
    assert_eq!(body, ORIGIN_BODY);
    assert_eq!(seen.try_recv().as_deref(), Ok("/hello?n=1"));
    assert!(
        seen.try_recv().is_err(),
        "el origen recibió más de una petición"
    );

    // `client` sigue vivo: el cierre no puede depender de que los clientes se desconecten.
    timeout(LIMIT, proxy.shutdown())
        .await
        .expect("shutdown se quedó esperando a una conexión inactiva")
        .expect("shutdown devolvió un error");
    let _ = timeout(LIMIT, client.connection)
        .await
        .expect("el proxy dejó abierta la conexión del cliente")
        .expect("la tarea del cliente hizo panic");
    TcpListener::bind(proxy_addr)
        .await
        .expect("el puerto sigue ocupado después de shutdown");
}
