//! Repetir un webhook, que vuelve a pasar por el receptor.
//!
//! 1. Se entrega una sola vez: el receptor manda cualquier ruta al mismo destino, así que seguir una
//!    redirección suya sería entregarlo otra vez.
//! 2. Solo sale si el receptor sigue ahí: el puerto puede ser ahora de otro programa.
//!
//! Lo que cuenta es a dónde llega la conexión, y no cómo se llame el host ni por dónde se capturó.

use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::pin,
    time::Duration,
};

use proxy_core::{
    CaptureConfig, CaptureStore, ExchangeId, ExchangeState, Proxy, ProxyConfig, ReplayBody,
    ReplayConfig, ReplayError, ReplayRequest, Replayed, WebhookConfig, WebhookReceiver, replay,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    select,
    sync::{mpsc, watch},
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(10);

/// Un servidor que contesta siempre lo mismo y anota la primera línea de lo que recibe.
async fn serve(
    listener: TcpListener,
    status: &str,
    location: &str,
) -> mpsc::UnboundedReceiver<String> {
    let (sender, received) = mpsc::unbounded_channel();
    let response = format!(
        "HTTP/1.1 {status}\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            while !request.ends_with(b"hola") {
                request.push(stream.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap();
            sender
                .send(request.lines().next().unwrap().to_owned())
                .unwrap();
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    received
}

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn count(received: &mut mpsc::UnboundedReceiver<String>) -> usize {
    std::iter::from_fn(|| received.try_recv().ok()).count()
}

async fn receiver(store: &CaptureStore, port: u16, destination: Option<String>) -> WebhookReceiver {
    let config = WebhookConfig {
        port,
        forward_to: destination.map(|target| target.parse().unwrap()),
        ..WebhookConfig::default()
    };
    WebhookReceiver::start(config, store.clone()).await.unwrap()
}

/// Un nombre que Windows resuelve a este equipo, como el que se añada al archivo `hosts`.
const ALIAS: &str = "loopback";

/// Envía un webhook al receptor y devuelve su intercambio.
async fn webhook(store: &CaptureStore, port: u16) -> ExchangeId {
    let mut client = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let request = b"POST /pagos HTTP/1.1\r\nHost: tienda.example\r\nX-Firma: abc\r\n\
        Content-Type: application/x-www-form-urlencoded\r\nContent-Length: 4\r\n\
        Connection: close\r\n\r\nhola";
    client.write_all(request).await.unwrap();
    client.read_to_end(&mut Vec::new()).await.unwrap();
    store.list_summaries().last().unwrap().id
}

async fn store() -> CaptureStore {
    CaptureStore::open(CaptureConfig::default()).await.unwrap()
}

async fn draft(store: &CaptureStore, id: ExchangeId) -> ReplayRequest {
    ReplayRequest::new(store, id).await.unwrap()
}

/// La repetición de un webhook, dirigida por el usuario a otro host.
async fn draft_to(store: &CaptureStore, id: ExchangeId, host: &str, port: u16) -> ReplayRequest {
    let mut request = draft(store, id).await;
    request.url = format!("http://{host}:{port}/pagos");
    request.any_host = true;
    request
}

async fn send(store: &CaptureStore, request: ReplayRequest) -> Result<Replayed, ReplayError> {
    let (_running, stopping) = watch::channel(());
    let config = ReplayConfig::default();
    timeout(LIMIT, replay(store, &config, request, stopping))
        .await
        .expect("el replay no terminó")
}

#[tokio::test]
async fn a_redirect_from_the_destination_does_not_deliver_it_again() {
    for status in ["307 Temporary Redirect", "308 Permanent Redirect"] {
        let destination = listener().await;
        let target = format!("{}/destino", destination.local_addr().unwrap());
        let mut received = serve(destination, status, "/destino/").await;
        let store = store().await;
        let receiver = receiver(&store, 0, Some(target)).await;
        let id = webhook(&store, receiver.port()).await;
        assert_eq!(count(&mut received), 1);

        // El webhook, su replay y con otros nombres del receptor, que el usuario puede escribir.
        let replayed = send(&store, draft(&store, id).await).await.unwrap();
        let mut requests = vec![draft(&store, replayed.exchange).await];
        for host in ["localhost", ALIAS] {
            requests.push(draft_to(&store, id, host, receiver.port()).await);
        }
        let mut outcomes = vec![(count(&mut received), replayed)];
        for request in requests {
            let replayed = send(&store, request).await.unwrap();
            outcomes.push((count(&mut received), replayed));
        }
        for (deliveries, replayed) in outcomes {
            assert_eq!(deliveries, 1);
            assert!(replayed.redirect.is_none());
            let summary = store.get_summary(replayed.exchange).unwrap();
            assert_eq!(summary.status, status[..3].parse().ok());
        }
        receiver.shutdown().await.unwrap();
    }
}

/// Ese otro origen no es el receptor: se puede seguir, con permiso.
#[tokio::test]
async fn a_redirect_to_another_origin_still_waits_for_confirmation() {
    let (destination, other) = (listener().await, listener().await);
    let target = format!("{}/destino", destination.local_addr().unwrap());
    let location = format!("http://{}/otra", other.local_addr().unwrap());
    let mut received = serve(destination, "307 Temporary Redirect", &location).await;
    let mut confirmed = serve(other, "200 OK", "").await;
    let store = store().await;
    let receiver = receiver(&store, 0, Some(target)).await;
    let id = webhook(&store, receiver.port()).await;

    let replayed = send(&store, draft(&store, id).await).await.unwrap();
    let mut next = replayed.redirect.expect("no avisó de la redirección");
    assert_eq!(next.url, location);
    assert_eq!((count(&mut received), count(&mut confirmed)), (2, 0));

    // Ya no va al receptor: no hace falta que siga en marcha.
    receiver.shutdown().await.unwrap();
    next.any_host = true;
    send(&store, next).await.unwrap();
    assert_eq!(count(&mut confirmed), 1);
}

#[tokio::test]
async fn a_webhook_is_not_sent_to_whoever_took_the_port_of_the_receiver() {
    let store = store().await;
    let first = receiver(&store, 0, None).await;
    let port = first.port();
    let id = webhook(&store, port).await;
    let replayed = send(&store, draft(&store, id).await).await.unwrap();
    let ids = [id, replayed.exchange];
    first.shutdown().await.unwrap();

    // El receptor está en otro puerto, y en el suyo hay otro programa.
    let elsewhere = receiver(&store, 0, None).await;
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let mut received = serve(TcpListener::bind(addr).await.unwrap(), "200 OK", "").await;
    let captured = store.list_summaries().len();
    for id in ids {
        for any_host in [false, true] {
            let mut request = draft(&store, id).await;
            request.any_host = any_host;
            let error = send(&store, request).await.unwrap_err();
            assert!(error.to_string().contains(&port.to_string()), "{error}");
        }
    }
    assert_eq!(count(&mut received), 0);
    assert_eq!(store.list_summaries().len(), captured);

    // A otro origen, si alguien lo elige.
    let mut chosen = draft(&store, id).await;
    chosen.url = format!("http://localhost:{port}/pagos");
    chosen.any_host = true;
    send(&store, chosen).await.unwrap();
    assert_eq!(count(&mut received), 1);
    elsewhere.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_receiver_that_comes_back_to_its_port_can_be_used_again() {
    let store = store().await;
    let first = receiver(&store, 0, None).await;
    let port = first.port();
    let id = webhook(&store, port).await;
    first.shutdown().await.unwrap();
    assert!(send(&store, draft(&store, id).await).await.is_err());

    let second = receiver(&store, port, None).await;
    let replayed = send(&store, draft(&store, id).await).await.unwrap();
    let summary = store.get_summary(replayed.exchange).unwrap();
    assert_eq!(summary.status, Some(200));

    // Sin llamar a `shutdown` también se nota.
    drop(second);
    timeout(LIMIT, async {
        while send(&store, draft(&store, id).await).await.is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("se siguió enviando");
}

/// El proxy captura lo que envía al receptor, y ahí está el mismo webhook.
#[tokio::test]
async fn what_the_proxy_sent_to_the_receiver_is_protected_too() {
    let store = store().await;
    let config = ProxyConfig::default();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let proxy = Proxy::start_with(addr, config, store.clone())
        .await
        .unwrap();
    let receiver = receiver(&store, 0, None).await;
    let port = receiver.port();
    let headers = "Content-Type: application/x-www-form-urlencoded\r\nContent-Length: 4\r\n\
        Connection: close\r\n\r\nhola";

    // Con la URL completa, con otro nombre y por un túnel, que se conecta antes de la petición.
    for host in ["127.0.0.1", ALIAS] {
        let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
        let request = format!("POST http://{host}:{port}/pagos HTTP/1.1\r\nHost: a\r\n{headers}");
        client.write_all(request.as_bytes()).await.unwrap();
        client.read_to_end(&mut Vec::new()).await.unwrap();
    }
    let mut client = TcpStream::connect(proxy.local_addr()).await.unwrap();
    let connect = format!("CONNECT 127.0.0.1:{port} HTTP/1.1\r\nHost: a\r\n\r\n");
    client.write_all(connect.as_bytes()).await.unwrap();
    let mut opened = Vec::new();
    while !opened.ends_with(b"\r\n\r\n") {
        opened.push(client.read_u8().await.unwrap());
    }
    // Sin una CA, de un túnel solo se lee lo que abre un WebSocket.
    let request = format!(
        "GET /pagos HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: Upgrade\r\n\
         Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    client.write_all(request.as_bytes()).await.unwrap();
    assert!(client.read_u8().await.is_ok());
    drop(client);

    let rows = store.list_summaries();
    let webhooks: Vec<_> = rows.iter().map(|row| row.webhook).collect();
    assert_eq!(webhooks, [false, true, false, true, false, true]);
    let statuses: Vec<_> = rows.iter().filter_map(|row| row.status).collect();
    assert_eq!(statuses, [200, 200, 200, 200, 405, 405]);

    receiver.shutdown().await.unwrap();
    let mut received = serve(
        TcpListener::bind((Ipv4Addr::LOCALHOST, port))
            .await
            .unwrap(),
        "200 OK",
        "",
    )
    .await;
    for row in &rows {
        let sent = send(&store, draft(&store, row.id).await).await;
        assert_eq!(sent.err(), Some(ReplayError::ReceiverOff(port)), "{row:?}");
    }
    assert_eq!(count(&mut received), 0);
    proxy.shutdown().await.unwrap();
}

/// El receptor se para cuando el envío ya está autorizado, y otro ocupa su puerto antes de conectar.
#[tokio::test]
async fn a_port_that_changes_hands_before_connecting_gets_nothing() {
    for replaced_by_receiver in [false, true] {
        let store = store().await;
        let first = receiver(&store, 0, None).await;
        let port = first.port();
        let id = webhook(&store, port).await;
        let renamed = draft_to(&store, id, "localhost", port).await;
        let renamed = send(&store, renamed).await.unwrap().exchange;
        let captured = store.list_summaries().len();

        let (_running, stopping) = watch::channel(());
        let config = ReplayConfig::default();
        let request = draft(&store, renamed).await;
        let mut sending = pin!(replay(&store, &config, request, stopping));
        // Se le deja avanzar una vez: se queda resolviendo el nombre, y no conecta hasta la siguiente.
        select! {
            biased;
            _ = &mut sending => panic!("no esperó a resolver el nombre"),
            () = async {} => {}
        }
        assert_eq!(store.list_summaries().len(), captured + 1);
        first.shutdown().await.unwrap();

        let mut other = None;
        let mut second = None;
        if replaced_by_receiver {
            second = Some(receiver(&store, port, None).await);
        } else {
            let mut addrs = vec![
                TcpListener::bind((Ipv4Addr::LOCALHOST, port))
                    .await
                    .unwrap(),
            ];
            addrs.extend(TcpListener::bind((Ipv6Addr::LOCALHOST, port)).await.ok());
            other = Some(addrs);
        }
        let replayed = timeout(LIMIT, sending).await.unwrap().unwrap();
        let summary = store.get_summary(replayed.exchange).unwrap();
        let ExchangeState::Failed(reason) = &summary.state else {
            panic!("se envió: {summary:?}");
        };
        assert!(reason.contains("receptor de webhooks"), "{reason}");
        // Ni siquiera el receptor nuevo: puede entregarlo a otro destino.
        assert_eq!(store.list_summaries().len(), captured + 1);
        for listener in other.iter().flatten() {
            let accepted = timeout(Duration::from_millis(100), listener.accept()).await;
            if let Ok(accepted) = accepted {
                let mut data = Vec::new();
                let _ = accepted.unwrap().0.read_to_end(&mut data).await;
                assert_eq!(String::from_utf8(data).unwrap(), "");
            }
        }
        // El intento fallido sigue protegido.
        if other.is_some() {
            let mut again = draft(&store, replayed.exchange).await;
            again.body = ReplayBody::Text("hola".to_owned());
            let sent = send(&store, again).await;
            assert_eq!(sent.err(), Some(ReplayError::ReceiverOff(port)));
        }
        drop(second);
    }
}
