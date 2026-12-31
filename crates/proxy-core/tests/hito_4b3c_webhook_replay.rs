//! Repetir un webhook, que vuelve a pasar por el receptor.
//!
//! 1. Se entrega una sola vez: el receptor manda cualquier ruta al mismo destino, así que seguir una
//!    redirección suya sería entregarlo otra vez.
//! 2. Solo sale si el receptor sigue ahí: el puerto puede ser ahora de otro programa.

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use proxy_core::{
    CaptureConfig, CaptureStore, ExchangeId, ReplayConfig, ReplayError, ReplayRequest, Replayed,
    WebhookConfig, WebhookReceiver, replay,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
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

        // El webhook, su replay y con el otro nombre del receptor, que el usuario puede escribir.
        let replayed = send(&store, draft(&store, id).await).await.unwrap();
        let mut renamed = draft(&store, id).await;
        renamed.url = format!("http://localhost:{}/pagos", receiver.port());
        renamed.any_host = true;
        let again = draft(&store, replayed.exchange).await;
        let mut outcomes = vec![(count(&mut received), replayed)];
        for request in [again, renamed] {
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
