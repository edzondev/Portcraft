//! Paso de los mensajes de un WebSocket entre el cliente y el origen.
//!
//! El proxy no participa en la conversación. Los pings y los cierres los contesta siempre el otro
//! lado, así que un servidor colgado se nota igual que sin proxy.

use std::{pin::pin, sync::Arc, time::Duration};

use futures_util::{
    SinkExt, StreamExt,
    future::{self, Either},
};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::{
    io::{
        AsyncRead, AsyncWrite, Empty, Join, ReadHalf, Sink, WriteHalf, duplex, empty, join, sink,
        split,
    },
    select,
    sync::watch,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error, Message,
        error::ProtocolError,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};

use crate::{
    CLOSE_GRACE,
    capture::{Direction, Exchange, MessageKind},
    close, error_chain,
};

/// Un mensaje más grande cierra la conexión. Hay que juntarlo entero para reenviarlo, y su longitud
/// la elige el otro extremo.
const MAX_MESSAGE: usize = 64 * 1024 * 1024;
const READ_BUFFER: usize = 16 * 1024;
/// Lo que tiene un lado para contestar al cierre del otro. Es el plazo que da Chrome.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(10);
/// Más allá, lo que envía el cliente al abrir un túnel no se examina.
const MAX_HANDSHAKE: usize = 64 * 1024;

/// WebSocket que el origen ya aceptó.
#[derive(Debug)]
pub(crate) struct WebSocket {
    pub(crate) origin: OnUpgrade,
    pub(crate) exchange: Arc<Exchange>,
}

impl WebSocket {
    /// Reenvía los mensajes de los dos lados hasta que la conexión termina.
    pub(crate) async fn relay<C>(self, client: C, stopping: &mut watch::Receiver<()>)
    where
        C: AsyncRead + AsyncWrite,
    {
        match self.origin.await {
            Ok(origin) => relay(client, TokioIo::new(origin), self.exchange, stopping).await,
            Err(error) => self.exchange.finish(Err(error_chain(&error))),
        }
    }

    /// Recibe los mensajes cuando no hay un cliente al otro lado, sino una repetición: contesta a los
    /// pings y cierra cuando lo hace el origen o cuando avisan por `stopping`.
    pub(crate) async fn listen(self, stopping: &mut watch::Receiver<()>) {
        let mut also_stopping = stopping.clone();
        let (client, proxy) = duplex(READ_BUFFER);
        let listening = async move {
            let config = config().read_buffer_size(READ_BUFFER);
            let mut client =
                WebSocketStream::from_raw_socket(client, Role::Client, Some(config)).await;
            let mut stopped = false;
            loop {
                select! {
                    // tungstenite contesta a los pings y a los cierres mientras se siga leyendo.
                    message = client.next() => if !matches!(message, Some(Ok(_))) {
                        return;
                    },
                    _ = stopping.changed(), if !stopped => {
                        stopped = true;
                        let normal = CloseFrame {
                            code: CloseCode::Normal,
                            reason: "".into(),
                        };
                        // Solo falla si la conexión ya terminó, y entonces lo dirá la lectura.
                        let _ = client.close(Some(normal)).await;
                    }
                }
            }
        };
        // Nadie avisa por este canal: así quien cierra es siempre el cliente.
        let (_running, mut relaying) = watch::channel(());
        let overdue = async {
            // También termina si sueltan el canal.
            let _ = also_stopping.changed().await;
            sleep(CLOSE_GRACE).await;
        };
        select! {
            _ = future::join(self.relay(proxy, &mut relaying), listening) => {}
            // Quien la detuvo está esperando: el origen no tiene todo `CLOSE_TIMEOUT` para contestar.
            () = overdue => {}
        }
    }
}

fn config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE))
}

/// Un lado de la conexión, con la lectura y la escritura separadas.
///
/// Así, si un sentido se atasca, el otro sigue. Además tungstenite contesta por su cuenta a los
/// pings y a los cierres que lee: esas respuestas acaban en un [`Sink`] y no llegan a la red.
struct Peer<S> {
    reader: WebSocketStream<Join<ReadHalf<S>, Sink>>,
    writer: WebSocketStream<Join<Empty, WriteHalf<S>>>,
}

impl<S: AsyncRead + AsyncWrite> Peer<S> {
    async fn new(stream: S, role: Role) -> Self {
        let (read, write) = split(stream);
        Self {
            reader: WebSocketStream::from_raw_socket(
                join(read, sink()),
                role,
                Some(config().read_buffer_size(READ_BUFFER)),
            )
            .await,
            writer: WebSocketStream::from_raw_socket(
                join(empty(), write),
                role,
                Some(config().read_buffer_size(0)),
            )
            .await,
        }
    }

    fn into_inner(self) -> Join<ReadHalf<S>, WriteHalf<S>> {
        let (read, _) = self.reader.into_inner().into_inner();
        let (_, write) = self.writer.into_inner().into_inner();
        join(read, write)
    }
}

/// Por qué dejaron de pasar mensajes en un sentido.
enum End {
    /// Llegó un cierre y ya se reenvió.
    Closed,
    /// Quien enviaba se fue sin cerrar.
    Cut(String),
    /// Quien recibía ya no admite datos.
    Refused(String),
    /// Llegó algo que no es WebSocket o que no cabe. Los dos lados deben recibir este cierre.
    Invalid(CloseFrame, String),
}

async fn relay<C, O>(
    client: C,
    origin: O,
    exchange: Arc<Exchange>,
    stopping: &mut watch::Receiver<()>,
) where
    C: AsyncRead + AsyncWrite,
    O: AsyncRead + AsyncWrite,
{
    let mut client = Peer::new(client, Role::Server).await;
    let mut origin = Peer::new(origin, Role::Client).await;
    let (outcome, farewell) = select! {
        ended = exchange_messages(&mut client, &mut origin, &exchange) => ended,
        _ = stopping.changed() => (
            Err("el proxy se detuvo con la conexión abierta".to_owned()),
            Some(CloseFrame {
                code: CloseCode::Away,
                reason: "Portcraft se está cerrando".into(),
            }),
        ),
    };
    exchange.finish(outcome);
    // Aquí termina el intercambio: lo que queda es cerrar las conexiones.
    drop(exchange);

    if let Some(frame) = farewell {
        let message = Message::Close(Some(frame));
        let warned = future::join(
            client.writer.send(message.clone()),
            origin.writer.send(message),
        );
        // Si el proxy se está cerrando, el aviso se envía solo si cabe ya en el búfer del sistema.
        select! {
            biased;
            _ = timeout(CLOSE_GRACE, warned) => {}
            _ = stopping.changed() => {}
        }
    }
    let mut also_stopping = stopping.clone();
    future::join(
        close(client.into_inner(), stopping),
        close(origin.into_inner(), &mut also_stopping),
    )
    .await;
}

/// Reenvía en los dos sentidos hasta que la conversación termina. Devuelve cómo acabó y, si no fue
/// por un cierre de los extremos, el que tiene que enviarles el proxy.
async fn exchange_messages<C, O>(
    client: &mut Peer<C>,
    origin: &mut Peer<O>,
    exchange: &Exchange,
) -> (Result<(), String>, Option<CloseFrame>)
where
    C: AsyncRead + AsyncWrite,
    O: AsyncRead + AsyncWrite,
{
    let sent = pin!(pump(
        &mut client.reader,
        &mut origin.writer,
        Direction::Sent,
        exchange
    ));
    let received = pin!(pump(
        &mut origin.reader,
        &mut client.writer,
        Direction::Received,
        exchange
    ));
    let (end, opposite) = match future::select(sent, received).await {
        Either::Left((end, received)) => (end, Either::Left(received)),
        Either::Right((end, sent)) => (end, Either::Right(sent)),
    };
    match end {
        End::Closed => {
            exchange.finish(Ok(()));
            // Falta la respuesta del otro lado, que antes puede acabar lo que estuviera enviando.
            // Muchos se van sin darla, y el cierre es igual de válido.
            let _ = timeout(CLOSE_TIMEOUT, opposite).await;
            (Ok(()), None)
        }
        // Quizá se fue después de cerrar, y ese cierre todavía está de camino.
        End::Refused(reason) => match timeout(CLOSE_TIMEOUT, opposite).await {
            Ok(End::Closed) => (Ok(()), None),
            _ => (Err(reason), None),
        },
        End::Cut(reason) => (Err(reason), None),
        End::Invalid(frame, reason) => (Err(reason), Some(frame)),
    }
}

/// Reenvía y captura los mensajes de un sentido.
async fn pump<R, W>(
    from: &mut WebSocketStream<R>,
    to: &mut WebSocketStream<W>,
    direction: Direction,
    exchange: &Exchange,
) -> End
where
    R: AsyncRead + AsyncWrite + Unpin,
    W: AsyncRead + AsyncWrite + Unpin,
{
    let (sender, receiver) = match direction {
        Direction::Sent => ("el cliente", "el origen"),
        Direction::Received => ("el origen", "el cliente"),
    };
    loop {
        let message = match from.next().await {
            Some(Ok(message)) => message,
            Some(Err(error)) => return unreadable(sender, &error),
            None => return End::Cut(format!("{sender} cerró la conexión")),
        };
        let (kind, content) = describe(&message);
        exchange.record(direction, kind, content);
        let last = message.is_close();
        if let Err(error) = to.send(message).await {
            return End::Refused(format!("{receiver} dejó de recibir mensajes: {error}"));
        }
        if last {
            return End::Closed;
        }
    }
}

fn unreadable(sender: &str, error: &Error) -> End {
    let code = match error {
        Error::Io(_) | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
            return End::Cut(format!(
                "{sender} cortó la conexión sin cerrar el WebSocket"
            ));
        }
        Error::Capacity(_) => CloseCode::Size,
        Error::Utf8(_) => CloseCode::Invalid,
        _ => CloseCode::Protocol,
    };
    let problem = format!("{sender} envió un mensaje no válido");
    End::Invalid(
        CloseFrame {
            code,
            // El motivo de un cierre no puede pasar de 123 bytes.
            reason: format!("Portcraft: {problem}").into(),
        },
        format!("{problem}: {error}"),
    )
}

fn describe(message: &Message) -> (MessageKind, &[u8]) {
    match message {
        Message::Text(text) => (MessageKind::Text, text.as_bytes()),
        Message::Binary(data) => (MessageKind::Binary, data),
        Message::Ping(data) => (MessageKind::Ping, data),
        Message::Pong(data) => (MessageKind::Pong, data),
        Message::Close(None) => (MessageKind::Close(None), &[]),
        Message::Close(Some(frame)) => (
            MessageKind::Close(Some(frame.code.into())),
            frame.reason.as_bytes(),
        ),
        // Solo existe para enviar frames a mano: al leer no aparece.
        Message::Frame(frame) => (MessageKind::Binary, frame.payload()),
    }
}

/// Dice si lo primero que envía un cliente por un túnel es el handshake de un WebSocket sin cifrar.
/// `None` si hacen falta más bytes para saberlo.
///
/// En cuanto deja de parecerlo contesta que no, para no retener datos de otros protocolos.
pub(crate) fn is_handshake(sent: &[u8]) -> Option<bool> {
    const START: &[u8] = b"GET /";
    let start = sent.get(..START.len()).unwrap_or(sent);
    if !START.starts_with(start) {
        return Some(false);
    }
    let mut lines = sent
        .split_inclusive(|byte| *byte == b'\n')
        .filter_map(|line| line.strip_suffix(b"\n"))
        .map(<[u8]>::trim_ascii_end);
    if let Some(request) = lines.next()
        && !request.ends_with(b" HTTP/1.1")
    {
        return Some(false);
    }
    let (mut connection, mut upgrade) = (false, false);
    for line in lines {
        if line.is_empty() {
            return Some(connection && upgrade);
        }
        let mut parts = line.splitn(2, |byte| *byte == b':');
        let name = parts.next().unwrap_or_default().to_ascii_lowercase();
        let value = parts.next().unwrap_or_default().to_ascii_lowercase();
        let mentions = |word: &[u8]| value.windows(word.len()).any(|part| part == word);
        connection |= name == b"connection" && mentions(b"upgrade");
        upgrade |= name == b"upgrade" && mentions(b"websocket");
    }
    (sent.len() > MAX_HANDSHAKE).then_some(false)
}

#[cfg(test)]
mod tests {
    use hyper::{HeaderMap, Request, StatusCode, header::HeaderValue};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
        task::JoinHandle,
        time::Instant,
    };

    use super::*;
    use crate::{CaptureConfig, CaptureStore, ExchangeState, Scheme, capture::BodyFormat};

    /// Lo que caben los búferes entre el proxy y cada extremo.
    const BUFFER: usize = 1024;

    /// Una conexión cuyos dos extremos maneja el test. El reloj está parado: solo avanza cuando nadie
    /// tiene nada que hacer.
    struct Setup {
        client: DuplexStream,
        origin: DuplexStream,
        store: CaptureStore,
        stop: watch::Sender<()>,
        started: Instant,
        relay: JoinHandle<()>,
    }

    impl Setup {
        async fn start() -> Self {
            let store = CaptureStore::open(CaptureConfig::default()).await.unwrap();
            let host = HeaderValue::from_static("a.example");
            let exchange = store.begin(&Request::new(()), Scheme::Http, &host, None);
            exchange.respond(
                StatusCode::SWITCHING_PROTOCOLS,
                &HeaderMap::new(),
                BodyFormat::default(),
            );
            let (client, client_side) = duplex(BUFFER);
            let (origin, origin_side) = duplex(BUFFER);
            let (stop, mut stopping) = watch::channel(());
            Self {
                client,
                origin,
                store,
                stop,
                started: Instant::now(),
                relay: tokio::spawn(async move {
                    relay(client_side, origin_side, exchange, &mut stopping).await;
                }),
            }
        }

        /// Espera a que el proxy suelte la conexión y dice cómo acabó y cuánto tardó.
        async fn ended(self) -> (ExchangeState, Duration) {
            // Los extremos siguen abiertos: el proxy no puede contar con que se vayan.
            self.relay.await.unwrap();
            let summary = self.store.list_summaries().pop().unwrap();
            (summary.state, self.started.elapsed())
        }
    }

    /// Frame de un cliente, con una máscara que no cambia los datos.
    fn masked(first: u8, payload: &[u8]) -> Vec<u8> {
        let length = u8::try_from(payload.len()).unwrap();
        assert!(length < 126);
        [&[first, 0x80 | length, 0, 0, 0, 0], payload].concat()
    }

    const CLOSE: [u8; 2] = 1000u16.to_be_bytes();

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_close_does_not_keep_the_connection() {
        let mut setup = Setup::start().await;
        setup.client.write_all(&masked(0x88, &CLOSE)).await.unwrap();

        // El origen lo recibe y ni contesta ni cierra.
        let mut frame = [0; 8];
        setup.origin.read_exact(&mut frame).await.unwrap();
        assert_eq!(frame[0], 0x88);
        let (state, took) = setup.ended().await;
        assert_eq!(state, ExchangeState::Completed);
        assert!(took >= CLOSE_TIMEOUT, "{took:?}");
        assert!(took <= CLOSE_TIMEOUT + CLOSE_GRACE * 2, "{took:?}");
    }

    /// Un frame no válido obliga a avisar a los dos lados, pero no a esperar a que lean.
    #[tokio::test(start_paused = true)]
    async fn a_side_that_does_not_read_cannot_delay_an_error() {
        let mut setup = Setup::start().await;
        // El origen no lee: esto llena su búfer y deja un mensaje a medias.
        for _ in 0..BUFFER / 100 {
            let message = masked(0x82, &[0; 120]);
            setup.client.write_all(&message).await.unwrap();
        }
        setup.origin.write_all(&[0xc1, 0]).await.unwrap();

        let mut received = [0; 4];
        setup.client.read_exact(&mut received).await.unwrap();
        assert_eq!(received[0], 0x88);
        assert_eq!(received[2..], 1002u16.to_be_bytes());
        let (state, took) = setup.ended().await;
        let ExchangeState::Failed(reason) = state else {
            panic!("{state:?}");
        };
        assert!(reason.contains("el origen envió"), "{reason}");
        assert!(took <= CLOSE_GRACE * 2, "{took:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stuck_direction_does_not_stop_the_other() {
        let mut setup = Setup::start().await;
        let (mut origin_read, mut origin_write) = split(&mut setup.origin);
        // El cliente no lee nada de esto, así que acaba por no caber.
        let flood = async {
            loop {
                origin_write.write_all(&[0x82, 1, 0]).await.unwrap();
            }
        };
        let messages = async {
            for n in 0..200 {
                let message = masked(0x82, &[n]);
                setup.client.write_all(&message).await.unwrap();
                let mut frame = [0; 7];
                origin_read.read_exact(&mut frame).await.unwrap();
                // Hacia el origen, cada frame lleva su propia máscara.
                assert_eq!(frame[6] ^ frame[2], n);
            }
        };
        timeout(CLOSE_TIMEOUT, future::select(pin!(flood), pin!(messages)))
            .await
            .expect("los mensajes del cliente no llegan");
    }

    /// Quien cierra y se va puede dejar sin destino lo que el otro estaba enviando. Su cierre llega.
    #[tokio::test(start_paused = true)]
    async fn a_close_survives_a_failed_write() {
        let mut setup = Setup::start().await;
        let close = [&[0x88, 2][..], &CLOSE].concat();
        setup.origin.write_all(&close).await.unwrap();
        // Al sustituirlo se cierra el anterior.
        setup.origin = duplex(1).0;
        setup.client.write_all(&masked(0x81, b"a")).await.unwrap();

        let mut received = [0; 4];
        setup.client.read_exact(&mut received).await.unwrap();
        assert_eq!(received[..], close);
        let (state, took) = setup.ended().await;
        assert_eq!(state, ExchangeState::Completed);
        assert!(took <= CLOSE_TIMEOUT + CLOSE_GRACE, "{took:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_does_not_wait_for_anyone() {
        // Con la conversación abierta, y también a la espera de la respuesta a un cierre.
        for closing in [false, true] {
            let mut setup = Setup::start().await;
            if closing {
                setup.client.write_all(&masked(0x88, &CLOSE)).await.unwrap();
                setup.origin.read_exact(&mut [0; 8]).await.unwrap();
            }
            // Soltar el anterior es lo que hace `Proxy::shutdown`.
            setup.stop = watch::channel(()).0;
            let (state, took) = setup.ended().await;
            assert_eq!(state == ExchangeState::Completed, closing, "{state:?}");
            assert!(took < Duration::from_millis(100), "{took:?}");
        }
    }

    #[test]
    fn handshakes_are_told_apart_from_other_traffic() {
        let handshake = "GET /chat HTTP/1.1\r\nHost: a.example\r\nconnection: keep-alive, Upgrade\r\n\
            Upgrade: WebSocket\r\n\r\n";
        // Llegue como llegue, no se decide hasta el final.
        for end in 0..handshake.len() {
            assert_eq!(is_handshake(&handshake.as_bytes()[..end]), None, "{end}");
        }
        assert_eq!(is_handshake(handshake.as_bytes()), Some(true));
        let with_frames = [handshake.as_bytes(), &[0x81, 0x80, 0, 0, 0, 0]].concat();
        assert_eq!(is_handshake(&with_frames), Some(true));

        for other in [
            // En cuanto se sabe que no lo es, sin esperar a que acabe la cabecera.
            "\x16\x03\x01",
            "S",
            "GET clave\r\n",
            "POST / HTTP/1.1\r\n",
            "GET / HTTP/1.0\r\n",
            "GET /\r\n",
            "GET / HTTP/1.1\r\n\r\n",
            "GET / HTTP/1.1\r\nUpgrade: websocket\r\n\r\n",
            "GET / HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n",
            "GET / HTTP/1.1\r\nConnection: Upgrade\r\nX: websocket\r\n: \r\nUpgrade\r\n\n",
        ] {
            assert_eq!(is_handshake(other.as_bytes()), Some(false), "{other:?}");
        }
        let endless = [b"GET / HTTP/1.1\r\nX: ", &[b'x'; MAX_HANDSHAKE][..]].concat();
        assert_eq!(is_handshake(&endless), Some(false));
    }
}
