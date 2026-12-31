//! Entrega de un webhook a su destino y recepción de lo que contesta.
//!
//! Cada una es una tarea del receptor, y no de la conexión con el remitente: hyper deja de atender una
//! respuesta cuando no la puede escribir, y entonces nadie leería al destino ni miraría el plazo.

use std::{
    error::Error,
    io, mem,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll, ready},
    time::Duration,
};

use http_body_util::BodyExt;
use hyper::{
    Request, Response, StatusCode, Version,
    body::{Body, Bytes, Frame, Incoming},
    client::conn::http1,
    header::{CONNECTION, CONTENT_LENGTH, EXPECT, HOST, HeaderValue, TRAILER, TRANSFER_ENCODING},
    http::{request, uri::PathAndQuery},
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    select,
    sync::{Notify, OwnedSemaphorePermit, mpsc, oneshot},
    task::JoinSet,
    time::{Sleep, sleep},
};

use super::{Held, WebhookTarget};
use crate::{
    capture::{BodyFormat, Exchange, Link, Peer, Side, Tap},
    error_chain,
    forward::remove_hop_by_hop,
    replay::Chunks,
};

type RelayError = Box<dyn Error + Send + Sync>;
/// Lo que da un cuerpo al leerlo: `None` es el final.
type RelayedFrame = Option<Result<Frame<Bytes>, RelayError>>;

/// Entregas en curso de un receptor.
#[derive(Debug, Default)]
pub(super) struct Deliveries(Mutex<JoinSet<()>>);

impl Deliveries {
    fn spawn(&self, delivery: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // Las que ya han terminado ocupan memoria hasta que se recogen.
        while tasks.try_join_next().is_some() {}
        tasks.spawn(delivery);
    }

    /// Las que quedan. Al soltarlas se cancelan.
    pub(super) fn take(&self) -> JoinSet<()> {
        mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// Un webhook que ya está entero y en la captura.
#[derive(Debug)]
pub(super) struct Webhook {
    pub(super) parts: request::Parts,
    pub(super) body: Held,
    pub(super) exchange: Arc<Exchange>,
}

/// Por qué no hay respuesta del destino, con el status que recibe el remitente. No contiene la ruta ni
/// nada de la petición: el remitente está fuera de este equipo.
#[derive(Debug)]
pub(super) struct Undelivered {
    pub(super) status: StatusCode,
    pub(super) reason: String,
}

/// Al soltarlo, la entrega ha fallado si no se anotó antes otro resultado, que solo falta si se cancela.
/// Sin esto, una respuesta SSE a medias parecería completa.
#[derive(Debug)]
struct Unfinished(Arc<Exchange>);

impl Drop for Unfinished {
    fn drop(&mut self) {
        self.0.finish(Err(
            "el receptor se detuvo antes de que terminara la entrega".to_owned(),
        ));
    }
}

/// Entrega `webhook` y devuelve la respuesta en cuanto llegan sus cabeceras; si dice que lo acepta,
/// también tiene que estar enviado entero. No sigue redirecciones: llevarían a donde diga el destino.
/// Va con el formato de su cuerpo, que puede no estar ya en sus cabeceras.
///
/// La respuesta se captura entera aunque el remitente se vaya, y hasta entonces ocupa `slot`. Si el
/// destino agota `limit` a mitad de respuesta, avisa por `cut` de que hay que cortar al remitente.
pub(super) async fn deliver(
    deliveries: &Deliveries,
    target: WebhookTarget,
    webhook: Webhook,
    limit: Duration,
    slot: Arc<OwnedSemaphorePermit>,
    cut: Arc<Notify>,
) -> Result<(Response<Relay>, BodyFormat), Undelivered> {
    let (answer, answered) = oneshot::channel();
    deliveries.spawn(async move {
        let _slot = slot;
        let Webhook {
            parts,
            body,
            exchange,
        } = webhook;
        // Se suelta después que el cuerpo de la respuesta, que anota su propio resultado.
        let unfinished = Unfinished(Arc::clone(&exchange));
        let undelivered = |undelivered: Undelivered| {
            exchange.finish(Err(undelivered.reason.clone()));
            Err(undelivered)
        };
        let mut deadline = Box::pin(sleep(limit));
        let sent = async {
            send(
                &target,
                address(&target, parts, body.bytes)?,
                body.room,
                &exchange,
                limit,
                &mut deadline,
            )
            .await
        };
        let Sent {
            response,
            format,
            connection,
            whole,
        } = match sent.await {
            Ok(sent) => sent,
            Err(error) => {
                // Si el remitente ya no está, basta con la captura.
                let _ = answer.send(undelivered(error));
                return;
            }
        };
        exchange.respond(response.status(), response.headers(), format);
        let accepted = response.status().is_success();
        let (mut parts, body) = response.into_parts();
        let (is_empty, length) = (body.is_end_stream(), body.size_hint().exact());
        let mut body = Tap::new(
            Answer {
                body,
                // Un rechazo no promete nada, y quien rechaza no suele leer el resto.
                whole: accepted.then_some(whole),
                held: None,
                ended: false,
            },
            Side::Response,
            format,
            Arc::clone(&exchange),
        );
        remove_hop_by_hop(&mut parts.headers);
        // Puede venir repetida, y hyper no la enviaría así.
        if let Some(length) = length
            && parts.headers.contains_key(CONTENT_LENGTH)
        {
            parts.headers.insert(CONTENT_LENGTH, length.into());
        }
        parts.version = Version::HTTP_11;
        // Sin apenas margen: si el remitente lee despacio, el destino espera.
        let (sender, frames) = mpsc::channel(1);
        if accepted {
            let first = select! {
                first = body.frame() => match first {
                    Some(Err(error)) => Err(Undelivered {
                        status: StatusCode::BAD_GATEWAY,
                        reason: error_chain(&*error),
                    }),
                    first => Ok(first),
                },
                () = &mut deadline => Err(Undelivered {
                    status: StatusCode::GATEWAY_TIMEOUT,
                    reason: format!("el destino no recibió el webhook entero en {limit:?}"),
                }),
            };
            match first {
                // Cabe: es lo primero que se envía.
                Ok(first) => drop(sender.try_send(first)),
                Err(error) => {
                    // La captura guarda la respuesta que va a recibir el remitente, y no esta.
                    let error = undelivered(error);
                    drop(body);
                    let _ = answer.send(error);
                    return;
                }
            }
        }
        let relay = Relay { frames, is_empty };
        // Si el remitente ya no está, la respuesta se recibe igual.
        let _ = answer.send(Ok((Response::from_parts(parts, relay), format)));
        let last = select! {
            last = relay_frames(&mut body, &sender) => last,
            () = &mut deadline => {
                exchange.finish(Err(format!("la respuesta del destino no terminó en {limit:?}")));
                cut.notify_one();
                return;
            }
        };
        // El destino ya ha terminado: lo que quede es cosa del remitente.
        drop((body, connection, unfinished, exchange));
        let _ = sender.send(last).await;
    });
    answered.await.unwrap_or_else(|_| {
        Err(Undelivered {
            status: StatusCode::BAD_GATEWAY,
            reason: "la entrega se interrumpió".to_owned(),
        })
    })
}

/// Pasa la respuesta del destino al remitente mientras esté y devuelve lo que la termina: un error o su
/// final.
async fn relay_frames(body: &mut Tap<Answer>, sender: &mpsc::Sender<RelayedFrame>) -> RelayedFrame {
    loop {
        let frame = body.frame().await;
        if !matches!(frame, Some(Ok(_))) {
            return frame;
        }
        // Solo falla si el remitente se ha ido.
        let _ = sender.send(frame).await;
    }
}

/// Cuerpo de la respuesta, tal como lo envía el destino.
///
/// Puede llegar antes de que el destino lea todo el webhook. Hasta entonces retiene siempre lo último que
/// ha llegado, para que nadie la dé por terminada, y lo demás lo deja pasar: el destino puede necesitar
/// que se lea para seguir leyendo él. Si el webhook no llega a enviarse, acaba en error.
#[derive(Debug)]
struct Answer {
    body: Incoming,
    /// Avisa cuando el webhook está enviado entero. Falta si ya lo está o si da igual.
    whole: Option<oneshot::Receiver<()>>,
    held: Option<Frame<Bytes>>,
    ended: bool,
}

impl Body for Answer {
    type Data = Bytes;
    type Error = RelayError;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<RelayedFrame> {
        let this = &mut *self;
        while let Some(whole) = &mut this.whole {
            match Pin::new(whole).poll(cx) {
                Poll::Ready(Ok(())) => {
                    this.whole = None;
                    // Aunque no haya nada retenido, quien espera tiene que saber que ya puede contestar.
                    let held = this.held.take();
                    let frame = held.unwrap_or_else(|| Frame::data(Bytes::new()));
                    return Poll::Ready(Some(Ok(frame)));
                }
                Poll::Ready(Err(_)) => {
                    let reason = "el destino cerró la conexión sin recibir el webhook entero";
                    return Poll::Ready(Some(Err(reason.into())));
                }
                Poll::Pending if this.ended => return Poll::Pending,
                Poll::Pending => {}
            }
            match ready!(Pin::new(&mut this.body).poll_frame(cx)?) {
                Some(frame) => {
                    if let Some(previous) = this.held.replace(frame) {
                        return Poll::Ready(Some(Ok(previous)));
                    }
                }
                None => this.ended = true,
            }
        }
        if this.ended {
            return Poll::Ready(None);
        }
        Pin::new(&mut this.body).poll_frame(cx).map_err(Into::into)
    }

    fn is_end_stream(&self) -> bool {
        self.whole.is_none() && (self.ended || self.body.is_end_stream())
    }
}

/// Cuerpo de la respuesta del destino, tal como lo recibe el remitente.
#[derive(Debug)]
pub(super) struct Relay {
    frames: mpsc::Receiver<RelayedFrame>,
    is_empty: bool,
}

impl Body for Relay {
    type Data = Bytes;
    type Error = RelayError;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<RelayedFrame> {
        // Si la entrega se corta, el remitente no puede creer que la respuesta acaba ahí.
        let cut = || Some(Err("la entrega se interrumpió".into()));
        Poll::Ready(ready!(self.frames.poll_recv(cx)).unwrap_or_else(cut))
    }

    fn is_end_stream(&self) -> bool {
        self.is_empty
    }
}

/// Lo que hay cuando el destino empieza a contestar.
#[derive(Debug)]
struct Sent {
    response: Response<Incoming>,
    /// El que dio el destino al cuerpo: `Connection` puede nombrar la cabecera que lo dice.
    format: BodyFormat,
    connection: JoinSet<()>,
    /// Avisa cuando la petición está enviada entera. Falla si la conexión se cierra antes.
    whole: oneshot::Receiver<()>,
}

/// Conexión con el destino que avisa cuando ha enviado entera la petición. hyper no lo dice: su conexión
/// no termina hasta que acaba la respuesta, y puede terminar bien sin haberla enviado.
#[derive(Debug)]
struct Outgoing {
    stream: TcpStream,
    /// Falta si la petición ya está enviada.
    pending: Option<Pending>,
}

#[derive(Debug)]
struct Pending {
    body: Bytes,
    /// La memoria que ocupa `body`, que queda libre a la vez.
    _room: Option<OwnedSemaphorePermit>,
    /// A quién avisar cuando esté enviada.
    whole: oneshot::Sender<()>,
}

impl AsyncRead for Outgoing {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Outgoing {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    /// hyper solo llega aquí con sus búferes vacíos. Si además ya no tiene ninguna parte del cuerpo, es
    /// que lo ha escrito todo. Una petición sin cuerpo se da por enviada desde el principio.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(Pin::new(&mut self.stream).poll_flush(cx))?;
        let is_whole = |pending: &mut Pending| pending.body.is_empty() || pending.body.is_unique();
        if let Some(pending) = self.pending.take_if(is_whole) {
            // Solo falla si la entrega ya ha terminado.
            let _ = pending.whole.send(());
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Envía la petición y espera las cabeceras de la respuesta. Al soltar el `JoinSet` se cierra la
/// conexión. No basta con soltar la respuesta: hyper seguiría intentando enviar lo que el destino no lee.
///
/// La conexión no sirve para otro webhook: el destino podría cerrarla justo al enviarlo, y no se sabría
/// si lo recibió.
async fn send(
    target: &WebhookTarget,
    request: Request<Chunks>,
    room: Option<OwnedSemaphorePermit>,
    exchange: &Exchange,
    limit: Duration,
    deadline: &mut Pin<Box<Sleep>>,
) -> Result<Sent, Undelivered> {
    let authority = target.authority();
    let bad_gateway = |reason| Undelivered {
        status: StatusCode::BAD_GATEWAY,
        reason,
    };
    let unreachable =
        |why: String| bad_gateway(format!("no se pudo conectar con {authority}{why}"));
    let before = exchange.store().receivers();
    let stream = select! {
        stream = target.connect() => stream.map_err(|error| unreachable(format!(": {error}")))?,
        // No es un 504: el destino no ha recibido nada.
        () = &mut *deadline => return Err(unreachable(format!(" en {limit:?}"))),
    };
    // El destino puede ser otro receptor de la misma captura.
    let link = match exchange.store().peer(&stream, &before) {
        Peer::Other => None,
        Peer::Receiver(receiver) => {
            let link = receiver.announce(&stream, exchange.is_replay());
            Some(link.map_err(|error| unreachable(format!(": {error}")))?)
        }
        // No se le puede anunciar: guardaría una repetición como un webhook nuevo.
        Peer::Unsure => {
            return Err(unreachable(
                ": su receptor empezó o se detuvo mientras tanto".to_owned(),
            ));
        }
    };
    let failed = |error: hyper::Error| {
        bad_gateway(format!(
            "{authority} no contestó bien: {}",
            error_chain(&error)
        ))
    };
    let (sent, whole) = oneshot::channel();
    let stream = Outgoing {
        stream,
        pending: Some(Pending {
            body: request.body().0.clone(),
            _room: room,
            whole: sent,
        }),
    };
    let (mut sender, connection) = http1::Builder::new()
        .preserve_header_case(true)
        .handshake(TokioIo::new(stream))
        .await
        .map_err(failed)?;
    let mut task = JoinSet::new();
    // Si falla, lo dicen también `sender`, `whole` o el cuerpo de la respuesta.
    task.spawn(async { drop(connection.await) });
    let response = select! {
        response = sender.send_request(request) => response.map_err(failed)?,
        () = deadline => return Err(Undelivered {
            status: StatusCode::GATEWAY_TIMEOUT,
            reason: format!("{authority} no contestó en {limit:?}"),
        }),
    };
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        return Err(bad_gateway(format!(
            "{authority} cambió de protocolo sin que nadie se lo pidiera"
        )));
    }
    Ok(Sent {
        format: Link::answered(link.as_deref(), response.headers()),
        response,
        connection: task,
        whole,
    })
}

/// Deja la petición como la va a recibir el destino. Solo cambia lo que es de cada conexión, `Host` y la
/// ruta; los parámetros se conservan.
fn address(
    target: &WebhookTarget,
    mut parts: request::Parts,
    body: Bytes,
) -> Result<Request<Chunks>, Undelivered> {
    let invalid = || Undelivered {
        status: StatusCode::BAD_REQUEST,
        reason: "los parámetros de la URL no son válidos".to_owned(),
    };
    let path = match parts.uri.query() {
        Some(query) => format!("{}?{query}", target.path()),
        None => target.path().to_owned(),
    };
    parts.uri = path.parse::<PathAndQuery>().map_err(|_| invalid())?.into();
    parts.version = Version::HTTP_11;
    let headers = &mut parts.headers;
    remove_hop_by_hop(headers);
    // El cuerpo ya está aquí: no hay que esperar permiso para enviarlo.
    headers.remove(EXPECT);
    // Solo se envía el cuerpo, sin los campos finales que anuncia.
    headers.remove(TRAILER);
    headers.insert(CONNECTION, HeaderValue::from_static("close"));
    let host = HeaderValue::from_str(target.authority().as_str()).map_err(|_| invalid())?;
    headers.insert(HOST, host);
    if body.is_empty() {
        // hyper quitaría el `chunked`, y hay servidores que exigen saber que está vacío.
        headers.remove(TRANSFER_ENCODING);
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
    }
    Ok(Request::from_parts(parts, Chunks(body)))
}

#[cfg(test)]
mod tests {
    use std::{future::poll_fn, net::Ipv4Addr, pin::pin};

    use tokio::{io::AsyncReadExt, net::TcpListener};

    use super::*;
    use crate::{CaptureConfig, CaptureStore};

    /// El destino es otro receptor de la misma captura, que guardaría una repetición como un webhook nuevo.
    #[tokio::test]
    async fn nothing_is_sent_to_a_receiver_that_stops_while_connecting() {
        let captures = CaptureStore::open(CaptureConfig::default()).await.unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let receiving = captures.receiving(&[addr]);
        let target = addr.to_string().parse().unwrap();
        let host = HeaderValue::from_static("a.example");
        let exchange = captures.begin_webhook(&Request::new(()), &host, true);
        let limit = Duration::from_secs(5);
        let mut deadline = Box::pin(sleep(limit));
        let request = Request::new(Chunks(Bytes::from_static(b"1")));
        let mut sending = pin!(send(
            &target,
            request,
            None,
            &exchange,
            limit,
            &mut deadline
        ));
        // Ya ha mirado qué receptores hay, pero no ha conectado.
        let waits = poll_fn(|cx| Poll::Ready(sending.as_mut().poll(cx).is_pending())).await;
        assert!(waits);
        drop(receiving);
        let Err(undelivered) = sending.await else {
            panic!("se entregó");
        };
        assert_eq!(undelivered.status, StatusCode::BAD_GATEWAY);
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(stream.read_to_end(&mut Vec::new()).await.unwrap(), 0);
    }
}
