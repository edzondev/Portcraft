//! Entrega de un webhook a su destino y recepción de lo que contesta.
//!
//! Cada una es una tarea del receptor, y no de la conexión con el remitente: hyper deja de atender una
//! respuesta cuando no la puede escribir, y entonces nadie leería al destino ni miraría el plazo.

use std::{
    mem,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll, ready},
    time::Duration,
};

use http_body_util::{BodyExt, Either};
use hyper::{
    Request, Response, StatusCode, Version,
    body::{Body, Bytes, Frame, Incoming},
    client::conn::http1,
    header::{CONNECTION, CONTENT_LENGTH, EXPECT, HOST, HeaderValue, TRANSFER_ENCODING},
    http::{request, uri::PathAndQuery},
};
use hyper_util::rt::TokioIo;
use tokio::{
    select,
    sync::{Notify, OwnedSemaphorePermit, mpsc, oneshot},
    task::JoinSet,
    time::{Sleep, sleep},
};

use super::WebhookTarget;
use crate::{
    capture::{Exchange, Side, Tap},
    error_chain,
    forward::remove_hop_by_hop,
    replay::Chunks,
};

type RelayError = <Tap as Body>::Error;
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
    pub(super) body: Bytes,
    pub(super) exchange: Arc<Exchange>,
}

/// Por qué no hay respuesta del destino, con el status que recibe el remitente. No contiene la ruta ni
/// nada de la petición: el remitente está fuera de este equipo.
#[derive(Debug)]
pub(super) struct Undelivered {
    pub(super) status: StatusCode,
    pub(super) reason: String,
}

/// Entrega `webhook` y devuelve la respuesta en cuanto llegan sus cabeceras. No sigue redirecciones:
/// llevarían a donde diga el destino.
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
) -> Result<Response<Relay>, Undelivered> {
    let (answer, answered) = oneshot::channel();
    deliveries.spawn(async move {
        let _slot = slot;
        let Webhook {
            parts,
            body,
            exchange,
        } = webhook;
        let mut deadline = Box::pin(sleep(limit));
        let sent = async {
            send(
                &target,
                address(&target, parts, body)?,
                limit,
                &mut deadline,
            )
            .await
        };
        let (response, connection) = match sent.await {
            Ok(sent) => sent,
            Err(undelivered) => {
                // Normalmente lo anota quien contesta al remitente.
                if let Err(Err(unseen)) = answer.send(Err(undelivered)) {
                    exchange.finish(Err(unseen.reason));
                }
                return;
            }
        };
        exchange.respond(response.status(), response.headers());
        let (mut parts, body) = response.into_parts();
        // Con las cabeceras que envió el destino: `Connection` puede nombrar la que dice qué hay que
        // tapar en el cuerpo.
        let mut body = Tap::new(
            Either::Left(body),
            Side::Response,
            &parts.headers,
            Arc::clone(&exchange),
        );
        remove_hop_by_hop(&mut parts.headers);
        parts.version = Version::HTTP_11;
        // Sin apenas margen: si el remitente lee despacio, el destino espera.
        let (sender, frames) = mpsc::channel(1);
        let relay = Relay {
            frames,
            is_empty: body.is_end_stream(),
        };
        // Si el remitente ya no está, la respuesta se recibe igual.
        let _ = answer.send(Ok(Response::from_parts(parts, relay)));
        let last = select! {
            last = relay_frames(&mut body, &sender) => last,
            () = &mut deadline => {
                exchange.finish(Err(format!("la respuesta del destino no terminó en {limit:?}")));
                cut.notify_one();
                return;
            }
        };
        // El destino ya ha terminado: lo que quede es cosa del remitente.
        drop((body, connection, exchange));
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
async fn relay_frames(body: &mut Tap, sender: &mpsc::Sender<RelayedFrame>) -> RelayedFrame {
    loop {
        let frame = body.frame().await;
        if !matches!(frame, Some(Ok(_))) {
            return frame;
        }
        // Solo falla si el remitente se ha ido.
        let _ = sender.send(frame).await;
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

/// Envía la petición y espera las cabeceras de la respuesta. Al soltar el `JoinSet` se cierra la
/// conexión. No basta con soltar la respuesta: hyper seguiría intentando enviar lo que el destino no lee.
///
/// La conexión no sirve para otro webhook: el destino podría cerrarla justo al enviarlo, y no se sabría
/// si lo recibió.
async fn send(
    target: &WebhookTarget,
    request: Request<Chunks>,
    limit: Duration,
    deadline: &mut Pin<Box<Sleep>>,
) -> Result<(Response<Incoming>, JoinSet<()>), Undelivered> {
    let authority = target.authority();
    let bad_gateway = |reason| Undelivered {
        status: StatusCode::BAD_GATEWAY,
        reason,
    };
    let unreachable =
        |why: String| bad_gateway(format!("no se pudo conectar con {authority}{why}"));
    let stream = select! {
        stream = target.connect() => stream.map_err(|error| unreachable(format!(": {error}")))?,
        // No es un 504: el destino no ha recibido nada.
        () = &mut *deadline => return Err(unreachable(format!(" en {limit:?}"))),
    };
    let failed = |error: hyper::Error| {
        bad_gateway(format!(
            "{authority} no contestó bien: {}",
            error_chain(&error)
        ))
    };
    let (mut sender, connection) = http1::Builder::new()
        .preserve_header_case(true)
        .handshake(TokioIo::new(stream))
        .await
        .map_err(failed)?;
    let mut task = JoinSet::new();
    // Si falla, lo dice también `sender` o el cuerpo de la respuesta.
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
    Ok((response, task))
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
