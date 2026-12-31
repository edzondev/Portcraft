//! Copia del tráfico que cruza el proxy, para mostrarla en la interfaz.
//!
//! Las entradas recientes viven en memoria; los cuerpos de más de 64 KB, en una base de datos
//! SQLite temporal, a la que pasan enteras las entradas que ya no caben en memoria. Nada de esto
//! sobrevive al cierre del store.
//!
//! Los mensajes de un WebSocket y los eventos SSE se guardan según llegan, en memoria mientras dure.
//!
//! Solo se capturan las peticiones que el proxy ve y reenvía, y las que se repiten desde la captura.
//! No aparecen las que rechaza por su cuenta, los túneles `CONNECT` sin interceptar ni los clientes
//! que no aceptan su certificado. Del receptor de webhooks se captura cada petición, también las que
//! rechaza, salvo las repeticiones, que ya constan.
//!
//! Ningún método necesita un runtime de Tokio, así que se pueden llamar desde el ejecutor de GPUI.

mod body;
mod messages;
mod redact;
mod spill;
mod sse;
mod storage;

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    env, fmt, io,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Instant, SystemTime},
};

use hyper::{HeaderMap, Request, StatusCode, Version, header::HeaderValue};
use tokio::{
    net::TcpStream,
    sync::{broadcast, watch},
};

pub use body::CapturedBody;
pub(crate) use body::{Source, Tap, to_usize};
use messages::MessageLog;
pub use messages::{Direction, MessageKind, StreamMessage, StreamMessages};
use redact::Masker;
pub(crate) use redact::{BodyFormat, media_type};
pub use spill::Discarded;
use spill::{Slot, Spilled, WeakStore};
use storage::Storage;

/// Texto que sustituye a lo que se tapa en las cabeceras y en las URL.
pub const REDACTED: &str = "[REDACTADO]";

/// Cabeceras cuyo valor da acceso a una cuenta. `HeaderName` siempre está en minúsculas.
const SECRET_HEADERS: [&str; 8] = [
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "api-key",
    // La contraseña de un webhook va tal cual; las firmas de otros servicios no la revelan.
    "x-gitlab-token",
    "x-telegram-bot-api-secret-token",
];

/// Cabeceras con una URL, que puede llevar los mismos secretos que la de la petición.
const URL_HEADERS: [&str; 3] = ["location", "content-location", "referer"];

/// Subprotocolos de un WebSocket, entre los que puede viajar un token.
const SUBPROTOCOL_HEADER: &str = "sec-websocket-protocol";

/// Eventos que puede acumular un suscriptor antes de empezar a perder los más antiguos.
const EVENT_CAPACITY: usize = 1024;

/// Un solo stream ocupa como mucho esta parte de [`CaptureConfig::max_stream_memory`], para que uno
/// con mucho tráfico no deje sin mensajes a los demás.
const STREAM_SHARE: usize = 8;

/// Copias de tamaño máximo que caben en la memoria de las repeticiones.
const REPLAY_BODIES: u64 = 8;

/// Límites de la captura.
#[derive(Clone, Debug)]
pub struct CaptureConfig {
    /// Intercambios que se conservan en memoria. Al llegar uno más, el más antiguo de los que han
    /// terminado pasa a la base de datos temporal, salvo que sea una repetición: esas se quedan, y solo
    /// se descarta alguna si no queda otra cosa que pasar.
    ///
    /// Se puede superar con los que siguen en curso y, mientras el disco no dé abasto, hasta el doble.
    ///
    /// Cada uno retiene en memoria sus cabeceras y como máximo 128 KB de cuerpos. Los mensajes de
    /// los streams van aparte. También los cuerpos de las repeticiones, que nunca se escriben en
    /// disco: entre todos ocupan como mucho ocho veces `max_body_size`, sin contar los que se están
    /// recibiendo, y al llegar ahí se vacían los más antiguos.
    pub max_entries: usize,
    /// Bytes que se guardan de cada cuerpo. El resto se reenvía igual, pero no se copia.
    pub max_body_size: u64,
    /// Memoria para los mensajes de WebSocket y los eventos SSE de todos los intercambios juntos.
    /// Con 0 no se guarda ninguno.
    ///
    /// Un stream puede ocupar hasta la octava parte; después descarta sus mensajes más antiguos.
    /// Si entre todos llegan al límite, se vacían los intercambios más antiguos.
    pub max_stream_memory: usize,
    /// Bytes que se guardan en la base de datos temporal, que ocupa algo más por su propia estructura.
    /// Al pasar de ahí se descartan los intercambios más antiguos de los que ya no están en memoria.
    ///
    /// Cuenta también los cuerpos grandes de los que siguen en memoria, pero no los que se están
    /// recibiendo. Los que están en memoria no se descartan por esto, así que sus cuerpos pueden
    /// superarlo. Con 0 no pasa ninguno a disco: al salir de la memoria se descartan.
    pub max_disk_size: u64,
    /// Memoria para la lista de los intercambios que están en disco, de los que solo se conserva su
    /// fila. Al llenarse se descartan los más antiguos.
    pub max_index_memory: usize,
    /// Carpeta de la base de datos temporal. Se crea si no existe.
    pub directory: PathBuf,
    /// Sustituye por [`REDACTED`] los valores de las cabeceras con credenciales, los tokens que
    /// van en la lista de subprotocolos de un WebSocket y, en las URL, los parámetros sensibles
    /// (`access_token`, `code`, `password`…) y el `usuario:clave` que puede ir antes del host.
    pub redact_secrets: bool,
    /// Qué se guarda de los cuerpos y de los mensajes. Es independiente de `redact_secrets`.
    pub bodies: BodyPolicy,
}

/// Qué se guarda de los cuerpos, los mensajes de WebSocket y los eventos SSE. El tráfico se reenvía
/// intacto en todos los casos.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BodyPolicy {
    /// Tapa con `*`, sin cambiar la longitud, los textos y números de los campos sensibles en JSON
    /// y en formularios `application/x-www-form-urlencoded`. En los mensajes y en los eventos busca
    /// siempre JSON.
    ///
    /// Reconoce los campos por su nombre: contraseñas, tokens, claves de API y secretos y, solo en
    /// formularios, también `code`, `key`, `sig` y `signature`. Si está comprimido, o si las
    /// cabeceras dicen que es las dos cosas, no se puede revisar: se guarda su tamaño pero no su
    /// contenido. Cualquier otro formato, incluido `multipart/form-data`, se guarda tal cual.
    #[default]
    RedactSecrets,
    /// Guarda el contenido tal cual, con los secretos que lleve.
    Full,
    /// Guarda solo el tamaño.
    Omit,
}

impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            max_entries: 1000,
            max_body_size: 10 * 1024 * 1024,
            max_stream_memory: 64 * 1024 * 1024,
            max_disk_size: 1024 * 1024 * 1024,
            // Unas 40 000 filas.
            max_index_memory: 16 * 1024 * 1024,
            directory: env::temp_dir(),
            redact_secrets: true,
            bodies: BodyPolicy::default(),
        }
    }
}

/// Identificador de un intercambio. Crece con cada petición y no se reutiliza.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExchangeId(pub u64);

/// Esquema de la URL que pidió el cliente.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Https,
}

impl fmt::Display for Scheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Http => "http",
            Self::Https => "https",
        })
    }
}

/// Intercambio que sigue abierto y va recibiendo mensajes. Están en [`CaptureStore::get_messages`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamKind {
    WebSocket,
    /// Respuesta `text/event-stream`. Si llega comprimida no se pueden separar sus eventos.
    ServerSentEvents,
}

/// Versión de HTTP que usó el cliente con el proxy. Con el origen siempre es HTTP/1.1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Http10,
    Http11,
    Http2,
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Http10 => "HTTP/1.0",
            Self::Http11 => "HTTP/1.1",
            Self::Http2 => "HTTP/2",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExchangeState {
    InProgress,
    /// La respuesta terminó. Un 404 o un 500 del origen también son intercambios completos, y un
    /// stream SSE que el cliente deja de escuchar: no tiene otro final.
    Completed,
    /// El origen o el cliente fallaron antes de terminar. Contiene el motivo.
    Failed(String),
}

/// Lo que necesita una fila de la lista de tráfico.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExchangeSummary {
    pub id: ExchangeId,
    pub started_at: SystemTime,
    pub method: String,
    /// En un WebSocket también es `Http` o `Https`, que equivalen a `ws` y `wss`.
    pub scheme: Scheme,
    /// Host de la URL, sin credenciales y con el puerto si lo lleva. Dentro de un túnel se omite el
    /// puerto habitual del esquema.
    pub host: String,
    /// Ruta con la query, con los parámetros sensibles tapados.
    pub path: String,
    pub protocol: Protocol,
    /// Falta si no es un stream y mientras no hay respuesta.
    pub stream: Option<StreamKind>,
    /// Status que recibió el cliente. Falta mientras no hay respuesta.
    pub status: Option<u16>,
    /// Duración hasta el último byte. Falta mientras está en curso.
    pub duration_ms: Option<u64>,
    /// Bytes de cuerpo leídos del cliente. Es 0 hasta que termina el envío, salvo en un WebSocket:
    /// ahí es el contenido de los mensajes enviados hasta el momento.
    pub request_size: u64,
    /// Bytes de cuerpo recibidos del origen. Es 0 hasta que termina la respuesta, salvo en los
    /// streams, donde crece con cada mensaje.
    pub response_size: u64,
    pub state: ExchangeState,
    /// El intercambio que repite. Falta si la petición la envió un cliente.
    pub replay_of: Option<ExchangeId>,
    /// Si lo recibió un [`WebhookReceiver`](crate::WebhookReceiver). No cuenta lo que le envía el
    /// proxy, que consta aparte. Una repetición solo tiene su propia fila, que puede no llevar la marca
    /// hasta que conecta.
    pub webhook: bool,
}

/// Cabecera capturada. El nombre está en minúsculas y los bytes que no son UTF-8 aparecen como `�`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub name: String,
    pub value: String,
}

/// Copia de un intercambio en el momento de pedirla.
///
/// Las cabeceras son las que llegaron al proxy, antes de quitar las que son de cada conexión. La
/// excepción es `host`, que es siempre el que recibe el origen, salvo en un webhook: ahí es el que envió
/// el remitente. Los cuerpos están vacíos hasta que terminan de pasar. Los trailers no se capturan.
///
/// Los mensajes de un stream se piden con [`CaptureStore::get_messages`]. Un WebSocket no tiene
/// cuerpos; un stream SSE sí, y al terminar contiene el texto original de los eventos.
#[derive(Clone, Debug)]
pub struct ExchangeDetail {
    pub summary: ExchangeSummary,
    pub request_headers: Vec<Header>,
    pub response_headers: Vec<Header>,
    pub request_body: CapturedBody,
    pub response_body: CapturedBody,
}

/// Cambio en un intercambio. Cada `Started` va seguido de un `Completed` o un `Failed`, aunque
/// entretanto la entrada haya salido del store.
///
/// Los mensajes de un stream no generan eventos: uno con mucho tráfico expulsaría a los demás de la
/// cola. Quien muestre un stream abierto consulta [`CaptureStore::get_summary`] y
/// [`CaptureStore::get_messages`] a su ritmo.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CaptureEvent {
    Started(ExchangeSummary),
    Completed(ExchangeSummary),
    Failed(ExchangeSummary),
    /// Han salido de la captura sin que nadie la vaciara: ver [`CaptureStore::discarded`]. Todos habían
    /// terminado.
    Discarded(Vec<ExchangeId>),
}

/// Tráfico capturado. Clonarlo da otro acceso al mismo store.
///
/// Sigue disponible después de cerrar el proxy y se puede reutilizar al arrancar otro. La base de
/// datos se borra cuando no queda ninguna copia ni ningún [`ExchangeDetail`] que la use.
/// Si el proceso termina antes de borrarla, lo hace el siguiente [`CaptureStore::open`] en la misma
/// carpeta.
#[derive(Clone, Debug)]
pub struct CaptureStore(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    max_entries: usize,
    max_body_size: u64,
    max_stream_memory: usize,
    max_disk_size: u64,
    max_index_memory: usize,
    /// Memoria que ocupan los mensajes de todos los streams. Solo cambia con la entrada bloqueada.
    stream_memory: AtomicUsize,
    redact_secrets: bool,
    bodies: BodyPolicy,
    storage: Storage,
    recent: Mutex<Recent>,
    events: broadcast::Sender<CaptureEvent>,
    /// Los receptores de webhooks en marcha que guardan aquí lo que reciben.
    receivers: Mutex<Vec<Receiver>>,
}

/// La lista de intercambios.
///
/// Para no bloquearse, quien necesite esto y una entrada bloquea primero esto.
#[derive(Debug)]
struct Recent {
    next_id: u64,
    /// Los anteriores se descartaron al vaciar la captura.
    first_id: ExchangeId,
    /// Los que están en memoria, ordenados por id.
    entries: VecDeque<Slot>,
    /// Los que están en SQLite.
    spilled: BTreeMap<ExchangeId, Box<Spilled>>,
    /// Bytes que ocupan en SQLite los que han terminado, estén donde estén.
    disk: u64,
    /// Memoria que ocupa `spilled`.
    index_memory: usize,
    /// Los que no se pueden descartar: ver [`CaptureStore::protect`].
    protected: Vec<ExchangeId>,
    discarded: Discarded,
}

#[derive(Debug)]
struct Entry {
    detail: ExchangeDetail,
    /// `None` cuando la entrada sale del store: nadie podría ver los mensajes que lleguen después.
    messages: Option<MessageLog>,
    /// Si es para un receptor de webhooks, tanto si la capturó él como quien se la envió: el proxy o
    /// una repetición.
    to_receiver: bool,
    /// Con el que se capturó el cuerpo de la petición. Sus cabeceras pueden no decirlo.
    request_format: BodyFormat,
}

/// Un receptor de webhooks y las direcciones en las que escucha. Otro que las ocupe después no es el
/// mismo.
#[derive(Clone, Debug)]
pub(crate) struct Receiver(Arc<Listening>);

#[derive(Debug)]
struct Listening {
    addrs: Vec<SocketAddr>,
    /// Conexiones que le ha anunciado quien las abrió, por su dirección local.
    links: Mutex<HashMap<SocketAddr, Arc<Link>>>,
}

/// Con quién es una conexión: ver [`CaptureStore::peer`].
#[derive(Debug)]
pub(crate) enum Peer {
    Receiver(Receiver),
    /// Un receptor empezó o se detuvo mientras se conectaba: puede ser con él o con quien tuviera su puerto
    /// antes o después.
    Unsure,
    Other,
}

/// Lo que comparten un receptor y quien le envía algo desde esta misma captura, sin que pase por su
/// conexión. Solo sirve para una petición: quien la abre no puede enviar otra por ella.
#[derive(Debug)]
pub(crate) struct Link {
    /// Lo que envía es una repetición, que ya consta en la captura.
    is_replay: bool,
    /// El de la respuesta del destino. El receptor quita de ella las cabeceras que nombra `Connection`.
    answer: OnceLock<BodyFormat>,
}

impl Link {
    pub(crate) fn is_replay(&self) -> bool {
        self.is_replay
    }

    /// Hay que llamarlo antes de responder.
    pub(crate) fn answer(&self, format: BodyFormat) {
        // Solo falla si ya había otro, y no hay más que una respuesta.
        let _ = self.answer.set(format);
    }

    /// Formato de una respuesta que llega con `headers`, por `link` si es de un receptor.
    pub(crate) fn answered(link: Option<&Self>, headers: &HeaderMap) -> BodyFormat {
        link.and_then(|link| link.answer.get().copied())
            .unwrap_or_else(|| BodyFormat::of(headers))
    }
}

impl Receiver {
    pub(crate) fn listens_on(&self, addr: SocketAddr) -> bool {
        self.0.addrs.contains(&addr)
    }

    /// El mismo en todas sus direcciones.
    pub(crate) fn port(&self) -> u16 {
        self.0.addrs.first().map_or(0, SocketAddr::port)
    }

    pub(crate) fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Le anuncia una conexión con él. Hay que hacerlo antes de enviar nada por ella. Sirve aunque ya no
    /// conste entre los que están en marcha: puede estar atendiéndola todavía.
    pub(crate) fn announce(&self, stream: &TcpStream, is_replay: bool) -> io::Result<Arc<Link>> {
        let link = Arc::new(Link {
            is_replay,
            answer: OnceLock::new(),
        });
        lock(&self.0.links).insert(stream.local_addr()?, Arc::clone(&link));
        Ok(link)
    }

    /// Lo que se anunció de la conexión que llega desde esa dirección, si se anunció.
    pub(crate) fn link(&self, from: SocketAddr) -> Option<Arc<Link>> {
        lock(&self.0.links).get(&from).cloned()
    }

    /// Lo llama el receptor cuando termina con la conexión, y no quien la abrió: puede irse antes de que
    /// la atienda, y lo que hubiera enviado llega igual.
    pub(crate) fn forget(&self, from: SocketAddr) {
        lock(&self.0.links).remove(&from);
    }
}

/// Mantiene un receptor entre los que están en marcha. Tiene que durar menos que sus puertos: así, si
/// consta antes y después de conectar con una dirección suya, la conexión es con él.
#[derive(Debug)]
pub(crate) struct Receiving {
    store: CaptureStore,
    pub(crate) receiver: Receiver,
}

impl Drop for Receiving {
    fn drop(&mut self) {
        lock(&self.store.0.receivers).retain(|receiver| !receiver.is(&self.receiver));
    }
}

impl CaptureStore {
    /// Crea la base de datos temporal y borra las que dejaron otros procesos al morir.
    pub async fn open(config: CaptureConfig) -> io::Result<Self> {
        Ok(Self(Arc::new(Inner {
            max_entries: config.max_entries,
            max_body_size: config.max_body_size,
            max_stream_memory: config.max_stream_memory,
            max_disk_size: config.max_disk_size,
            max_index_memory: config.max_index_memory,
            stream_memory: AtomicUsize::new(0),
            redact_secrets: config.redact_secrets,
            bodies: config.bodies,
            storage: Storage::open(config.directory).await?,
            recent: Mutex::new(Recent {
                next_id: 0,
                first_id: ExchangeId(0),
                entries: VecDeque::new(),
                spilled: BTreeMap::new(),
                disk: 0,
                index_memory: 0,
                protected: Vec::new(),
                discarded: Discarded::default(),
            }),
            events: broadcast::Sender::new(EVENT_CAPACITY),
            receivers: Mutex::default(),
        })))
    }

    /// Recibe los eventos a partir de ahora.
    ///
    /// Quien va lento no frena al proxy: pierde los eventos más antiguos y recibe
    /// `RecvError::Lagged`. En ese caso hay que volver a pedir [`CaptureStore::list_summaries`].
    pub fn subscribe(&self) -> broadcast::Receiver<CaptureEvent> {
        self.0.events.subscribe()
    }

    /// Intercambios conservados, en memoria o en disco, del más antiguo al más reciente.
    pub fn list_summaries(&self) -> Vec<ExchangeSummary> {
        let recent = lock(&self.0.recent);
        let on_disk = recent.spilled.values();
        let mut summaries: Vec<_> = on_disk.map(|spilled| spilled.summary.clone()).collect();
        let in_memory = recent.entries.iter();
        summaries.extend(in_memory.map(|slot| lock(&slot.entry).detail.summary.clone()));
        drop(recent);
        summaries.sort_by_key(|summary| summary.id);
        summaries
    }

    /// Solo de los que están en memoria: `None` también si ha pasado a disco, donde lo busca
    /// [`CaptureStore::load_detail`].
    pub fn get_detail(&self, id: ExchangeId) -> Option<ExchangeDetail> {
        self.entry(id).map(|entry| lock(&entry).detail.clone())
    }

    /// Lo que necesita la fila de un intercambio, esté en memoria o en disco. Sirve para seguir uno en
    /// curso. `None` si ya se descartó.
    pub fn get_summary(&self, id: ExchangeId) -> Option<ExchangeSummary> {
        lock(&self.0.recent).read(
            id,
            |entry| entry.detail.summary.clone(),
            |spilled| spilled.summary.clone(),
        )
    }

    /// Mensajes que se conservan de un stream a partir de la posición `from`. Para recibir solo los
    /// nuevos hay que pedir desde el siguiente al último que se tenga. Si no es un stream, no hay
    /// mensajes.
    ///
    /// Solo de los que están en memoria: `None` también si ha pasado a disco, donde los busca
    /// [`CaptureStore::load_messages`].
    pub fn get_messages(&self, id: ExchangeId, from: u64) -> Option<StreamMessages> {
        let entry = self.entry(id)?;
        let messages = lock(&entry).messages.as_ref()?.since(from);
        Some(messages)
    }

    /// Anota que un receptor de webhooks ya escucha en estas direcciones.
    pub(crate) fn receiving(&self, addrs: &[SocketAddr]) -> Receiving {
        let receiver = Receiver(Arc::new(Listening {
            addrs: addrs.to_vec(),
            links: Mutex::default(),
        }));
        lock(&self.0.receivers).push(receiver.clone());
        Receiving {
            store: self.clone(),
            receiver,
        }
    }

    /// Los receptores de webhooks que están ahora en marcha.
    pub(crate) fn receivers(&self) -> Vec<Receiver> {
        lock(&self.0.receivers).clone()
    }

    /// Con quién es `stream`. `before` son los receptores que estaban en marcha antes de conectar: si uno
    /// lo sigue estando, nadie más ha podido tener su puerto.
    pub(crate) fn peer(&self, stream: &TcpStream, before: &[Receiver]) -> Peer {
        // Solo falla si la conexión ya se cortó.
        let addr = stream.peer_addr().ok();
        let find = |receivers: &[Receiver]| {
            let is_peer = |receiver: &&Receiver| addr.is_some_and(|addr| receiver.listens_on(addr));
            receivers.iter().find(is_peer).cloned()
        };
        match (find(before), find(&self.receivers())) {
            (None, None) => Peer::Other,
            (Some(before), Some(after)) if before.is(&after) => Peer::Receiver(after),
            _ => Peer::Unsure,
        }
    }

    /// Si un intercambio era para un receptor de webhooks. `None` si ya se descartó.
    pub(crate) fn went_to_receiver(&self, id: ExchangeId) -> Option<bool> {
        lock(&self.0.recent).read(id, |entry| entry.to_receiver, |spilled| spilled.to_receiver)
    }

    /// Formato con el que se capturó el cuerpo de una petición. `None` si ya se descartó.
    pub(crate) fn request_format(&self, id: ExchangeId) -> Option<BodyFormat> {
        lock(&self.0.recent).read(
            id,
            |entry| entry.request_format,
            |spilled| spilled.request_format,
        )
    }

    fn entry(&self, id: ExchangeId) -> Option<Arc<Mutex<Entry>>> {
        lock(&self.0.recent).entry(id)
    }

    /// Descarta todo lo capturado, incluidos los intercambios en curso y lo que les quede por hacer a
    /// las repeticiones en marcha, que siguen sin dejar más rastro aquí.
    ///
    /// Devuelve el primer id que puede tener lo que se capture después. Los suscriptores todavía
    /// reciben el final de los anteriores que estuvieran en curso. La cuenta de
    /// [`CaptureStore::discarded`] vuelve a empezar.
    pub fn clear(&self) -> ExchangeId {
        let mut recent = lock(&self.0.recent);
        for slot in recent.entries.drain(..) {
            self.0.discard(&slot.entry);
        }
        recent.spilled.clear();
        recent.disk = 0;
        recent.index_memory = 0;
        recent.discarded = Discarded::default();
        recent.first_id = ExchangeId(recent.next_id);
        self.0.storage.forget_before(recent.first_id);
        self.0.storage.prune();
        recent.first_id
    }

    /// Registra una petición y avisa a los suscriptores. Si no llega de un cliente, `replay_of` es el
    /// intercambio que repite. Cuando ese se descartó al vaciar la captura, no hace ninguna de las dos
    /// cosas: una repetición puede seguir en marcha después, y no debe devolverle nada.
    pub(crate) fn begin<B>(
        &self,
        request: &Request<B>,
        scheme: Scheme,
        host: &HeaderValue,
        replay_of: Option<ExchangeId>,
    ) -> Arc<Exchange> {
        let requester = replay_of.map_or(Requester::Client, Requester::Replay);
        self.register(request, scheme, host, requester)
    }

    /// Como [`CaptureStore::begin`], para una petición que llega al receptor de webhooks. Con
    /// `is_replay` no registra nada: ya lo hizo la repetición que la envía.
    pub(crate) fn begin_webhook<B>(
        &self,
        request: &Request<B>,
        host: &HeaderValue,
        is_replay: bool,
    ) -> Arc<Exchange> {
        let requester = if is_replay {
            Requester::ReplayedWebhook
        } else {
            Requester::Webhook
        };
        self.register(request, Scheme::Http, host, requester)
    }

    fn register<B>(
        &self,
        request: &Request<B>,
        scheme: Scheme,
        host: &HeaderValue,
        requester: Requester,
    ) -> Arc<Exchange> {
        let path = request
            .uri()
            .path_and_query()
            .map_or("/", |path| path.as_str());
        let mut recent = lock(&self.0.recent);
        // Con el bloqueo tomado: si la captura se vacía después, se lleva también este.
        let (cause, replay_of) = match requester {
            Requester::Client | Requester::Webhook => (Cause::Client, None),
            Requester::Replay(original) if original < recent.first_id => {
                (Cause::Unlisted, Some(original))
            }
            Requester::Replay(original) => (Cause::Replay, Some(original)),
            Requester::ReplayedWebhook => (Cause::Unlisted, None),
        };
        let webhook = requester == Requester::Webhook;
        let id = ExchangeId(recent.next_id);
        recent.next_id = recent.next_id.saturating_add(1);
        let summary = ExchangeSummary {
            id,
            started_at: SystemTime::now(),
            method: request.method().to_string(),
            scheme,
            host: String::from_utf8_lossy(host.as_bytes()).into_owned(),
            path: self.copy_url(path),
            protocol: match request.version() {
                Version::HTTP_10 => Protocol::Http10,
                Version::HTTP_2 => Protocol::Http2,
                _ => Protocol::Http11,
            },
            stream: None,
            status: None,
            duration_ms: None,
            request_size: 0,
            response_size: 0,
            state: ExchangeState::InProgress,
            replay_of,
            webhook,
        };
        let entry = Arc::new(Mutex::new(Entry {
            detail: ExchangeDetail {
                summary: summary.clone(),
                request_headers: self.copy_headers(request.headers()),
                response_headers: Vec::new(),
                request_body: CapturedBody::default(),
                response_body: CapturedBody::default(),
            },
            messages: (cause != Cause::Unlisted).then(MessageLog::default),
            to_receiver: webhook,
            request_format: BodyFormat::default(),
        }));

        let exchange = Arc::new(Exchange {
            id,
            store: self.clone(),
            cause,
            started: Instant::now(),
            entry: Arc::clone(&entry),
            outcome: OnceLock::new(),
            open: watch::Sender::new(()),
        });
        if cause == Cause::Unlisted {
            return exchange;
        }

        recent.entries.push_back(Slot::new(id, entry));
        // Con el bloqueo tomado, para que los `Started` salgan en el orden de los ids.
        self.emit(CaptureEvent::Started(summary));
        self.make_room(&mut recent);
        exchange
    }

    fn copy_headers(&self, headers: &HeaderMap) -> Vec<Header> {
        let mut awaiting_token = false;
        headers
            .iter()
            .map(|(name, value)| {
                let name = name.as_str();
                let value = String::from_utf8_lossy(value.as_bytes());
                Header {
                    name: name.to_owned(),
                    value: if self.0.redact_secrets {
                        redact_header(name, &value, &mut awaiting_token)
                    } else {
                        value.into_owned()
                    },
                }
            })
            .collect()
    }

    fn copy_url(&self, url: &str) -> String {
        if self.0.redact_secrets {
            redact::url(url)
        } else {
            url.to_owned()
        }
    }

    fn emit(&self, event: CaptureEvent) {
        // Solo falla si no hay suscriptores.
        let _ = self.0.events.send(event);
    }
}

/// Valor de una cabecera con sus credenciales tapadas. `name` está en minúsculas.
///
/// `awaiting_token` se comparte entre las cabeceras de un mensaje: ver [`redact::subprotocols`].
fn redact_header(name: &str, value: &str, awaiting_token: &mut bool) -> String {
    if SECRET_HEADERS.contains(&name) {
        REDACTED.to_owned()
    } else if name == SUBPROTOCOL_HEADER {
        redact::subprotocols(value, awaiting_token)
    } else if URL_HEADERS.contains(&name) {
        redact::url(value)
    } else {
        value.to_owned()
    }
}

/// Quita las cabeceras que la captura taparía, enteras o en parte.
pub(crate) fn remove_credentials(headers: &mut Vec<Header>) {
    let mut awaiting_token = false;
    headers.retain(|header| {
        let name = header.name.to_ascii_lowercase();
        redact_header(&name, &header.value, &mut awaiting_token) == header.value
    });
}

impl Inner {
    fn max_memory_per_stream(&self) -> usize {
        self.max_stream_memory / STREAM_SHARE
    }

    /// Bytes que se copian de un mensaje, para que quepa siempre en la parte de su stream.
    fn max_message_size(&self) -> usize {
        self.max_memory_per_stream()
            .saturating_sub(messages::OVERHEAD)
            .min(messages::MAX_DATA)
    }

    /// Cambia los mensajes de un stream y devuelve la memoria que ocupan los de todos.
    fn update_messages(&self, log: &mut MessageLog, change: impl FnOnce(&mut MessageLog)) -> usize {
        let before = log.memory();
        change(log);
        let after = log.memory();
        // `before` ya estaba sumado: la resta no puede pasar de cero. Va primero porque, al revés, otro
        // hilo podría contar dos veces este stream y vaciar uno que cabe.
        self.stream_memory.fetch_sub(before, Ordering::Relaxed);
        self.stream_memory
            .fetch_add(after, Ordering::Relaxed)
            .saturating_add(after)
    }

    /// Libera los mensajes de una entrada que sale del store e impide que guarde más.
    fn discard(&self, entry: &Mutex<Entry>) {
        if let Some(mut log) = lock(entry).messages.take() {
            self.update_messages(&mut log, MessageLog::clear);
        }
    }

    /// Vacía los streams más antiguos hasta que los demás quepan en el límite.
    fn free_stream_memory(&self) {
        for slot in &lock(&self.recent).entries {
            if self.stream_memory.load(Ordering::Relaxed) <= self.max_stream_memory {
                return;
            }
            if let Some(log) = &mut lock(&slot.entry).messages {
                self.update_messages(log, MessageLog::clear);
            }
        }
    }

    /// Vacía los cuerpos de las repeticiones más antiguas hasta que los demás quepan en el límite.
    fn free_replay_memory(&self) {
        let mut free = self.max_body_size.saturating_mul(REPLAY_BODIES);
        for slot in lock(&self.recent).entries.iter().rev() {
            let detail = &mut lock(&slot.entry).detail;
            if detail.summary.replay_of.is_some() {
                detail.response_body.keep_within(&mut free);
                detail.request_body.keep_within(&mut free);
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Side {
    Request,
    Response,
}

/// Quién envía una petición.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Requester {
    /// Un cliente del proxy.
    Client,
    /// Una repetición de este intercambio.
    Replay(ExchangeId),
    /// El remitente de un webhook.
    Webhook,
    /// Una repetición, vista por el receptor de webhooks al que llega.
    ReplayedWebhook,
}

/// Por qué hay un intercambio.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    /// Lo pidió un cliente del proxy o el remitente de un webhook.
    Client,
    Replay,
    /// No está en la captura y nadie sabe de él: repite uno que se descartó al vaciarla, o es lo que un
    /// receptor de webhooks recibe de una repetición, que ya consta donde se envió.
    Unlisted,
}

/// Intercambio en curso. Lo comparten la petición y sus dos cuerpos, y termina al soltarlo el
/// último: así un cliente que se va o un cierre del proxy tampoco lo dejan a medias.
#[derive(Debug)]
pub(crate) struct Exchange {
    id: ExchangeId,
    store: CaptureStore,
    cause: Cause,
    started: Instant,
    entry: Arc<Mutex<Entry>>,
    /// Cuenta el primer resultado; lo que ocurra después es consecuencia suya.
    outcome: OnceLock<Result<(), String>>,
    /// Nadie envía nada por él: solo importa que se cierra al terminar.
    open: watch::Sender<()>,
}

impl Exchange {
    pub(crate) fn id(&self) -> ExchangeId {
        self.id
    }

    /// Espera a que termine, con todo lo suyo ya en la captura. No lo mantiene abierto.
    pub(crate) fn ended(&self) -> impl Future<Output = ()> + use<> {
        let mut open = self.open.subscribe();
        async move {
            // Falla al cerrarse, que es lo que se espera.
            let _ = open.changed().await;
        }
    }

    /// La petición es para un receptor de webhooks. Si es una repetición, su fila es la del webhook: el
    /// receptor no añade otra.
    pub(crate) fn mark_to_receiver(&self) {
        let mut entry = lock(&self.entry);
        entry.to_receiver = true;
        entry.detail.summary.webhook |= self.cause == Cause::Replay;
    }

    pub(crate) fn is_replay(&self) -> bool {
        self.cause != Cause::Client
    }

    pub(crate) fn store(&self) -> &CaptureStore {
        &self.store
    }

    pub(crate) fn is_stream(&self) -> bool {
        lock(&self.entry).detail.summary.stream.is_some()
    }

    /// Con un status 101, lo que sigue es un WebSocket. `format` es el del cuerpo, que `headers` puede no
    /// decir.
    pub(crate) fn respond(&self, status: StatusCode, headers: &HeaderMap, format: BodyFormat) {
        let stream = if status == StatusCode::SWITCHING_PROTOCOLS {
            Some(StreamKind::WebSocket)
        } else {
            format
                .is_event_stream()
                .then_some(StreamKind::ServerSentEvents)
        };
        let mut headers = self.store.copy_headers(headers);
        let mut entry = lock(&self.entry);
        let detail = &mut entry.detail;
        if self.store.0.redact_secrets {
            let subprotocols = |header: &&mut Header| header.name == SUBPROTOCOL_HEADER;
            for selected in headers.iter_mut().filter(subprotocols) {
                let requested = detail
                    .request_headers
                    .iter()
                    .filter(|header| header.name == SUBPROTOCOL_HEADER)
                    .map(|header| header.value.as_str());
                selected.value = redact::selected_subprotocol(requested, &selected.value);
            }
        }
        detail.summary.status = Some(status.as_u16());
        detail.summary.stream = stream;
        detail.response_headers = headers;
    }

    pub(crate) fn finish(&self, outcome: Result<(), String>) {
        let _ = self.outcome.set(outcome);
    }

    /// Guarda un mensaje de un WebSocket.
    pub(crate) fn record(&self, direction: Direction, kind: MessageKind, content: &[u8]) {
        let store = &self.store.0;
        let limit = match store.bodies {
            BodyPolicy::RedactSecrets | BodyPolicy::Full => store.max_message_size(),
            BodyPolicy::Omit => 0,
        };
        let mut data = content.get(..limit).unwrap_or(content).to_vec();
        if store.bodies == BodyPolicy::RedactSecrets {
            Masker::json_text().mask(&mut data);
        }
        let size = content.len() as u64;
        self.grow(
            match direction {
                Direction::Sent => Side::Request,
                Direction::Received => Side::Response,
            },
            size,
        );
        self.push_message(direction, kind, data, size);
    }

    /// Cuenta los bytes de un stream según pasan: puede tardar horas en terminar, o no hacerlo.
    fn grow(&self, side: Side, bytes: u64) {
        let summary = &mut lock(&self.entry).detail.summary;
        if summary.stream.is_some() {
            let size = match side {
                Side::Request => &mut summary.request_size,
                Side::Response => &mut summary.response_size,
            };
            *size = size.saturating_add(bytes);
        }
    }

    /// No espera nunca a que haya sitio: para hacerlo, descarta los mensajes más antiguos.
    fn push_message(&self, direction: Direction, kind: MessageKind, data: Vec<u8>, size: u64) {
        let store = &self.store.0;
        let total = {
            let mut entry = lock(&self.entry);
            let Some(log) = &mut entry.messages else {
                return;
            };
            let message = StreamMessage {
                index: log.next_index(),
                at: SystemTime::now(),
                direction,
                kind,
                size,
                // `Bytes::from(Vec)` se quedaría también con lo reservado de más, que no se cuenta.
                data: data.into_boxed_slice().into(),
            };
            store.update_messages(log, |log| log.push(message, store.max_memory_per_stream()))
        };
        if total > store.max_stream_memory {
            store.free_stream_memory();
        }
    }

    fn set_body(&self, side: Side, body: CapturedBody) {
        {
            let detail = &mut lock(&self.entry).detail;
            match side {
                Side::Request => {
                    detail.summary.request_size = body.size();
                    detail.request_body = body;
                }
                Side::Response => {
                    detail.summary.response_size = body.size();
                    detail.response_body = body;
                }
            }
        }
        if self.cause == Cause::Replay {
            self.store.0.free_replay_memory();
        }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        if self.cause == Cause::Unlisted {
            return;
        }
        let duration = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let outcome = self.outcome.take();
        let mut recent = lock(&self.store.0.recent);
        let summary = {
            let summary = &mut lock(&self.entry).detail.summary;
            summary.duration_ms = Some(duration);
            summary.state = match (outcome, summary.stream) {
                // Los eventos duran hasta que el cliente deja de escuchar.
                (Some(Ok(())), _) | (None, Some(StreamKind::ServerSentEvents)) => {
                    ExchangeState::Completed
                }
                (Some(Err(reason)), _) => ExchangeState::Failed(reason),
                (None, _) if self.cause == Cause::Replay => {
                    ExchangeState::Failed("la repetición se detuvo antes de terminar".to_owned())
                }
                (None, _) => ExchangeState::Failed(
                    "el cliente cerró la conexión o el proxy se detuvo antes de terminar"
                        .to_owned(),
                ),
            };
            summary.clone()
        };
        // Con el bloqueo tomado: hasta que se sepa que ha terminado, nadie lo puede sacar de la memoria.
        self.store.emit(match summary.state {
            ExchangeState::Failed(_) => CaptureEvent::Failed(summary),
            _ => CaptureEvent::Completed(summary),
        });
        let is_replay = self.cause == Cause::Replay;
        self.store.ended(&mut recent, self.id, is_replay);
        self.store.make_room(&mut recent);
    }
}

/// Los datos protegidos siguen siendo coherentes aunque otro hilo entrara en pánico.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::{net::Ipv4Addr, thread};

    use http_body_util::{BodyExt, Either};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::{storage::BLOCK_SIZE, *};
    use crate::{WebhookConfig, WebhookReceiver, replay::Chunks};

    /// Quien retira un receptor no espera a sus conexiones: la petición puede llegar cuando ya no consta.
    #[tokio::test]
    async fn a_receiver_withdrawn_before_the_announcement_still_knows_it_is_a_replay() {
        const REQUEST: &[u8] = b"POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\
            Content-Type: application/json\r\nContent-Length: 1\r\n\r\n1";
        let store = store(1024).await;
        let config = WebhookConfig {
            port: 0,
            ..WebhookConfig::default()
        };
        let receiver = WebhookReceiver::start(config, store.clone()).await.unwrap();
        for (is_replay, rows) in [(true, 0), (false, 1)] {
            let before = store.receivers();
            let address = (Ipv4Addr::LOCALHOST, receiver.port());
            let mut stream = TcpStream::connect(address).await.unwrap();
            let Peer::Receiver(peer) = store.peer(&stream, &before) else {
                panic!("no lo reconoce");
            };
            lock(&store.0.receivers).clear();
            let link = peer.announce(&stream, is_replay).unwrap();
            stream.write_all(REQUEST).await.unwrap();
            let mut received = Vec::new();
            stream.read_to_end(&mut received).await.unwrap();
            assert!(received.starts_with(b"HTTP/1.1 200 "));
            assert_eq!(link.is_replay(), is_replay);
            assert_eq!(store.list_summaries().len(), rows);
            *lock(&store.0.receivers) = before;
        }
        receiver.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_receiver_that_comes_or_goes_while_connecting_is_not_trusted() {
        let store = store(1024).await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stream = TcpStream::connect(addr).await.unwrap();
        assert!(matches!(store.peer(&stream, &[]), Peer::Other));

        let receiving = store.receiving(&[addr]);
        let before = store.receivers();
        assert!(matches!(store.peer(&stream, &before), Peer::Receiver(_)));
        assert!(matches!(store.peer(&stream, &[]), Peer::Unsure));
        drop(receiving);
        assert!(matches!(store.peer(&stream, &before), Peer::Unsure));
        // Otro en el mismo puerto.
        let _other = store.receiving(&[addr]);
        assert!(matches!(store.peer(&stream, &before), Peer::Unsure));
    }

    async fn store(max_stream_memory: usize) -> CaptureStore {
        CaptureStore::open(CaptureConfig {
            max_entries: STREAM_SHARE,
            max_stream_memory,
            ..CaptureConfig::default()
        })
        .await
        .unwrap()
    }

    fn websocket(store: &CaptureStore) -> Arc<Exchange> {
        let host = HeaderValue::from_static("a.example");
        let exchange = store.begin(&Request::new(()), Scheme::Http, &host, None);
        exchange.respond(
            StatusCode::SWITCHING_PROTOCOLS,
            &HeaderMap::new(),
            BodyFormat::default(),
        );
        exchange
    }

    fn record(exchange: &Exchange, messages: usize) {
        for _ in 0..messages {
            exchange.record(Direction::Sent, MessageKind::Text, &[b'x'; 100]);
        }
    }

    /// Memoria que el store cree que ocupan los mensajes, después de comprobar que es la real.
    fn used(store: &CaptureStore) -> usize {
        let counted = store.0.stream_memory.load(Ordering::Relaxed);
        let real: usize = lock(&store.0.recent)
            .entries
            .iter()
            .filter_map(|slot| lock(&slot.entry).messages.as_ref().map(MessageLog::memory))
            .sum();
        assert_eq!(counted, real);
        counted
    }

    /// Si la cuenta se desviara, el store acabaría vaciando streams que caben.
    #[tokio::test]
    async fn stream_memory_is_counted_and_released() {
        const LIMIT: usize = 64 * 1024;
        let store = store(LIMIT).await;
        let first = websocket(&store);
        record(&first, 10);
        let ten = used(&store);
        assert!(ten > 1000);
        record(&first, 1000);
        assert!(used(&store) <= LIMIT / STREAM_SHARE);

        // Al salir de la memoria libera lo suyo, y abiertos no salen aunque haya muchos.
        let others = [(); STREAM_SHARE].map(|()| websocket(&store));
        assert!(used(&store) > 0);
        let id = first.id;
        drop(first);
        while lock(&store.0.recent).entry(id).is_some() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(used(&store), 0);

        for exchange in &others {
            record(exchange, 10);
        }
        assert_eq!(used(&store), ten * STREAM_SHARE);
        store.clear();
        assert_eq!(used(&store), 0);
        record(&others[0], 10);
        assert_eq!(used(&store), 0);
    }

    /// Entre todos caben, cada uno en su parte: el que está quieto no pierde nada aunque los demás no
    /// paren.
    #[tokio::test]
    async fn busy_streams_do_not_empty_a_quiet_one() {
        let store = store(64 * 1024).await;
        let quiet = websocket(&store);
        record(&quiet, 1000);
        let kept = store.get_messages(quiet.id, 0);
        let busy = [(); STREAM_SHARE - 1].map(|()| websocket(&store));
        thread::scope(|scope| {
            for exchange in &busy {
                scope.spawn(|| record(exchange, 20_000));
            }
        });
        assert_eq!(store.get_messages(quiet.id, 0), kept);
        used(&store);
    }

    /// Lo que no está en la cuenta no puede seguir ocupando memoria, y menos si se pidió omitirlo.
    #[tokio::test]
    async fn messages_reserve_only_what_they_show() {
        for bodies in [BodyPolicy::Full, BodyPolicy::Omit] {
            let config = CaptureConfig {
                bodies,
                ..CaptureConfig::default()
            };
            let store = CaptureStore::open(config).await.unwrap();
            let exchange = websocket(&store);
            record(&exchange, 1);
            let mut roomy = Vec::with_capacity(1000);
            roomy.push(b'a');
            exchange.push_message(Direction::Received, MessageKind::Text, roomy, 1);

            let kept = store.get_messages(exchange.id, 0).unwrap().messages;
            // Al soltar el store su copia, la del test es la única y se puede ver lo que reserva.
            store.clear();
            for message in kept {
                let shown = message.data.len();
                let reserved = message
                    .data
                    .try_into_mut()
                    .map_or(0, |data| data.capacity());
                assert_eq!(reserved, shown, "{bodies:?}");
            }
        }
    }

    /// Sus cuerpos no van al disco: sin un límite, repetir descargas llenaría la memoria. Cuentan
    /// también los que caben en un bloque, que en los demás intercambios tampoco salen de ella.
    #[tokio::test]
    async fn old_replays_release_their_bodies() {
        for size in [BLOCK_SIZE, BLOCK_SIZE * 2] {
            let config = CaptureConfig {
                max_body_size: size as u64,
                ..CaptureConfig::default()
            };
            let store = CaptureStore::open(config).await.unwrap();
            let host = HeaderValue::from_static("a.example");
            let sent = [(Side::Request, size / 4), (Side::Response, size)];
            let copy = async |replay_of| {
                let exchange = store.begin(&Request::new(()), Scheme::Http, &host, replay_of);
                for (side, size) in sent {
                    let body: Source = Either::Right(Chunks(vec![b'x'; size].into()));
                    let body = Tap::new(body, side, BodyFormat::default(), Arc::clone(&exchange));
                    body.collect().await.unwrap();
                }
                exchange.id
            };
            let kept = async |id| {
                let detail = store.get_detail(id).unwrap();
                let bodies = [detail.request_body, detail.response_body];
                assert_eq!(
                    bodies.each_ref().map(CapturedBody::size),
                    sent.map(|(_, size)| size as u64)
                );
                let mut kept = Vec::new();
                for body in bodies {
                    kept.push(body.read(0, usize::MAX).await.unwrap().len());
                }
                kept
            };

            // Caben los seis últimos y sobra algo menos de lo que ocupa una respuesta.
            let mut replays = Vec::new();
            let mut others = vec![copy(None).await];
            for index in 0..10 {
                replays.push(copy(Some(others[0])).await);
                if index == 5 {
                    others.push(copy(None).await);
                }
            }
            let (emptied, whole) = replays.split_at(4);
            for &id in emptied {
                assert_eq!(kept(id).await, [0, 0], "{size}: {id:?}");
            }
            for &id in whole.iter().chain(&others) {
                assert_eq!(kept(id).await, [size / 4, size], "{size}: {id:?}");
            }
        }
    }

    #[tokio::test]
    async fn without_memory_only_the_count_remains() {
        let store = store(0).await;
        let exchange = websocket(&store);
        record(&exchange, 3);
        assert_eq!(used(&store), 0);
        let messages = store.get_messages(exchange.id, 0).unwrap();
        assert_eq!((messages.dropped, messages.messages), (3, Vec::new()));
        assert_eq!(store.get_summary(exchange.id).unwrap().request_size, 300);
    }
}
