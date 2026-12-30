//! Copia del tráfico que cruza el proxy, para mostrarla en la interfaz.
//!
//! Las entradas recientes viven en memoria; los cuerpos de más de 64 KB, en una base de datos
//! SQLite temporal. Nada de esto sobrevive al cierre del store.
//!
//! Solo se capturan las peticiones que el proxy ve y reenvía. No aparecen las que rechaza por su
//! cuenta, los túneles `CONNECT` sin interceptar ni los clientes que no aceptan su certificado.
//!
//! Ningún método necesita un runtime de Tokio, así que se pueden llamar desde el ejecutor de GPUI.

mod body;
mod redact;
mod storage;

use std::{
    collections::VecDeque,
    env, fmt, io,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
    time::{Instant, SystemTime},
};

use hyper::{HeaderMap, Request, StatusCode, Version, header::HeaderValue};
use tokio::sync::broadcast;

pub use body::CapturedBody;
pub(crate) use body::Tap;
use storage::Storage;

/// Texto que sustituye a lo que se tapa en las cabeceras y en las URL.
pub const REDACTED: &str = "[REDACTADO]";

/// Cabeceras cuyo valor da acceso a una cuenta. `HeaderName` siempre está en minúsculas.
const SECRET_HEADERS: [&str; 6] = [
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "api-key",
];

/// Cabeceras con una URL, que puede llevar los mismos secretos que la de la petición.
const URL_HEADERS: [&str; 3] = ["location", "content-location", "referer"];

/// Eventos que puede acumular un suscriptor antes de empezar a perder los más antiguos.
const EVENT_CAPACITY: usize = 1024;

/// Límites de la captura.
#[derive(Clone, Debug)]
pub struct CaptureConfig {
    /// Intercambios que se conservan; al llegar uno más se descarta el más antiguo.
    ///
    /// Cada uno retiene en memoria sus cabeceras y como máximo 128 KB de cuerpos.
    pub max_entries: usize,
    /// Bytes que se guardan de cada cuerpo. El resto se reenvía igual, pero no se copia.
    pub max_body_size: u64,
    /// Carpeta de la base de datos temporal. Se crea si no existe.
    pub directory: PathBuf,
    /// Sustituye por [`REDACTED`] los valores de las cabeceras con credenciales y, en las URL, los
    /// de los parámetros sensibles (`access_token`, `code`, `password`…) y el `usuario:clave` que
    /// puede ir antes del host.
    pub redact_secrets: bool,
    /// Qué se guarda de los cuerpos. Es independiente de `redact_secrets`.
    pub bodies: BodyPolicy,
}

/// Qué se guarda de los cuerpos. El tráfico se reenvía intacto en todos los casos.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BodyPolicy {
    /// Tapa con `*`, sin cambiar la longitud, los textos y números de los campos sensibles en JSON
    /// y en formularios `application/x-www-form-urlencoded`.
    ///
    /// Reconoce los campos por su nombre: contraseñas, tokens, claves de API y secretos y, solo en
    /// formularios, también `code`, `key`, `sig` y `signature`. Si está comprimido, o si las
    /// cabeceras dicen que es las dos cosas, no se puede revisar: se guarda su tamaño pero no su
    /// contenido. Cualquier otro formato, incluido `multipart/form-data`, se guarda tal cual.
    #[default]
    RedactSecrets,
    /// Guarda los cuerpos tal cual, con los secretos que lleven.
    Full,
    /// Guarda solo el tamaño.
    Omit,
}

impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            max_entries: 1000,
            max_body_size: 10 * 1024 * 1024,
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
    /// La respuesta terminó. Un 404 o un 500 del origen también son intercambios completos.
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
    pub scheme: Scheme,
    /// Host de la URL, sin credenciales y con el puerto si lo lleva. En HTTPS se omite el 443.
    pub host: String,
    /// Ruta con la query, con los parámetros sensibles tapados.
    pub path: String,
    pub protocol: Protocol,
    /// Status que recibió el cliente. Falta mientras no hay respuesta.
    pub status: Option<u16>,
    /// Duración hasta el último byte. Falta mientras está en curso.
    pub duration_ms: Option<u64>,
    /// Bytes de cuerpo leídos del cliente. Es 0 hasta que termina el envío.
    pub request_size: u64,
    /// Bytes de cuerpo recibidos del origen. Es 0 hasta que termina la respuesta.
    pub response_size: u64,
    pub state: ExchangeState,
}

/// Cabecera capturada. El nombre está en minúsculas y los bytes que no son UTF-8 aparecen como `�`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub name: String,
    pub value: String,
}

/// Copia de un intercambio en el momento de pedirla.
///
/// Las cabeceras son las que llegaron al proxy, antes de quitar las que son de cada conexión.
/// Los cuerpos están vacíos hasta que terminan de pasar. Los trailers se reenvían sin capturarse.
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CaptureEvent {
    Started(ExchangeSummary),
    Completed(ExchangeSummary),
    Failed(ExchangeSummary),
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
    redact_secrets: bool,
    bodies: BodyPolicy,
    storage: Storage,
    recent: Mutex<Recent>,
    events: broadcast::Sender<CaptureEvent>,
}

/// Entradas ordenadas por id: se añaden al final y se expulsan por el principio.
#[derive(Debug)]
struct Recent {
    next_id: u64,
    entries: VecDeque<(ExchangeId, Arc<Mutex<ExchangeDetail>>)>,
}

impl CaptureStore {
    /// Crea la base de datos temporal y borra las que dejaron otros procesos al morir.
    pub async fn open(config: CaptureConfig) -> io::Result<Self> {
        Ok(Self(Arc::new(Inner {
            max_entries: config.max_entries,
            max_body_size: config.max_body_size,
            redact_secrets: config.redact_secrets,
            bodies: config.bodies,
            storage: Storage::open(config.directory).await?,
            recent: Mutex::new(Recent {
                next_id: 0,
                entries: VecDeque::new(),
            }),
            events: broadcast::Sender::new(EVENT_CAPACITY),
        })))
    }

    /// Recibe los eventos a partir de ahora.
    ///
    /// Quien va lento no frena al proxy: pierde los eventos más antiguos y recibe
    /// `RecvError::Lagged`. En ese caso hay que volver a pedir [`CaptureStore::list_summaries`].
    pub fn subscribe(&self) -> broadcast::Receiver<CaptureEvent> {
        self.0.events.subscribe()
    }

    /// Límite de [`CaptureConfig::max_entries`] con el que se abrió.
    pub fn max_entries(&self) -> usize {
        self.0.max_entries
    }

    /// Intercambios conservados, del más antiguo al más reciente.
    pub fn list_summaries(&self) -> Vec<ExchangeSummary> {
        lock(&self.0.recent)
            .entries
            .iter()
            .map(|(_, detail)| lock(detail).summary.clone())
            .collect()
    }

    /// `None` si el intercambio ya se descartó.
    pub fn get_detail(&self, id: ExchangeId) -> Option<ExchangeDetail> {
        let recent = lock(&self.0.recent);
        let index = recent
            .entries
            .binary_search_by_key(&id, |(id, _)| *id)
            .ok()?;
        let (_, detail) = recent.entries.get(index)?;
        Some(lock(detail).clone())
    }

    /// Descarta todo lo capturado, incluidos los intercambios en curso.
    pub fn clear(&self) {
        let mut recent = lock(&self.0.recent);
        recent.entries.clear();
        self.0.storage.forget_before(ExchangeId(recent.next_id));
        self.0.storage.prune();
    }

    /// Registra una petición recién llegada y avisa a los suscriptores.
    pub(crate) fn begin<B>(
        &self,
        request: &Request<B>,
        scheme: Scheme,
        host: &HeaderValue,
    ) -> Arc<Exchange> {
        let path = request
            .uri()
            .path_and_query()
            .map_or("/", |path| path.as_str());
        let mut recent = lock(&self.0.recent);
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
            status: None,
            duration_ms: None,
            request_size: 0,
            response_size: 0,
            state: ExchangeState::InProgress,
        };
        let detail = Arc::new(Mutex::new(ExchangeDetail {
            summary: summary.clone(),
            request_headers: self.copy_headers(request.headers()),
            response_headers: Vec::new(),
            request_body: CapturedBody::default(),
            response_body: CapturedBody::default(),
        }));

        recent.entries.push_back((id, Arc::clone(&detail)));
        while recent.entries.len() > self.0.max_entries {
            recent.entries.pop_front();
        }
        let oldest = recent
            .entries
            .front()
            .map_or(ExchangeId(recent.next_id), |(id, _)| *id);
        self.0.storage.forget_before(oldest);
        // Con el bloqueo tomado, para que los `Started` salgan en el orden de los ids.
        self.emit(CaptureEvent::Started(summary));

        Arc::new(Exchange {
            id,
            store: self.clone(),
            started: Instant::now(),
            detail,
            outcome: OnceLock::new(),
        })
    }

    fn copy_headers(&self, headers: &HeaderMap) -> Vec<Header> {
        headers
            .iter()
            .map(|(name, value)| {
                let name = name.as_str();
                let value = String::from_utf8_lossy(value.as_bytes());
                Header {
                    name: name.to_owned(),
                    value: if self.0.redact_secrets && SECRET_HEADERS.contains(&name) {
                        REDACTED.to_owned()
                    } else if URL_HEADERS.contains(&name) {
                        self.copy_url(&value)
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

#[derive(Clone, Copy, Debug)]
pub(crate) enum Side {
    Request,
    Response,
}

/// Intercambio en curso. Lo comparten la petición y sus dos cuerpos, y termina al soltarlo el
/// último: así un cliente que se va o un cierre del proxy tampoco lo dejan a medias.
#[derive(Debug)]
pub(crate) struct Exchange {
    id: ExchangeId,
    store: CaptureStore,
    started: Instant,
    detail: Arc<Mutex<ExchangeDetail>>,
    /// Cuenta el primer resultado; lo que ocurra después es consecuencia suya.
    outcome: OnceLock<Result<(), String>>,
}

impl Exchange {
    pub(crate) fn respond(&self, status: StatusCode, headers: &HeaderMap) {
        let headers = self.store.copy_headers(headers);
        let mut detail = lock(&self.detail);
        detail.summary.status = Some(status.as_u16());
        detail.response_headers = headers;
    }

    pub(crate) fn finish(&self, outcome: Result<(), String>) {
        let _ = self.outcome.set(outcome);
    }

    fn set_body(&self, side: Side, body: CapturedBody) {
        let mut detail = lock(&self.detail);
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
}

impl Drop for Exchange {
    fn drop(&mut self) {
        let duration = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let outcome = self.outcome.take().unwrap_or_else(|| {
            Err("el cliente cerró la conexión o el proxy se detuvo antes de terminar".to_owned())
        });
        let mut detail = lock(&self.detail);
        detail.summary.duration_ms = Some(duration);
        detail.summary.state = match &outcome {
            Ok(()) => ExchangeState::Completed,
            Err(reason) => ExchangeState::Failed(reason.clone()),
        };
        let summary = detail.summary.clone();
        drop(detail);
        self.store.emit(match outcome {
            Ok(()) => CaptureEvent::Completed(summary),
            Err(_) => CaptureEvent::Failed(summary),
        });
    }
}

/// Los datos protegidos siguen siendo coherentes aunque otro hilo entrara en pánico.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
