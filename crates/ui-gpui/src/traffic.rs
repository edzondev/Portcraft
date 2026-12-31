//! Modelo de presentación. Las filas se identifican por el id del intercambio: las posiciones
//! cambian cuando la captura descarta alguno.
use std::{
    borrow::Cow,
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, VecDeque},
    pin::Pin,
    time::SystemTime,
};

pub use proxy_core::{
    Direction, Discarded, ExchangeState, MessageKind, StreamKind, StreamMessage, StreamMessages,
};

/// `None` si el intercambio ya no se conserva.
pub type DetailFuture = Pin<Box<dyn Future<Output = Option<UiExchangeDetail>> + Send>>;
/// `None` si el intercambio ya no se conserva.
pub type ContentFuture = Pin<Box<dyn Future<Output = Option<Exchange>> + Send>>;
/// `None` si el intercambio ya no se conserva.
pub type MessagesFuture = Pin<Box<dyn Future<Output = Option<StreamMessages>> + Send>>;

#[derive(Default, Clone, PartialEq, Eq)]
pub enum Scope {
    #[default]
    All,
    Host(String),
    App(String),
    Domain(String),
    /// Los webhooks que llegaron a esta ruta.
    Hook(String),
}

/// Lo que ha cambiado desde la última vez que se preguntó.
#[derive(Default)]
pub struct Changes {
    /// Filas nuevas, por orden de id, y las que han cambiado.
    pub rows: Vec<UiExchangeSummary>,
    /// Ids de los intercambios que la captura ha descartado, que pueden no haberse entregado nunca.
    pub gone: Vec<u64>,
}

pub trait TrafficSource {
    /// No bloquea el hilo de UI.
    fn poll(&mut self) -> Changes;
    /// Se ejecuta fuera del hilo de UI.
    fn detail(&self, row: &UiExchangeSummary) -> DetailFuture;
    /// Todo lo que hay de un intercambio, que pueden ser muchos megabytes, y su fila en ese momento:
    /// `row` puede ser anterior. Se ejecuta fuera del hilo de UI.
    fn content(&self, row: &UiExchangeSummary) -> ContentFuture;
    /// Mensajes de un stream a partir de la posición `from`. Se ejecuta fuera del hilo de UI.
    fn stream_messages(&self, row: &UiExchangeSummary, from: u64) -> MessagesFuture;
    /// Vuelve a entregar los intercambios conservados en el próximo poll.
    fn resync(&mut self) {}
    /// El usuario está mirando estos intercambios: no se descartan hasta que se indiquen otros.
    fn protect(&self, _ids: &[u64]) {}
    /// Cuántos intercambios se han descartado desde la última limpieza.
    fn discarded(&self) -> Discarded {
        Discarded::default()
    }
    /// Descarta lo capturado hasta ahora.
    fn clear(&mut self);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UiExchangeSummary {
    pub id: u64,
    pub started_at: SystemTime,
    /// El de la URL: `ws` o `wss` en un WebSocket.
    pub scheme: String,
    /// Falta cuando no se sabe qué programa hizo la petición.
    pub app: Option<String>,
    /// Falta si no es un stream y mientras no hay respuesta.
    pub stream: Option<StreamKind>,
    pub method: String,
    /// Autoridad de la URL, incluido el puerto cuando sea explícito.
    pub host: String,
    pub path: String,
    /// Falta mientras no hay respuesta, y también si falló antes de haberla.
    pub status: Option<u16>,
    /// Tamaño de la respuesta. Mientras está en curso es 0, salvo en los streams, donde crece con
    /// cada mensaje recibido.
    pub bytes: usize,
    /// Falta mientras está en curso.
    pub millis: Option<u64>,
    pub state: ExchangeState,
    /// Id del intercambio que repite, si es un replay. Puede que ya no se conserve.
    pub replay_of: Option<u64>,
    /// Si lo recibió el receptor de webhooks, también al repetirlo. Lo que le envía el proxy no cuenta.
    pub from_webhook: bool,
}

/// Clave de los controles de puertos locales. La URL conserva la autoridad original.
pub fn local_port(host: &str) -> Option<u16> {
    let (name, port) = host.rsplit_once(':')?;
    if name.eq_ignore_ascii_case("localhost") || matches!(name, "127.0.0.1" | "[::1]") {
        port.parse().ok()
    } else {
        None
    }
}

impl UiExchangeSummary {
    fn host_key(&self) -> Cow<'_, str> {
        match local_port(&self.host) {
            Some(port) if !self.host.starts_with("localhost:") => {
                format!("localhost:{port}").into()
            }
            _ => self.host.as_str().into(),
        }
    }

    pub fn protocol(&self) -> &'static str {
        match (self.stream, self.scheme.as_str()) {
            (Some(StreamKind::WebSocket), _) => "WS",
            (Some(StreamKind::ServerSentEvents), _) => "SSE",
            (None, "https") => "HTTPS",
            (None, _) => "HTTP",
        }
    }

    /// Si es un webhook, su ruta sin los parámetros: con ella se agrupan los de cada servicio.
    pub fn webhook(&self) -> Option<&str> {
        let path = self.path.split('?').next();
        path.filter(|_| self.from_webhook)
    }

    pub fn domain(&self) -> &str {
        if local_port(&self.host).is_some() {
            return "localhost";
        }
        self.host
            .rsplit_once(':')
            .filter(|(_, port)| port.parse::<u16>().is_ok())
            .map_or(&self.host, |(name, _)| name)
    }

    /// Lo que va detrás del host en la URL. El `*` con el que `OPTIONS` pregunta por el servidor
    /// entero no es una ruta.
    pub fn url_path(&self) -> &str {
        self.path.strip_prefix('*').unwrap_or(&self.path)
    }

    pub fn url(&self) -> String {
        format!("{}://{}{}", self.scheme, self.host, self.url_path())
    }

    pub fn in_progress(&self) -> bool {
        self.state == ExchangeState::InProgress
    }

    pub fn status_label(&self) -> String {
        match (&self.state, self.status) {
            (ExchangeState::Failed(_), Some(status)) => format!("{status} ✕"),
            (ExchangeState::Failed(_), None) => "Failed".to_owned(),
            (_, Some(status)) => status.to_string(),
            (_, None) => "…".to_owned(),
        }
    }

    pub fn time_label(&self) -> String {
        self.millis
            .map_or_else(|| "—".to_owned(), |millis| format!("{millis} ms"))
    }
}

pub struct UiMessage {
    pub headers: String,
    pub body: UiBody,
}

pub struct UiExchangeDetail {
    pub request: UiMessage,
    pub response: UiMessage,
}

/// Una petición o una respuesta, tal como la tiene la captura.
pub struct Content {
    /// Una por línea.
    pub headers: String,
    pub body: Vec<u8>,
    /// Bytes del cuerpo que pasaron por el proxy, se guardaran o no.
    pub size: usize,
    /// A `body` le falta el final, aunque tenga todo lo que pasó: la transferencia se pudo cortar.
    pub incomplete: bool,
}

/// Un intercambio con todo lo que tiene la captura de él, leído de una vez.
pub struct Exchange {
    pub row: UiExchangeSummary,
    /// La petición y la respuesta.
    pub content: [Content; 2],
}

/// Rutas de webhook que se listan a la vez. Las elige quien los envía, que puede usar una distinta cada
/// vez.
pub const MAX_HOOKS: usize = 20;

/// Parte de un cuerpo que se enseña en el detalle.
pub(crate) const BODY_LIMIT: usize = 16 * 1024;

/// Principio de un cuerpo, listo para mostrar.
pub struct UiBody {
    pub text: String,
    /// Bytes del cuerpo entero.
    pub size: usize,
    pub extent: Extent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Full,
    /// Solo se muestra el principio de lo capturado.
    Preview,
    /// A la captura le falta el final del cuerpo.
    Incomplete,
}

impl UiBody {
    /// `start` son los primeros bytes de un cuerpo de `size`; `incomplete`, si la captura no lo
    /// tiene entero.
    pub fn new(start: &[u8], size: usize, incomplete: bool) -> Self {
        let cut = start.len() < size;
        let text = match decode(start, cut) {
            None => format!("Binary content · {size} B"),
            Some(text) if cut => {
                format!("{text}\n… truncated · {} of {size} bytes", start.len())
            }
            Some(text) => text,
        };
        Self {
            text,
            size,
            extent: if incomplete {
                Extent::Incomplete
            } else if cut {
                Extent::Preview
            } else {
                Extent::Full
            },
        }
    }
}

pub(crate) fn is_binary(bytes: &[u8]) -> bool {
    let binary = |byte: &u8| byte.is_ascii_control() && !matches!(byte, b'\t' | b'\n' | b'\r');
    bytes.iter().any(binary)
}

/// `None` si no es texto. Otras codificaciones, como Latin-1, se muestran con `�`.
pub(crate) fn decode(bytes: &[u8], cut: bool) -> Option<String> {
    if is_binary(bytes) {
        return None;
    }
    // El corte puede caer en mitad de un carácter: ese no es un byte inválido del cuerpo.
    let end = match std::str::from_utf8(bytes) {
        Err(error) if cut && error.error_len().is_none() => error.valid_up_to(),
        _ => bytes.len(),
    };
    Some(String::from_utf8_lossy(&bytes[..end]).into_owned())
}

fn decrement(counts: &mut BTreeMap<String, usize>, key: &str) {
    if let Some(count) = counts.get_mut(key) {
        *count -= 1;
        if *count == 0 {
            counts.remove(key);
        }
    }
}

#[derive(Default)]
pub struct Traffic {
    /// Ordenadas por id.
    rows: VecDeque<UiExchangeSummary>,
    /// Ids de las filas que pasan los filtros, también en orden.
    pub visible: VecDeque<u64>,
    pub hosts: BTreeMap<String, usize>,
    pub scope: Scope,
    pub apps: BTreeMap<String, usize>,
    pub domains: BTreeMap<String, usize>,
    pub hooks: BTreeMap<String, usize>,
    pub disabled: BTreeSet<String>,
    pub protocol: Option<&'static str>,
    pub only_hooks: bool,
    pub visible_bytes: usize,
    pub quick: String,
    pub errors: bool,
    pub paused: bool,
    query: String,
    selected: Option<u64>,
    /// Las filas anteriores ya se incorporaron, se limpiaron o se descartaron.
    next_id: u64,
}

impl Traffic {
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn row(&self, position: usize) -> Option<&UiExchangeSummary> {
        self.get(*self.visible.get(position)?)
    }

    #[cfg(test)]
    pub fn rows(&self) -> impl DoubleEndedIterator<Item = &UiExchangeSummary> {
        self.rows.iter()
    }

    #[cfg(test)]
    pub fn visible_rows(&self) -> impl Iterator<Item = &UiExchangeSummary> {
        self.visible.iter().filter_map(|&id| self.get(id))
    }

    pub fn selected(&self) -> Option<&UiExchangeSummary> {
        self.get(self.selected?)
    }

    pub fn select(&mut self, id: u64) {
        self.selected = self.visible.binary_search(&id).is_ok().then_some(id);
    }

    pub fn toggle_pause(&mut self, source: &mut dyn TrafficSource) {
        self.paused = !self.paused;
        if !self.paused {
            source.resync();
        }
    }

    pub fn clear(&mut self) {
        self.rows.clear();
        self.hosts.clear();
        self.scope = Scope::All;
        self.apps.clear();
        self.domains.clear();
        self.hooks.clear();
        self.disabled.clear();
        self.visible_bytes = 0;
        self.selected = None;
        self.visible.clear();
    }

    /// Añade las filas nuevas y actualiza las conocidas. En pausa solo hace lo segundo, para que
    /// los intercambios en curso no se queden así.
    pub fn ingest(&mut self, rows: Vec<UiExchangeSummary>) {
        for row in rows {
            if row.id < self.next_id {
                self.update(row);
                continue;
            }
            if self.paused {
                // La lista al reanudar todavía debe poder incorporar este id.
                continue;
            }
            self.next_id = row.id.saturating_add(1);
            *self.hosts.entry(row.host_key().into_owned()).or_default() += 1;
            if let Some(app) = &row.app {
                *self.apps.entry(app.clone()).or_default() += 1;
            }
            *self.domains.entry(row.domain().into()).or_default() += 1;
            if let Some(hook) = row.webhook() {
                *self.hooks.entry(hook.into()).or_default() += 1;
            }
            if self.matches(&row) {
                self.visible_bytes += row.bytes;
                self.visible.push_back(row.id);
            }
            self.rows.push_back(row);
        }
    }

    /// Un intercambio terminado ya no cambia. Tras volver a pedir la lista pueden llegar eventos
    /// atrasados que lo dan por en curso.
    fn update(&mut self, row: UiExchangeSummary) {
        let Some(index) = self.index(row.id).filter(|&i| self.rows[i].in_progress()) else {
            return;
        };
        match (self.visible.binary_search(&row.id), self.matches(&row)) {
            (Ok(_), true) => {
                self.visible_bytes = self.visible_bytes - self.rows[index].bytes + row.bytes;
            }
            (Err(position), true) => {
                self.visible.insert(position, row.id);
                self.visible_bytes += row.bytes;
            }
            (Ok(position), false) => {
                self.visible.remove(position);
                self.visible_bytes -= self.rows[index].bytes;
                self.selected = self.selected.filter(|&id| id != row.id);
            }
            (Err(_), false) => {}
        }
        // Una repetición puede no saber que va al receptor de webhooks hasta que conecta.
        if let Some(hook) = self.rows[index].webhook() {
            decrement(&mut self.hooks, hook);
        }
        if let Some(hook) = row.webhook() {
            *self.hooks.entry(hook.into()).or_default() += 1;
        }
        self.rows[index] = row;
    }

    /// Las rutas de webhook que se listan, por orden alfabético, y cuántas quedan fuera. Son las que más
    /// han recibido y la elegida, que tiene que estar a la vista para poder quitarla.
    pub fn listed_hooks(&self) -> (Vec<(&String, usize)>, usize) {
        let chosen = |path: &String| matches!(&self.scope, Scope::Hook(hook) if hook == path);
        let mut hooks: Vec<_> = self.hooks.iter().map(|(path, n)| (path, *n)).collect();
        hooks.sort_by_key(|(path, count)| (!chosen(path), Reverse(*count)));
        let hidden = hooks.len().saturating_sub(MAX_HOOKS);
        hooks.truncate(MAX_HOOKS);
        hooks.sort();
        (hooks, hidden)
    }

    /// Quita las filas de los intercambios que ya no se conservan, también en pausa. Devuelve cuántas
    /// estaban por encima de `top`, la primera posición que se ve en la tabla.
    pub fn forget(&mut self, gone: &[u64], top: usize) -> usize {
        let mut above = 0;
        for &id in gone {
            let Some(row) = self.index(id).and_then(|index| self.rows.remove(index)) else {
                continue;
            };
            self.selected = self.selected.filter(|&id| id != row.id);
            decrement(&mut self.hosts, &row.host_key());
            decrement(&mut self.domains, row.domain());
            if let Some(app) = &row.app {
                decrement(&mut self.apps, app);
            }
            if let Some(hook) = row.webhook() {
                decrement(&mut self.hooks, hook);
            }
            if let Ok(position) = self.visible.binary_search(&id) {
                self.visible.remove(position);
                self.visible_bytes -= row.bytes;
                // Las anteriores que ya se han quitado la han acercado al principio.
                if position + above < top {
                    above += 1;
                }
            }
        }
        above
    }

    fn index(&self, id: u64) -> Option<usize> {
        self.rows.binary_search_by_key(&id, |row| row.id).ok()
    }

    /// La fila de un intercambio, aunque los filtros la oculten.
    pub fn get(&self, id: u64) -> Option<&UiExchangeSummary> {
        self.rows.get(self.index(id)?)
    }

    pub fn search(&mut self, query: &str) {
        self.query = query.to_ascii_lowercase();
        self.refilter();
    }

    pub fn set_scope(&mut self, scope: Scope) {
        self.scope = scope;
        self.refilter();
    }

    pub fn set_errors(&mut self, errors: bool) {
        self.errors = errors;
        self.refilter();
    }

    pub fn toggle_port(&mut self, port: &str) {
        if !self.disabled.remove(port) {
            self.disabled.insert(port.to_owned());
            if matches!(&self.scope, Scope::Host(host) if host == port) {
                self.scope = Scope::All;
            }
        }
        self.refilter();
    }

    /// Con qué proponer que se compare la fila seleccionada: el original de un replay, el último
    /// replay de un original u otra respuesta completa a la misma petición, con distinto estado.
    pub fn comparison(&self) -> Option<&UiExchangeSummary> {
        let i = self.index(self.selected?)?;
        let row = self.rows.get(i)?;
        let original = row.replay_of.and_then(|id| self.get(id));
        let replay = || {
            self.rows
                .iter()
                .rfind(|other| other.replay_of == Some(row.id))
        };
        if let Some(linked) = original.or_else(replay) {
            return Some(linked);
        }
        // De un stream interesan sus mensajes, y no el cuerpo entero.
        let comparable =
            |row: &UiExchangeSummary| row.state == ExchangeState::Completed && row.stream.is_none();
        if !comparable(row) {
            return None;
        }
        self.rows
            .range(i + 1..)
            .chain(self.rows.range(..i).rev())
            .find(|other| {
                comparable(other)
                    && other.status != row.status
                    && other.method == row.method
                    && other.path == row.path
                    && other.host == row.host
                    && other.scheme == row.scheme
            })
    }

    pub fn refilter(&mut self) {
        let mut bytes = 0;
        self.visible = self
            .rows
            .iter()
            .filter(|row| self.matches(row))
            .map(|row| {
                bytes += row.bytes;
                row.id
            })
            .collect();
        self.visible_bytes = bytes;
        if self
            .selected
            .is_some_and(|id| self.visible.binary_search(&id).is_err())
        {
            self.selected = None;
        }
    }

    fn matches(&self, row: &UiExchangeSummary) -> bool {
        let has_status = |text: &str| row.status.is_some_and(|status| text.parse() == Ok(status));
        let key = row.host_key();
        let in_scope = match &self.scope {
            Scope::All => true,
            Scope::Host(host) => host == key.as_ref(),
            Scope::Domain(domain) => domain == row.domain(),
            Scope::App(app) => row.app.as_ref() == Some(app),
            Scope::Hook(name) => row.webhook() == Some(name.as_str()),
        };
        if !in_scope
            || self.disabled.contains(key.as_ref())
            || self.protocol.is_some_and(|p| p != row.protocol())
            || self.only_hooks && row.webhook().is_none()
            || (self.errors
                && !row
                    .status
                    .is_some_and(|status| (400..600).contains(&status)))
        {
            return false;
        }
        self.query
            .split_ascii_whitespace()
            .chain(self.quick.split_ascii_whitespace())
            .all(|term| {
                if let Some(method) = term.strip_prefix("method:") {
                    return row.method.eq_ignore_ascii_case(method);
                }
                let status = term.strip_prefix("status:").unwrap_or(term);
                if let Some(class) = status
                    .strip_suffix("xx")
                    .filter(|s| s.len() == 1 && s.as_bytes()[0].is_ascii_digit())
                {
                    return row
                        .status
                        .is_some_and(|status| class.parse() == Ok(status / 100));
                }
                if term.contains("://") {
                    return row.url().to_ascii_lowercase().contains(term);
                }
                if term.starts_with("status:") {
                    return has_status(status);
                }
                row.method.eq_ignore_ascii_case(term)
                    || has_status(term)
                    || row.host.to_ascii_lowercase().contains(term)
                    || row.path.to_ascii_lowercase().contains(term)
            })
    }
}
