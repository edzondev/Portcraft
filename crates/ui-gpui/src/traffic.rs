//! Modelo de presentación. Las filas se identifican por el id del intercambio: las posiciones
//! cambian al expulsar las más antiguas.
use std::{
    collections::{BTreeMap, VecDeque},
    pin::Pin,
};

pub use proxy_core::ExchangeState;

/// `None` si el intercambio ya no se conserva.
pub type DetailFuture = Pin<Box<dyn Future<Output = Option<UiExchangeDetail>> + Send>>;

pub trait TrafficSource {
    /// Filas nuevas o que han cambiado desde la última llamada, sin bloquear el hilo de UI.
    /// Las nuevas llegan por orden de id.
    fn poll(&mut self) -> Vec<UiExchangeSummary>;
    /// Se ejecuta fuera del hilo de UI.
    fn detail(&self, row: &UiExchangeSummary) -> DetailFuture;
    /// Descarta lo capturado hasta ahora.
    fn clear(&mut self);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UiExchangeSummary {
    pub id: u64,
    pub scheme: String,
    pub method: String,
    /// Autoridad de la URL, incluido el puerto cuando sea explícito.
    pub host: String,
    pub path: String,
    /// Falta mientras no hay respuesta, y también si falló antes de haberla.
    pub status: Option<u16>,
    /// Tamaño de la respuesta. Es 0 mientras está en curso.
    pub bytes: usize,
    /// Falta mientras está en curso.
    pub millis: Option<u64>,
    pub state: ExchangeState,
}

impl UiExchangeSummary {
    pub fn url(&self) -> String {
        format!("{}://{}{}", self.scheme, self.host, self.path)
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

/// `None` si no es texto. Otras codificaciones, como Latin-1, se muestran con `�`.
fn decode(bytes: &[u8], cut: bool) -> Option<String> {
    let binary = |byte: &u8| byte.is_ascii_control() && !matches!(byte, b'\t' | b'\n' | b'\r');
    if bytes.iter().any(binary) {
        return None;
    }
    // El corte puede caer en mitad de un carácter: ese no es un byte inválido del cuerpo.
    let end = match std::str::from_utf8(bytes) {
        Err(error) if cut && error.error_len().is_none() => error.valid_up_to(),
        _ => bytes.len(),
    };
    Some(String::from_utf8_lossy(&bytes[..end]).into_owned())
}

pub struct Traffic {
    /// Ordenadas por id.
    rows: VecDeque<UiExchangeSummary>,
    /// Ids de las filas que pasan los filtros, también en orden.
    pub visible: VecDeque<u64>,
    pub hosts: BTreeMap<String, usize>,
    pub host: Option<String>,
    pub errors: bool,
    pub paused: bool,
    /// Filas que se conservan, las mismas que en el origen de los datos.
    pub limit: usize,
    query: String,
    selected: Option<u64>,
    /// Los ids anteriores ya llegaron, aunque su fila se ignorara, se limpiara o se expulsara.
    next_id: u64,
}

impl Traffic {
    pub fn new(limit: usize) -> Self {
        Self {
            rows: VecDeque::new(),
            visible: VecDeque::new(),
            hosts: BTreeMap::new(),
            host: None,
            errors: false,
            paused: false,
            limit,
            query: String::new(),
            selected: None,
            next_id: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn row(&self, position: usize) -> Option<&UiExchangeSummary> {
        self.get(*self.visible.get(position)?)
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

    pub fn toggle_pause(&mut self) {
        self.paused = !self.paused;
    }

    pub fn clear(&mut self) {
        self.rows.clear();
        self.hosts.clear();
        self.host = None;
        self.selected = None;
        self.visible.clear();
    }

    /// Añade las filas nuevas y actualiza las conocidas. En pausa solo hace lo segundo, para que
    /// los intercambios en curso no se queden así. Devuelve cuántas filas visibles ha expulsado.
    pub fn ingest(&mut self, rows: Vec<UiExchangeSummary>) -> usize {
        let mut evicted = 0;
        for row in rows {
            if row.id < self.next_id {
                self.update(row);
                continue;
            }
            self.next_id = row.id.saturating_add(1);
            if self.paused {
                continue;
            }
            *self.hosts.entry(row.host.clone()).or_default() += 1;
            if self.matches(&row) {
                self.visible.push_back(row.id);
            }
            self.rows.push_back(row);
            evicted += self.evict();
        }
        evicted
    }

    /// Un intercambio terminado ya no cambia. Tras volver a pedir la lista pueden llegar eventos
    /// atrasados que lo dan por en curso.
    fn update(&mut self, row: UiExchangeSummary) {
        let Some(index) = self.index(row.id).filter(|&i| self.rows[i].in_progress()) else {
            return;
        };
        match (self.visible.binary_search(&row.id), self.matches(&row)) {
            (Err(position), true) => self.visible.insert(position, row.id),
            (Ok(position), false) => {
                self.visible.remove(position);
                self.selected = self.selected.filter(|&id| id != row.id);
            }
            _ => {}
        }
        self.rows[index] = row;
    }

    /// Descarta las mismas filas que el store: las que quedan a más de `limit` ids de la última.
    fn evict(&mut self) -> usize {
        let oldest = self.next_id.saturating_sub(self.limit as u64);
        while let Some(row) = self.rows.pop_front_if(|row| row.id < oldest) {
            if let Some(count) = self.hosts.get_mut(&row.host) {
                *count -= 1;
                if *count == 0 {
                    self.hosts.remove(&row.host);
                }
            }
        }
        let evicted = self.visible.partition_point(|&id| id < oldest);
        self.visible.drain(..evicted);
        self.selected = self.selected.filter(|&id| id >= oldest);
        evicted
    }

    fn index(&self, id: u64) -> Option<usize> {
        self.rows.binary_search_by_key(&id, |row| row.id).ok()
    }

    fn get(&self, id: u64) -> Option<&UiExchangeSummary> {
        self.rows.get(self.index(id)?)
    }

    pub fn search(&mut self, query: &str) {
        self.query = query.to_ascii_lowercase();
        self.refilter();
    }

    pub fn set_host(&mut self, host: Option<String>) {
        self.host = host;
        self.refilter();
    }

    pub fn set_errors(&mut self, errors: bool) {
        self.errors = errors;
        self.refilter();
    }

    fn refilter(&mut self) {
        self.visible = self
            .rows
            .iter()
            .filter(|row| self.matches(row))
            .map(|row| row.id)
            .collect();
        if self
            .selected
            .is_some_and(|id| self.visible.binary_search(&id).is_err())
        {
            self.selected = None;
        }
    }

    fn matches(&self, row: &UiExchangeSummary) -> bool {
        let has_status = |text: &str| row.status.is_some_and(|status| text.parse() == Ok(status));
        if self.host.as_ref().is_some_and(|host| host != &row.host)
            || (self.errors
                && !row
                    .status
                    .is_some_and(|status| (400..600).contains(&status)))
        {
            return false;
        }
        self.query.split_ascii_whitespace().all(|term| {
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
