//! Modelo de presentación. Los índices visibles apuntan al lote acumulado,
//! nunca a una posición en el motor de captura.
use std::collections::BTreeMap;

pub trait TrafficSource {
    /// Entrega hasta `limit` resúmenes nuevos sin bloquear el hilo de UI.
    fn take_batch(&mut self, limit: usize) -> Vec<UiExchangeSummary>;
    fn detail(&self, row: &UiExchangeSummary) -> UiExchangeDetail;
}

#[derive(Clone)]
pub struct UiExchangeSummary {
    pub id: u64,
    pub scheme: String,
    pub method: String,
    /// Autoridad de la URL, incluido el puerto cuando sea explícito.
    pub host: String,
    pub path: String,
    pub status: u16,
    pub bytes: usize,
    pub millis: u64,
}

impl UiExchangeSummary {
    pub fn url(&self) -> String {
        format!("{}://{}{}", self.scheme, self.host, self.path)
    }
}

pub struct UiMessage {
    pub headers: String,
    pub body: String,
}

pub struct UiExchangeDetail {
    pub request: UiMessage,
    pub response: UiMessage,
}

pub(crate) const BODY_LIMIT: usize = 16 * 1024;

pub fn preview(body: &str) -> String {
    if body.len() <= BODY_LIMIT {
        return body.to_owned();
    }
    let end = body.floor_char_boundary(BODY_LIMIT);
    format!(
        "{}\n… truncated · {} of {} bytes",
        &body[..end],
        end,
        body.len()
    )
}

#[derive(Default)]
pub struct Traffic {
    rows: Vec<UiExchangeSummary>,
    pub visible: Vec<usize>,
    pub hosts: BTreeMap<String, usize>,
    pub host: Option<String>,
    pub errors: bool,
    pub paused: bool,
    query: String,
    selected: Option<usize>,
}

impl Traffic {
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn row(&self, position: usize) -> Option<&UiExchangeSummary> {
        self.rows.get(*self.visible.get(position)?)
    }

    #[cfg(test)]
    pub fn visible_rows(&self) -> impl Iterator<Item = &UiExchangeSummary> {
        self.visible.iter().map(|&i| &self.rows[i])
    }

    pub fn selected(&self) -> Option<&UiExchangeSummary> {
        self.rows.get(self.selected?)
    }

    pub fn select(&mut self, position: usize) {
        self.selected = self.visible.get(position).copied();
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

    pub fn ingest(&mut self, rows: Vec<UiExchangeSummary>) {
        if self.paused {
            return;
        }
        for row in rows {
            *self.hosts.entry(row.host.clone()).or_default() += 1;
            if self.matches(&row) {
                self.visible.push(self.rows.len());
            }
            self.rows.push(row);
        }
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
            .enumerate()
            .filter(|(_, row)| self.matches(row))
            .map(|(i, _)| i)
            .collect();
        if self
            .selected
            .is_some_and(|i| self.visible.binary_search(&i).is_err())
        {
            self.selected = None;
        }
    }

    fn matches(&self, row: &UiExchangeSummary) -> bool {
        if self.host.as_ref().is_some_and(|host| host != &row.host)
            || (self.errors && !(400..600).contains(&row.status))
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
                return class.parse().ok() == Some(row.status / 100);
            }
            if term.contains("://") {
                return row.url().to_ascii_lowercase().contains(term);
            }
            if term.starts_with("status:") {
                return status.parse().ok() == Some(row.status);
            }
            row.method.eq_ignore_ascii_case(term)
                || term.parse().ok() == Some(row.status)
                || row.host.to_ascii_lowercase().contains(term)
                || row.path.to_ascii_lowercase().contains(term)
        })
    }
}
