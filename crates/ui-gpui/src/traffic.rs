//! Modelo de presentación. Los índices visibles apuntan al lote acumulado,
//! nunca a una posición en el motor de captura.
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Clone, PartialEq, Eq)]
pub enum Scope {
    #[default]
    All,
    Host(String),
    App(String),
    Domain(String),
    Hook(String),
}

pub trait TrafficSource {
    /// Entrega hasta `limit` resúmenes nuevos sin bloquear el hilo de UI.
    fn take_batch(&mut self, limit: usize) -> Vec<UiExchangeSummary>;
    fn detail(&self, row: &UiExchangeSummary) -> UiExchangeDetail;
}

#[derive(Clone)]
pub struct UiExchangeSummary {
    pub id: u64,
    pub scheme: String,
    pub app: String,
    pub stream: Option<&'static str>,
    pub method: String,
    /// Autoridad de la URL, incluido el puerto cuando sea explícito.
    pub host: String,
    pub path: String,
    pub status: u16,
    pub bytes: usize,
    pub millis: u64,
}

impl UiExchangeSummary {
    pub fn protocol(&self) -> &'static str {
        self.stream.unwrap_or(match self.scheme.as_str() {
            "https" => "HTTPS",
            _ => "HTTP",
        })
    }

    pub fn webhook(&self) -> Option<&str> {
        self.path
            .strip_prefix("/api/webhooks/")
            .or_else(|| self.path.strip_prefix("/hooks/"))
            .and_then(|s| s.split(['/', '?']).next())
            .filter(|s| !s.is_empty())
    }

    pub fn domain(&self) -> &str {
        self.host
            .rsplit_once(':')
            .filter(|(_, port)| port.parse::<u16>().is_ok())
            .map_or(&self.host, |(name, _)| name)
    }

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
        self.scope = Scope::All;
        self.apps.clear();
        self.domains.clear();
        self.hooks.clear();
        self.disabled.clear();
        self.visible_bytes = 0;
        self.selected = None;
        self.visible.clear();
    }

    pub fn ingest(&mut self, rows: Vec<UiExchangeSummary>) {
        if self.paused {
            return;
        }
        for row in rows {
            *self.hosts.entry(row.host.clone()).or_default() += 1;
            *self.apps.entry(row.app.clone()).or_default() += 1;
            *self.domains.entry(row.domain().into()).or_default() += 1;
            if let Some(hook) = row.webhook() {
                *self.hooks.entry(hook.into()).or_default() += 1;
            }
            if self.matches(&row) {
                self.visible_bytes += row.bytes;
                self.visible.push(self.rows.len());
            }
            self.rows.push(row);
        }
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

    // Acotar la búsqueda a intercambios próximos para no barrer el historial al seleccionar.
    pub fn comparison(&self) -> Option<&UiExchangeSummary> {
        let row = self.selected()?;
        let i = self.selected?;
        self.rows
            .iter()
            .skip(i + 1)
            .take(64)
            .chain(self.rows[..i].iter().rev().take(64))
            .find(|other| {
                other.status != row.status
                    && other.method == row.method
                    && other.path == row.path
                    && other.host == row.host
                    && other.scheme == row.scheme
            })
    }

    pub fn refilter(&mut self) {
        self.visible = self
            .rows
            .iter()
            .enumerate()
            .filter(|(_, row)| self.matches(row))
            .map(|(i, _)| i)
            .collect();
        self.visible_bytes = self.visible.iter().map(|&i| self.rows[i].bytes).sum();
        if self
            .selected
            .is_some_and(|i| self.visible.binary_search(&i).is_err())
        {
            self.selected = None;
        }
    }

    fn matches(&self, row: &UiExchangeSummary) -> bool {
        let in_scope = match &self.scope {
            Scope::All => true,
            Scope::Host(host) => host == &row.host,
            Scope::Domain(domain) => domain == row.domain(),
            Scope::App(app) => app == &row.app,
            Scope::Hook(name) => row.webhook() == Some(name.as_str()),
        };
        if !in_scope
            || self.disabled.contains(&row.host)
            || self.protocol.is_some_and(|p| p != row.protocol())
            || self.only_hooks && row.webhook().is_none()
            || (self.errors && !(400..600).contains(&row.status))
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
