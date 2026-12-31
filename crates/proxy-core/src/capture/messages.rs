//! Mensajes de los WebSocket y eventos SSE, que se guardan mientras el stream sigue abierto.

use std::{collections::VecDeque, time::SystemTime};

use hyper::body::Bytes;

/// Lo que se copia de cada mensaje, como mucho.
pub(super) const MAX_DATA: usize = 64 * 1024;

/// Lo que ocupa un mensaje además de sus datos, redondeado hacia arriba.
pub(super) const OVERHEAD: usize = 256;

/// Sentido de un mensaje, visto desde el cliente.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Del cliente al origen.
    Sent,
    /// Del origen al cliente.
    Received,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageKind {
    Text,
    Binary,
    Ping,
    Pong,
    /// Cierre de un WebSocket, con su código si lo lleva. El contenido es el motivo.
    Close(Option<u16>),
    /// Evento SSE. El contenido son sus líneas `data`, y estos campos los que traiga el propio
    /// evento.
    Event {
        name: Option<String>,
        id: Option<String>,
    },
}

/// Mensaje de un WebSocket o evento SSE. Clonarlo no copia los datos.
///
/// Un mensaje de WebSocket que llega en varios fragmentos se guarda como uno solo.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamMessage {
    /// Posición en el stream, desde 0.
    pub index: u64,
    /// Momento en el que lo recibió el proxy.
    pub at: SystemTime,
    pub direction: Direction,
    pub kind: MessageKind,
    /// Bytes del contenido, se guardaran o no.
    pub size: u64,
    /// Principio del contenido, 64 KB como máximo y con los secretos tapados según
    /// [`BodyPolicy`](super::BodyPolicy).
    pub data: Bytes,
}

impl StreamMessage {
    /// Falta el final del contenido.
    pub fn is_truncated(&self) -> bool {
        (self.data.len() as u64) < self.size
    }

    pub(super) fn memory(&self) -> usize {
        let fields = match &self.kind {
            MessageKind::Event { name, id } => {
                let len = |field: &Option<String>| field.as_ref().map_or(0, String::len);
                len(name).saturating_add(len(id))
            }
            _ => 0,
        };
        OVERHEAD
            .saturating_add(fields)
            .saturating_add(self.data.len())
    }
}

/// Mensajes de un stream a partir de una posición.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamMessages {
    /// Mensajes descartados para no pasar del límite de memoria. Son siempre los más antiguos, así
    /// que también es la posición del primero que se conserva.
    pub dropped: u64,
    pub messages: Vec<StreamMessage>,
}

/// Lo que se conserva de un stream. Al llenarse, salen los mensajes más antiguos.
#[derive(Debug, Default)]
pub(super) struct MessageLog {
    dropped: u64,
    messages: VecDeque<StreamMessage>,
    memory: usize,
}

impl MessageLog {
    /// Posición que le toca al siguiente mensaje.
    pub(super) fn next_index(&self) -> u64 {
        self.dropped.saturating_add(self.messages.len() as u64)
    }

    pub(super) fn memory(&self) -> usize {
        self.memory
    }

    /// Añade un mensaje y descarta los que sobren para no pasar de `limit`, salvo el último.
    pub(super) fn push(&mut self, message: StreamMessage, limit: usize) {
        self.memory = self.memory.saturating_add(message.memory());
        self.messages.push_back(message);
        while self.memory > limit
            && self.messages.len() > 1
            && let Some(oldest) = self.messages.pop_front()
        {
            self.memory = self.memory.saturating_sub(oldest.memory());
            self.dropped = self.dropped.saturating_add(1);
        }
    }

    /// Olvida los mensajes, pero no cuántos hubo.
    pub(super) fn clear(&mut self) {
        *self = Self {
            dropped: self.next_index(),
            ..Self::default()
        };
    }

    pub(super) fn since(&self, from: u64) -> StreamMessages {
        let seen = usize::try_from(from.saturating_sub(self.dropped)).unwrap_or(usize::MAX);
        StreamMessages {
            dropped: self.dropped,
            messages: self
                .messages
                .range(seen.min(self.messages.len())..)
                .cloned()
                .collect(),
        }
    }
}
