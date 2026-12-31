//! Repeticiones pedidas desde la interfaz.
//!
//! Van directas al origen, sin pasar por el proxy, pero usan su runtime porque necesitan Tokio.
use proxy_core::{CaptureStore, ExchangeId, ReplayConfig, ReplayError, ReplayRequest, Replayed};
use tokio::{runtime::Handle, sync::watch, task::JoinHandle};

use crate::{capture, traffic::UiExchangeSummary};

pub struct Replays {
    runtime: Handle,
    captures: CaptureStore,
    config: ReplayConfig,
}

/// Una repetición en marcha.
pub struct Sending {
    /// Al soltarlo, la repetición termina.
    pub stop: watch::Sender<()>,
    /// Falla si el proxy se cierra antes.
    pub result: JoinHandle<Result<Replayed, ReplayError>>,
}

impl Replays {
    /// Usa el runtime que esté activo.
    pub fn new(captures: CaptureStore, config: ReplayConfig) -> Self {
        Self {
            runtime: Handle::current(),
            captures,
            config,
        }
    }

    /// La petición de un intercambio, para revisarla. `None` si ya no está en la captura.
    ///
    /// Lee el cuerpo entero: no debe ejecutarse en el hilo de la interfaz.
    pub fn draft(&self, id: u64) -> impl Future<Output = Option<ReplayRequest>> + Send + use<> {
        let captures = self.captures.clone();
        async move { ReplayRequest::new(&captures, ExchangeId(id)).await }
    }

    /// No bloquea y no necesita que el runtime siga activo.
    pub fn send(&self, request: ReplayRequest) -> Sending {
        let (stop, stopping) = watch::channel(());
        let (captures, config) = (self.captures.clone(), self.config.clone());
        let replay = async move { proxy_core::replay(&captures, &config, request, stopping).await };
        Sending {
            stop,
            result: self.runtime.spawn(replay),
        }
    }

    /// Un intercambio de la captura, aunque la tabla no lo tenga por estar en pausa.
    pub fn row(&self, id: ExchangeId) -> Option<UiExchangeSummary> {
        self.captures.get_summary(id).map(capture::row)
    }
}
