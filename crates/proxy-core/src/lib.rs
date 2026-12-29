//! Motor proxy de Portcraft.
//!
//! De momento solo existe la API pública que fija el contrato del primer hito
//! (`tests/acceptance_http_forward.rs`); el reenvío todavía no está implementado.

use std::{io, net::SocketAddr};

/// Proxy en ejecución.
#[derive(Debug)]
pub struct Proxy {
    local_addr: SocketAddr,
}

impl Proxy {
    /// Escucha en `addr` y empieza a reenviar peticiones. Con puerto 0 elige uno libre.
    pub async fn start(_addr: SocketAddr) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "proxy-core todavía no implementa el reenvío HTTP",
        ))
    }

    /// Dirección real en la que escucha el proxy.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Deja de aceptar conexiones, cierra las inactivas y libera el puerto antes de volver.
    pub async fn shutdown(self) -> io::Result<()> {
        Ok(())
    }
}
