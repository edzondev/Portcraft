//! El receptor de webhooks, activado y desactivado desde la interfaz.
//!
//! Corre en el runtime del proxy y guarda lo que recibe en la misma captura. La interfaz solo envía
//! órdenes y muestra el resultado.
use std::{convert::Infallible, future, io};

use proxy_core::{CaptureStore, WebhookConfig, WebhookReceiver};
use tokio::sync::{mpsc, oneshot};

pub enum Action {
    Start(WebhookConfig),
    Stop,
}

/// Un receptor en marcha.
#[derive(Clone, Debug, PartialEq)]
pub struct Receiving {
    pub port: u16,
    /// A dónde se reenvía lo que llega, si se pidió.
    pub target: Option<String>,
}

/// `None` si ya no hay ninguno en marcha. Si algo falla, tampoco lo hay, y contiene el mensaje para el
/// usuario.
pub type Outcome = Result<Option<Receiving>, String>;

pub type Order = (Action, oneshot::Sender<Outcome>);

/// Extremo de la interfaz.
pub struct Control(mpsc::Sender<Order>);

impl Control {
    /// No bloquea. El canal se cierra sin respuesta si el proxy termina antes.
    pub fn request(&self, action: Action) -> oneshot::Receiver<Outcome> {
        let (reply, outcome) = oneshot::channel();
        let _ = self.0.try_send((action, reply));
        outcome
    }
}

pub fn channel() -> (Control, mpsc::Receiver<Order>) {
    let (sender, orders) = mpsc::channel(1);
    (Control(sender), orders)
}

/// Lee lo que escribe el usuario. Sin destino, los webhooks solo se capturan.
pub fn parse(port: &str, target: &str) -> Result<WebhookConfig, String> {
    let port = port.trim().parse().ok().filter(|port| *port != 0);
    let port = port.ok_or("The port has to be a number from 1 to 65535.")?;
    let forward_to = match target.trim() {
        "" => None,
        target => Some(target.parse().map_err(|_| {
            "The destination has to be an http:// address on this PC, without parameters. For \
             example, localhost:3000/api/webhooks."
        })?),
    };
    Ok(WebhookConfig {
        port,
        forward_to,
        ..WebhookConfig::default()
    })
}

/// Atiende las órdenes de una en una y deja en `receiver` el que esté en marcha. No termina: se
/// descarta al cerrar.
pub async fn serve(
    receiver: &mut Option<WebhookReceiver>,
    captures: CaptureStore,
    mut orders: mpsc::Receiver<Order>,
) -> Infallible {
    while let Some((action, reply)) = orders.recv().await {
        let outcome = run(receiver, &captures, action).await;
        // Si la ventana ya no está, no hay a quién contestar.
        let _ = reply.send(outcome);
    }
    future::pending().await
}

async fn run(
    receiver: &mut Option<WebhookReceiver>,
    captures: &CaptureStore,
    action: Action,
) -> Outcome {
    // También al empezar: el nuevo puede querer el mismo puerto.
    stop(receiver)
        .await
        .map_err(|error| format!("The webhook receiver failed: {error}"))?;
    let Action::Start(config) = action else {
        return Ok(None);
    };
    let port = config.port;
    let target = config.forward_to.as_ref().map(ToString::to_string);
    let started = WebhookReceiver::start(config, captures.clone())
        .await
        .map_err(|error| start_error(port, &error))?;
    *receiver = Some(started);
    Ok(Some(Receiving { port, target }))
}

fn start_error(port: u16, error: &io::Error) -> String {
    match error.kind() {
        io::ErrorKind::AddrInUse => format!(
            "Port {port} is already in use. Close the program using it or choose another port."
        ),
        io::ErrorKind::PermissionDenied => format!(
            "Windows does not allow using port {port}: it is reserved or another program has \
             exclusive use of it. Choose another port."
        ),
        // Lo único de la configuración que puede no valer aquí: el resto son los valores por defecto.
        io::ErrorKind::InvalidInput => {
            "The destination cannot be this receiver. Choose the port of your server.".to_owned()
        }
        _ => format!("Could not receive webhooks on port {port}: {error}"),
    }
}

/// Libera el puerto y espera como mucho 2 segundos a lo que esté a medias. Si se descarta antes, el
/// receptor se cierra igual.
pub async fn stop(receiver: &mut Option<WebhookReceiver>) -> io::Result<()> {
    match receiver.take() {
        Some(receiver) => receiver.shutdown().await,
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_port_and_an_optional_destination_are_read() {
        let config = parse(" 9091 ", " ").unwrap();
        assert_eq!((config.port, config.forward_to), (9091, None));
        let config = parse("1", "localhost:3000/pagos").unwrap();
        let target = config.forward_to.unwrap().to_string();
        assert_eq!(target, "http://localhost:3000/pagos");
    }

    #[test]
    fn what_cannot_be_used_is_explained() {
        for port in ["", "0", "-1", "65536", "http", "90 91"] {
            assert!(parse(port, "").unwrap_err().contains("65535"), "{port}");
        }
        for target in ["http://example.com/", "https://localhost/", "localhost:0"] {
            let error = parse("9091", target).unwrap_err();
            assert!(error.contains("on this PC"), "{error}");
        }
    }
}
