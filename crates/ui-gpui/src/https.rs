//! Consentimiento para interceptar HTTPS.
//!
//! El usuario consiente al aceptar el aviso con el que Windows instala la CA de Portcraft, y deja de
//! hacerlo al quitarla, desde Studio o desde `certmgr`. No se guarda en ningún otro sitio: al abrir
//! se pregunta a Windows si confía en ella. Mientras no lo haga, HTTPS pasa cifrado.
//!
//! Todo ocurre en el hilo del proxy. La interfaz solo envía órdenes y muestra el resultado.
#[cfg(test)]
mod tests;

use std::{convert::Infallible, future, io, path::PathBuf, sync::Arc};

use proxy_core::{CertificateAuthority, HttpsConfig, Proxy, ProxyConfig};
use tokio::{
    sync::{mpsc, oneshot},
    task::spawn_blocking,
};

use crate::shell::{self, MitmBundle};

/// Raíces de confianza del usuario. Cada llamada puede tardar lo que tarde en contestar a Windows.
///
/// Es un trait porque en un test no hay nadie que conteste, y no debe cambiar las de quien lo lanza.
pub trait Roots: Send + Sync {
    fn contains(&self, ca: &CertificateAuthority) -> io::Result<bool>;
    fn install(&self, ca: &CertificateAuthority) -> io::Result<()>;
    fn uninstall(&self, ca: &CertificateAuthority) -> io::Result<()>;
    /// Quita todas las que haya instalado Portcraft.
    fn uninstall_all(&self) -> io::Result<()>;
}

/// `CurrentUser\Root`.
struct WindowsRoots;

impl Roots for WindowsRoots {
    fn contains(&self, ca: &CertificateAuthority) -> io::Result<bool> {
        proxy_core::is_ca_installed(ca)
    }

    fn install(&self, ca: &CertificateAuthority) -> io::Result<()> {
        proxy_core::install_ca(ca)
    }

    fn uninstall(&self, ca: &CertificateAuthority) -> io::Result<()> {
        proxy_core::uninstall_ca(ca)
    }

    fn uninstall_all(&self) -> io::Result<()> {
        proxy_core::uninstall_all_cas()
    }
}

/// Dónde se guarda la CA y quién confía en ella. Por defecto, los de la aplicación.
pub struct Setup {
    /// Falta si Windows no dice dónde guardar los datos de las aplicaciones.
    pub directory: Option<PathBuf>,
    pub roots: Arc<dyn Roots>,
    /// Raíces en DER que el proxy acepta de los orígenes, además de las de Windows y las de Mozilla.
    /// La aplicación no añade ninguna: son para los orígenes de los tests.
    pub origin_roots: Vec<Vec<u8>>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            directory: shell::directory(),
            roots: Arc::new(WindowsRoots),
            origin_roots: Vec::new(),
        }
    }
}

/// Qué hace el proxy con HTTPS.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum State {
    /// Pasa cifrado: Windows no confía en la CA o todavía no hay ninguna.
    #[default]
    Off,
    /// Pasa cifrado: el usuario no quiso instalar la CA.
    Declined,
    /// Pasa cifrado: la CA guardada está dañada o la creó otro usuario.
    Damaged,
    /// Se captura. Falta el bundle si no se pudo preparar para Proxy Shell.
    On(Option<MitmBundle>),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Status {
    pub state: State,
    /// Por qué falló la última orden, para enseñárselo al usuario.
    pub problem: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Action {
    /// Al abrir: intercepta si Windows ya confía en la CA. Nunca muestra un aviso.
    Resume,
    /// Carga la CA, o crea la primera, y le pide al usuario que la instale.
    Enable,
    /// Le pide al usuario que la quite y borra su clave.
    Remove,
}

pub type Request = (Action, oneshot::Sender<Status>);

/// Extremo de la interfaz.
pub struct Control(mpsc::Sender<Request>);

impl Control {
    /// No bloquea. El canal se cierra sin respuesta si el proxy termina antes.
    pub fn request(&self, action: Action) -> oneshot::Receiver<Status> {
        let (reply, status) = oneshot::channel();
        let _ = self.0.try_send((action, reply));
        status
    }
}

pub fn channel() -> (Control, mpsc::Receiver<Request>) {
    let (sender, requests) = mpsc::channel(1);
    (Control(sender), requests)
}

/// Atiende las órdenes de una en una. No termina: se descarta al cerrar, aunque Windows siga
/// esperando la respuesta del usuario.
pub async fn serve(
    proxy: &mut Proxy,
    setup: Setup,
    mut requests: mpsc::Receiver<Request>,
) -> Infallible {
    let mut consent = Consent {
        proxy,
        setup,
        status: Status::default(),
    };
    while let Some((action, reply)) = requests.recv().await {
        consent.run(action).await;
        // Si la ventana ya no está, no hay a quién contestar.
        let _ = reply.send(consent.status.clone());
    }
    future::pending().await
}

struct Consent<'a> {
    proxy: &'a mut Proxy,
    setup: Setup,
    status: Status,
}

impl Consent<'_> {
    async fn run(&mut self, action: Action) {
        self.status.problem = None;
        let (result, failure) = match action {
            Action::Resume => (self.resume().await, "check the HTTPS certificate"),
            Action::Enable => (self.enable().await, "enable HTTPS"),
            Action::Remove => (self.remove().await, "remove the HTTPS certificate"),
        };
        match result {
            Ok(()) => {}
            // El usuario sabe lo que ha contestado: no hay ningún fallo que explicarle.
            Err(error) if proxy_core::user_declined(&error) => {
                if action == Action::Enable {
                    self.status.state = State::Declined;
                }
            }
            Err(error) => {
                if error.kind() == io::ErrorKind::InvalidData {
                    self.status.state = State::Damaged;
                }
                self.status.problem = Some(format!("Could not {failure}: {error}"));
            }
        }
    }

    async fn resume(&mut self) -> io::Result<()> {
        let Some(directory) = self.setup.directory.clone() else {
            return Ok(());
        };
        let Some(ca) = CertificateAuthority::load(&directory).await? else {
            return Ok(());
        };
        let (roots, checked) = (self.setup.roots.clone(), ca.clone());
        if blocking(move || roots.contains(&checked)).await? {
            return self.intercept(ca, directory).await;
        }
        // El usuario la quitó con `certmgr` o no la aceptó: Proxy Shell tampoco debe confiar en ella.
        blocking(move || shell::remove_certificate(&directory)).await
    }

    async fn enable(&mut self) -> io::Result<()> {
        // Sin una carpeta privada no hay dónde guardar la clave.
        let directory = self.setup.directory.clone();
        let directory = directory.ok_or_else(|| io::Error::other("LOCALAPPDATA is not set"))?;
        let ca = CertificateAuthority::load_or_create(&directory).await?;
        let (roots, installed) = (self.setup.roots.clone(), ca.clone());
        blocking(move || roots.install(&installed)).await?;
        self.intercept(ca, directory).await
    }

    /// Solo se llega aquí con una CA en la que Windows ya confía.
    async fn intercept(&mut self, ca: CertificateAuthority, directory: PathBuf) -> io::Result<()> {
        let mut https = HttpsConfig::new(ca.clone());
        https.extra_origin_roots = self.setup.origin_roots.clone();
        let config = ProxyConfig {
            https: Some(https),
            ..ProxyConfig::default()
        };
        self.proxy.restart_with(config).await?;
        let bundle = blocking(move || shell::mitm_bundle(&directory, &ca)).await;
        if let Err(error) = &bundle {
            self.status.problem = Some(format!(
                "Proxy Shell will not trust the HTTPS certificate: {error}"
            ));
        }
        self.status.state = State::On(bundle.ok().flatten());
        Ok(())
    }

    async fn remove(&mut self) -> io::Result<()> {
        let Some(directory) = self.setup.directory.clone() else {
            return Ok(());
        };
        // Si no se puede abrir, no se sabe cuál es y hay que quitar todas las de Portcraft.
        let ca = CertificateAuthority::load(&directory).await.ok().flatten();
        let roots = self.setup.roots.clone();
        blocking(move || match ca {
            Some(ca) => roots.uninstall(&ca),
            None => roots.uninstall_all(),
        })
        .await?;
        if matches!(self.status.state, State::On(_)) {
            self.proxy.restart_with(ProxyConfig::default()).await?;
        }
        // Windows ya no confía en ella y el proxy no la usa. Lo que falle ahora no cambia eso.
        self.status.state = State::Off;
        let deleted = CertificateAuthority::delete(&directory).await;
        let forgotten = blocking(move || shell::remove_certificate(&directory)).await;
        if let Err(error) = deleted.and(forgotten) {
            self.status.problem = Some(format!(
                "Windows no longer trusts the HTTPS certificate, but its files remain: {error}"
            ));
        }
        Ok(())
    }
}

/// Un aviso de Windows no puede bloquear ni la interfaz ni los hilos que atienden al proxy.
async fn blocking<T: Send + 'static>(
    call: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    spawn_blocking(call).await.map_err(io::Error::other)?
}
