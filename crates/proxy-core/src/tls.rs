//! TLS con el cliente, haciéndose pasar por el origen, y con el origen, verificándolo.

use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex, PoisonError},
};

use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::{CryptoProvider, ring},
    pki_types::CertificateDer,
};
use tokio::task::spawn_blocking;

use crate::CertificateAuthority;

/// Hosts cuyo certificado se conserva. Una página puede pedir recursos a decenas de ellos.
const MAX_LEAVES: usize = 512;

/// Interceptación de HTTPS.
#[derive(Clone, Debug)]
pub struct HttpsConfig {
    /// Firma los certificados que ven los clientes, que tienen que confiar en ella.
    pub ca: CertificateAuthority,
    /// Hosts que atraviesan el proxy sin interceptarse ni capturarse, por ejemplo porque su
    /// aplicación solo acepta un certificado concreto (*certificate pinning*).
    ///
    /// `example.com` excluye solo ese host y `*.example.com`, todos sus subdominios. No importan las
    /// mayúsculas, el punto final ni los corchetes de una IPv6.
    pub bypass_hosts: Vec<String>,
    /// Certificados raíz en DER que se aceptan de los orígenes, además de los de Windows y los de
    /// Mozilla. El certificado del origen se verifica siempre.
    pub extra_origin_roots: Vec<Vec<u8>>,
}

impl HttpsConfig {
    /// Intercepta todos los hosts y solo confía en las raíces habituales.
    pub fn new(ca: CertificateAuthority) -> Self {
        Self {
            ca,
            bypass_hosts: Vec::new(),
            extra_origin_roots: Vec::new(),
        }
    }
}

/// `ring` explícito: si algún día entrase otro backend, el proveedor por defecto haría panic.
#[expect(
    deprecated,
    reason = "rustls desaconseja ring porque no tiene intercambio de claves poscuántico, pero la \
              alternativa, aws-lc-rs, añade la compilación en C que Portcraft evita"
)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

/// TLS con los orígenes: verifica siempre su certificado.
pub(crate) async fn origin_config(extra_roots: &[Vec<u8>]) -> io::Result<Arc<ClientConfig>> {
    let extra_roots = extra_roots.to_vec();
    // Lee el almacén de Windows, así que bloquea.
    let config = spawn_blocking(move || verifying_config(&extra_roots))
        .await
        .map_err(io::Error::other)??;
    Ok(Arc::new(config))
}

fn verifying_config(extra_roots: &[Vec<u8>]) -> io::Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    // Windows descarga muchas raíces públicas la primera vez que las necesita. Las de Mozilla cubren
    // las que falten.
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    // Una raíz ilegible o mal formada solo impide confiar en ella.
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    for root in extra_roots {
        roots
            .add(CertificateDer::from(root.as_slice()))
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    }
    let mut config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

/// `EXAMPLE.com.` y `example.com` son el mismo host, igual que `[::1]` y `::1`. El destino de un
/// túnel y los hosts excluidos pasan por aquí: si no, una exclusión podría no aplicarse.
pub(crate) fn normalize_host(host: &str) -> String {
    host.trim()
        .trim_matches(['[', ']'])
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

/// Decide qué se intercepta y prepara el TLS con el cliente.
#[derive(Debug)]
pub(crate) struct Interceptor {
    ca: CertificateAuthority,
    /// Normalizados, como los hosts con los que se comparan.
    bypass_hosts: Vec<String>,
    leaves: Mutex<LeafCache>,
}

impl Interceptor {
    pub(crate) fn new(config: &HttpsConfig) -> Self {
        Self {
            ca: config.ca.clone(),
            bypass_hosts: config
                .bypass_hosts
                .iter()
                .map(|host| normalize_host(host))
                .collect(),
            leaves: Mutex::default(),
        }
    }

    /// `host` ya pasó por [`normalize_host`].
    pub(crate) fn intercepts(&self, host: &str) -> bool {
        !self
            .bypass_hosts
            .iter()
            .any(|pattern| match pattern.strip_prefix('*') {
                Some(suffix) => suffix.starts_with('.') && host.ends_with(suffix),
                None => host == pattern,
            })
    }

    /// Configuración con el certificado de `host`. Si llegan dos conexiones a la vez, la segunda
    /// espera a que la primera lo firme, lo que cuesta menos de un milisegundo.
    pub(crate) fn server_config(&self, host: &str) -> io::Result<Arc<ServerConfig>> {
        self.leaves
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_create(host, || self.create(host))
    }

    fn create(&self, host: &str) -> io::Result<Arc<ServerConfig>> {
        let (certificate, key) = self.ca.sign_leaf(host).map_err(io::Error::other)?;
        let mut config = ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key.into())
            .map_err(io::Error::other)?;
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Arc::new(config))
    }
}

/// Al llenarse descarta el certificado que lleva más tiempo sin usarse.
#[derive(Debug, Default)]
struct LeafCache {
    /// Cada entrada recuerda el valor de `uses` la última vez que se pidió.
    entries: HashMap<String, (u64, Arc<ServerConfig>)>,
    uses: u64,
}

impl LeafCache {
    fn get_or_create(
        &mut self,
        host: &str,
        create: impl FnOnce() -> io::Result<Arc<ServerConfig>>,
    ) -> io::Result<Arc<ServerConfig>> {
        self.uses = self.uses.saturating_add(1);
        if let Some((last_use, config)) = self.entries.get_mut(host) {
            *last_use = self.uses;
            return Ok(Arc::clone(config));
        }
        let config = create()?;
        if self.entries.len() >= MAX_LEAVES {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (last_use, _))| *last_use)
                .map(|(host, _)| host.clone());
            if let Some(oldest) = oldest {
                self.entries.remove(&oldest);
            }
        }
        self.entries
            .insert(host.to_owned(), (self.uses, Arc::clone(&config)));
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interceptor(bypass_hosts: &[&str]) -> Interceptor {
        let mut config = HttpsConfig::new(CertificateAuthority::generate().unwrap());
        config.bypass_hosts = bypass_hosts.iter().map(ToString::to_string).collect();
        Interceptor::new(&config)
    }

    #[test]
    fn leaf_cache_is_bounded_and_keeps_the_most_used() {
        let interceptor = interceptor(&[]);
        let shared = interceptor.server_config("compartido").unwrap();
        let mut cache = LeafCache::default();
        let mut get = |host: &str| {
            let mut created = false;
            cache
                .get_or_create(host, || {
                    created = true;
                    Ok(Arc::clone(&shared))
                })
                .unwrap();
            (created, cache.entries.len())
        };
        for n in 0..MAX_LEAVES {
            assert_eq!(get(&n.to_string()), (true, n + 1));
        }
        assert_eq!(get("0"), (false, MAX_LEAVES));
        assert_eq!(get("nuevo"), (true, MAX_LEAVES));
        assert_eq!(get("0"), (false, MAX_LEAVES));
        assert_eq!(
            get("1"),
            (true, MAX_LEAVES),
            "no se descartó el más antiguo"
        );
    }

    #[test]
    fn bypass_patterns() {
        let interceptor = interceptor(&["Example.com", "*.pinned.dev", "*"]);
        for (host, intercepted) in [
            ("example.com", false),
            ("www.example.com", true),
            ("a.b.pinned.dev", false),
            ("pinned.dev", true),
            ("notpinned.dev", true),
        ] {
            assert_eq!(interceptor.intercepts(host), intercepted, "{host}");
        }
    }

    /// Se escriben como en una URL o como salgan al copiarlos de otro sitio.
    #[test]
    fn bypass_hosts_are_normalized() {
        let interceptor = interceptor(&["example.com.", "[::1]", " *.Pinned.dev. "]);
        for (host, intercepted) in [
            ("example.com", false),
            ("www.example.com", true),
            ("::1", false),
            ("a.pinned.dev", false),
        ] {
            assert_eq!(interceptor.intercepts(host), intercepted, "{host}");
        }
    }
}
