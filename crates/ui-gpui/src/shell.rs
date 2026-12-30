//! Entorno privado de la terminal. Nunca se modifica el entorno de Portcraft.
#[cfg(any(windows, test))]
use std::{collections::BTreeMap, ffi::OsString};
use std::{
    env, fs, io,
    io::Write,
    path::{Path, PathBuf},
};

/// Donde guarda sus datos la aplicación.
pub fn directory() -> Option<PathBuf> {
    env::var_os("LOCALAPPDATA")
        .filter(|s| !s.is_empty())
        .map(|path| PathBuf::from(path).join("Portcraft"))
}

/// Solo se crea para la CA de la sesión MITM actual. Un archivo abandonado
/// en el directorio de Portcraft no basta para cambiar la confianza de Python.
#[derive(Clone, Debug, PartialEq)]
pub struct MitmBundle(PathBuf);

/// Exporta el certificado de la CA para que confíen en ella las terminales que se abran ahora.
pub fn mitm_bundle(
    dir: &Path,
    ca: &proxy_core::CertificateAuthority,
) -> io::Result<Option<MitmBundle>> {
    ca.export_certificate(dir.join("ca.crt"))?;
    combined_bundle(dir, ca.certificate_der())
}

/// Las terminales nuevas dejan de confiar en la CA. El bundle se conserva: las que siguen abiertas lo
/// necesitan para verificar todos los demás certificados.
pub fn remove_certificate(dir: &Path) -> io::Result<()> {
    match fs::remove_file(dir.join("ca.crt")) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

fn combined_bundle(dir: &Path, ca: &[u8]) -> io::Result<Option<MitmBundle>> {
    let path = dir.join("ca.crt");
    if !path.is_file() {
        return Ok(None);
    }
    let Ok(local) = pem::parse(fs::read(path)?) else {
        return Ok(None);
    };
    if local.tag() != "CERTIFICATE" || local.contents() != ca {
        return Ok(None);
    }
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    for root in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
        file.write_all(pem::encode(&pem::Pem::new("CERTIFICATE", root.to_vec())).as_bytes())?;
    }
    file.write_all(pem::encode(&local).as_bytes())?;
    let path = dir.join("ca-bundle.crt");
    file.persist(&path).map_err(|error| error.error)?;
    Ok(Some(MitmBundle(path)))
}

#[cfg(any(windows, test))]
fn environment(
    port: u16,
    directory: Option<&Path>,
    bundle: Option<&MitmBundle>,
) -> BTreeMap<&'static str, OsString> {
    let proxy = OsString::from(format!("http://127.0.0.1:{port}"));
    let mut vars = BTreeMap::from([
        ("HTTP_PROXY", proxy.clone()),
        ("HTTPS_PROXY", proxy),
        ("NO_PROXY", "localhost,127.0.0.1,::1".into()),
        ("NODE_USE_ENV_PROXY", "1".into()),
        ("NODE_USE_SYSTEM_CA", "1".into()),
    ]);
    if let Some(ca) = directory
        .map(|dir| dir.join("ca.crt"))
        .filter(|ca| ca.is_file())
    {
        vars.insert("NODE_EXTRA_CA_CERTS", ca.into_os_string());
        if let Some(bundle) = bundle.filter(|bundle| bundle.0.is_file()) {
            for name in ["SSL_CERT_FILE", "REQUESTS_CA_BUNDLE"] {
                vars.insert(name, bundle.0.as_os_str().to_owned());
            }
        }
    }
    vars
}

#[cfg(windows)]
fn command(program: &str, vars: &BTreeMap<&str, OsString>) -> std::process::Command {
    let mut command = std::process::Command::new(program);
    command.envs(vars);
    command
}

#[cfg(windows)]
pub fn open(port: u16, bundle: Option<&MitmBundle>) -> io::Result<()> {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::System::Threading::CREATE_NEW_CONSOLE;

    let vars = environment(port, directory().as_deref(), bundle);
    let spawn = |program: &str| {
        command(program, &vars)
            .creation_flags(CREATE_NEW_CONSOLE)
            .spawn()
    };
    spawn("pwsh.exe")
        .or_else(|_| spawn("powershell.exe"))
        .or_else(|_| spawn("cmd.exe"))
        .map(|_| ())
}

#[cfg(not(windows))]
pub fn open(_: u16, _: Option<&MitmBundle>) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Proxy Shell requires Windows",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_environment_without_ca_uses_the_listening_port() {
        let dir = tempfile::tempdir().unwrap();
        let vars = environment(43210, Some(dir.path()), None);
        assert_eq!(vars["HTTP_PROXY"], "http://127.0.0.1:43210");
        assert_eq!(vars["HTTPS_PROXY"], vars["HTTP_PROXY"]);
        assert_eq!(vars["NO_PROXY"], "localhost,127.0.0.1,::1");
        assert_eq!(vars["NODE_USE_ENV_PROXY"], "1");
        assert_eq!(vars["NODE_USE_SYSTEM_CA"], "1");
        assert_eq!(vars.len(), 5);
        assert_eq!(environment(43210, None, None), vars);
    }

    #[cfg(windows)]
    #[test]
    fn windows_child_receives_the_proxy_environment() {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

        let dir = tempfile::tempdir().unwrap();
        let vars = environment(47123, Some(dir.path()), None);
        let output = command("cmd.exe", &vars)
            .creation_flags(CREATE_NO_WINDOW)
            .args(["/d", "/c"])
            .raw_arg("echo %HTTP_PROXY% %HTTPS_PROXY% %NO_PROXY% %NODE_USE_ENV_PROXY% %NODE_USE_SYSTEM_CA%")
            .output().unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            "http://127.0.0.1:47123 http://127.0.0.1:47123 localhost,127.0.0.1,::1 1 1"
        );
    }

    #[test]
    fn a_standalone_ca_only_extends_node_trust() {
        let dir = tempfile::Builder::new()
            .prefix("CA de prueba ñ")
            .tempdir()
            .unwrap();
        let ca = dir.path().join("ca.crt");
        std::fs::write(&ca, "test").unwrap();
        let vars = environment(9090, Some(dir.path()), None);
        assert_eq!(vars["NODE_EXTRA_CA_CERTS"], ca.as_os_str());
        assert!(!vars.contains_key("SSL_CERT_FILE"));
        assert!(!vars.contains_key("REQUESTS_CA_BUNDLE"));
        assert_eq!(vars.len(), 6);
    }

    #[test]
    fn only_active_mitm_with_additional_roots_exports_a_combined_bundle() {
        let dir = tempfile::tempdir().unwrap();
        let ca = proxy_core::CertificateAuthority::generate().unwrap();
        let other = proxy_core::CertificateAuthority::generate().unwrap();
        let path = dir.path().join("ca.crt");
        ca.export_certificate(&path).unwrap();
        assert!(
            combined_bundle(dir.path(), other.certificate_der())
                .unwrap()
                .is_none()
        );
        let bundle = combined_bundle(dir.path(), ca.certificate_der())
            .unwrap()
            .unwrap();
        let vars = environment(9090, Some(dir.path()), Some(&bundle));
        assert_eq!(vars["NODE_EXTRA_CA_CERTS"], path.as_os_str());
        assert_eq!(vars["SSL_CERT_FILE"], bundle.0.as_os_str());
        assert_eq!(vars["REQUESTS_CA_BUNDLE"], vars["SSL_CERT_FILE"]);
        let certs = pem::parse_many(std::fs::read(&bundle.0).unwrap()).unwrap();
        let (local, roots) = certs.split_last().unwrap();
        assert_eq!(local.contents(), ca.certificate_der());
        assert!(!roots.is_empty());
        assert!(
            roots
                .iter()
                .map(pem::Pem::contents)
                .eq(webpki_root_certs::TLS_SERVER_ROOT_CERTS
                    .iter()
                    .map(|root| root.as_ref()))
        );

        // Un bundle de una sesión anterior no activa MITM.
        let inactive = environment(9090, Some(dir.path()), None);
        assert!(!inactive.contains_key("SSL_CERT_FILE"));
        assert!(!inactive.contains_key("REQUESTS_CA_BUNDLE"));
    }

    #[test]
    fn terminals_trust_the_ca_until_it_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        remove_certificate(dir.path()).unwrap();
        // Sustituye el de una CA anterior.
        for _ in 0..2 {
            let ca = proxy_core::CertificateAuthority::generate().unwrap();
            assert!(mitm_bundle(dir.path(), &ca).unwrap().is_some());
        }
        let bundle = MitmBundle(dir.path().join("ca-bundle.crt"));
        assert_eq!(environment(9090, Some(dir.path()), Some(&bundle)).len(), 8);

        remove_certificate(dir.path()).unwrap();
        assert_eq!(environment(9090, Some(dir.path()), None).len(), 5);
        assert!(bundle.0.is_file());
    }
}
