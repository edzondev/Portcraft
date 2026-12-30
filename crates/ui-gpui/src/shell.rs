//! Entorno privado de la terminal. Nunca se modifica el entorno de Portcraft.
use std::io;
#[cfg(any(windows, test))]
use std::{collections::BTreeMap, ffi::OsString, path::Path};

#[cfg(any(windows, test))]
fn environment(port: u16, directory: Option<&Path>) -> BTreeMap<&'static str, OsString> {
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
        for name in ["NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE"] {
            vars.insert(name, ca.clone().into_os_string());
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
pub fn open(port: u16) -> io::Result<()> {
    use std::{env, os::windows::process::CommandExt, path::PathBuf};
    use windows_sys::Win32::System::Threading::CREATE_NEW_CONSOLE;

    let dir = env::var_os("LOCALAPPDATA")
        .filter(|s| !s.is_empty())
        .map(|path| PathBuf::from(path).join("Portcraft"));
    let vars = environment(port, dir.as_deref());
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
pub fn open(_: u16) -> io::Result<()> {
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
        let vars = environment(43210, Some(dir.path()));
        assert_eq!(vars["HTTP_PROXY"], "http://127.0.0.1:43210");
        assert_eq!(vars["HTTPS_PROXY"], vars["HTTP_PROXY"]);
        assert_eq!(vars["NO_PROXY"], "localhost,127.0.0.1,::1");
        assert_eq!(vars["NODE_USE_ENV_PROXY"], "1");
        assert_eq!(vars["NODE_USE_SYSTEM_CA"], "1");
        assert_eq!(vars.len(), 5);
        assert_eq!(environment(43210, None), vars);
    }

    #[cfg(windows)]
    #[test]
    fn windows_child_receives_the_proxy_environment() {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

        let dir = tempfile::tempdir().unwrap();
        let vars = environment(47123, Some(dir.path()));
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
    fn certificates_only_point_to_an_existing_local_ca() {
        let dir = tempfile::Builder::new()
            .prefix("CA de prueba ñ")
            .tempdir()
            .unwrap();
        let ca = dir.path().join("ca.crt");
        std::fs::write(&ca, "test").unwrap();
        let vars = environment(9090, Some(dir.path()));
        for key in ["NODE_EXTRA_CA_CERTS", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE"] {
            assert_eq!(vars[key], ca.as_os_str());
        }
        assert_eq!(vars.len(), 8);
    }
}
