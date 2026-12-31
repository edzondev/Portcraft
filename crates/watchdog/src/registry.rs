//! WinINet por usuario. Los nombres y la clave son constantes; el JSON solo aporta valores.
use std::{
    io,
    ptr::{null, null_mut},
    sync::OnceLock,
};

use windows_sys::{
    Win32::{
        Foundation::{ERROR_FILE_NOT_FOUND, ERROR_SUCCESS},
        Networking::WinInet::{
            INTERNET_OPTION_REFRESH, INTERNET_OPTION_SETTINGS_CHANGED, InternetSetOptionW,
        },
        System::Registry::{
            HKEY, HKEY_CURRENT_USER, KEY_QUERY_VALUE, KEY_SET_VALUE, RegCloseKey, RegDeleteValueW,
            RegOpenKeyExW, RegQueryValueExW, RegSetValueExW,
        },
    },
    core::{PCWSTR, w},
};

use super::{Backend, Settings, Value};

const KEY: PCWSTR = w!(r"Software\Microsoft\Windows\CurrentVersion\Internet Settings");
/// Sustituye a `KEY` en los tests de integración, que matan procesos con el proxy activo.
static TEST_KEY: OnceLock<Vec<u16>> = OnceLock::new();

/// Solo para tests: este proceso usa otra clave de HKEY_CURRENT_USER y no avisa a WinINet, que al
/// recibir el aviso copia lo que lee a la configuración de verdad.
#[doc(hidden)]
pub fn use_test_key(path: &str) {
    TEST_KEY.get_or_init(|| path.encode_utf16().chain([0]).collect());
}

const ENABLE: PCWSTR = w!("ProxyEnable");
const SERVER: PCWSTR = w!("ProxyServer");
const PAC: PCWSTR = w!("AutoConfigURL");
const OVERRIDE: PCWSTR = w!("ProxyOverride");

fn check(code: u32) -> io::Result<()> {
    match code {
        ERROR_SUCCESS => Ok(()),
        _ => Err(io::Error::from_raw_os_error(code as i32)),
    }
}

struct Key(HKEY);

impl Key {
    fn open() -> io::Result<Self> {
        let path = TEST_KEY.get().map_or(KEY, |path| path.as_ptr());
        let mut key = null_mut();
        // SAFETY: path es UTF-16 terminado en NUL y key recibe el handle al tener éxito.
        check(unsafe {
            RegOpenKeyExW(
                HKEY_CURRENT_USER,
                path,
                0,
                KEY_QUERY_VALUE | KEY_SET_VALUE,
                &mut key,
            )
        })?;
        Ok(Self(key))
    }

    fn read(&self, name: PCWSTR) -> io::Result<Value> {
        let mut len = 0;
        let mut kind = 0;
        // SAFETY: solo se usan los nombres estáticos de arriba y la clave está abierta.
        // Con lpData nulo se consulta el tamaño en bytes.
        let code =
            unsafe { RegQueryValueExW(self.0, name, null(), &mut kind, null_mut(), &mut len) };
        if code == ERROR_FILE_NOT_FOUND {
            return Ok(Value::Missing);
        }
        check(code)?;
        let mut bytes = vec![0; len as usize];
        // SAFETY: el búfer admite len bytes. Si el valor creció, ERROR_MORE_DATA
        // aborta la activación antes de escribir nada.
        check(unsafe {
            RegQueryValueExW(
                self.0,
                name,
                null(),
                &mut kind,
                bytes.as_mut_ptr(),
                &mut len,
            )
        })?;
        bytes.truncate(len as usize);
        Ok(Value::Present { kind, bytes })
    }

    fn write(&self, name: PCWSTR, value: &Value) -> io::Result<()> {
        match value {
            Value::Missing => {
                // SAFETY: nombre estático terminado en NUL, clave válida durante la llamada.
                match unsafe { RegDeleteValueW(self.0, name) } {
                    ERROR_FILE_NOT_FOUND => Ok(()),
                    code => check(code),
                }
            }
            Value::Present { kind, bytes } => {
                let len = u32::try_from(bytes.len()).map_err(io::Error::other)?;
                // SAFETY: nombre estático, clave abierta y len es el tamaño exacto del búfer.
                check(unsafe { RegSetValueExW(self.0, name, 0, *kind, bytes.as_ptr(), len) })
            }
        }
    }
}

impl Drop for Key {
    fn drop(&mut self) {
        // SAFETY: es la única copia propietaria del handle de RegOpenKeyExW.
        unsafe { RegCloseKey(self.0) };
    }
}

pub(super) struct Registry;

impl Backend for Registry {
    fn read(&self) -> io::Result<Settings> {
        let key = Key::open()?;
        Ok(Settings {
            proxy_enable: key.read(ENABLE)?,
            proxy_server: key.read(SERVER)?,
            auto_config_url: key.read(PAC)?,
            proxy_override: key.read(OVERRIDE)?,
        })
    }

    fn write(&mut self, settings: &Settings) -> io::Result<()> {
        let key = Key::open()?;
        // Intentar restaurar los cuatro aunque uno falle. Activar el proxy al final.
        key.write(SERVER, &settings.proxy_server)
            .and(key.write(PAC, &settings.auto_config_url))
            .and(key.write(OVERRIDE, &settings.proxy_override))
            .and(key.write(ENABLE, &settings.proxy_enable))
    }

    fn notify(&mut self) -> io::Result<()> {
        if TEST_KEY.get().is_some() {
            return Ok(());
        }
        let send = |option| {
            // SAFETY: ambas opciones son globales y no reciben datos.
            if unsafe { InternetSetOptionW(null(), option, null(), 0) } == 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        };
        send(INTERNET_OPTION_SETTINGS_CHANGED).and(send(INTERNET_OPTION_REFRESH))
    }
}
