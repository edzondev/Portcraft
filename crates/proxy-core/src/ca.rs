//! CA local de Portcraft: firma los certificados con los que el proxy intercepta HTTPS.

use std::{
    fmt,
    fs::{self, File},
    io::{self, Write},
    net::IpAddr,
    ops::Deref,
    path::{Path, PathBuf},
    process, ptr, slice,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, SanType, date_time_ymd,
};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, pem::PemObject};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::Cryptography::{
        CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
    },
};
use zeroize::{Zeroize, Zeroizing};

/// Certificado y clave privada juntos y cifrados: así no pueden quedar desparejados.
const FILE_NAME: &str = "portcraft-ca.dat";
const PRIVATE_KEY_HEADER: &str = "-----BEGIN PRIVATE KEY-----";
static NEXT_TEMPORARY: AtomicU64 = AtomicU64::new(0);

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const CA_DAYS: u32 = 10 * 365;
/// Algunos clientes rechazan certificados de servidor de más de 398 días.
const LEAF_DAYS: u32 = 365;

/// CA raíz propia de esta instalación. Clonarla no copia la clave.
///
/// Quien tenga su clave puede suplantar cualquier web ante el usuario que confíe en ella, así que
/// la clave no se expone en la API ni en `Debug`, y en disco solo está cifrada.
#[derive(Clone)]
pub struct CertificateAuthority(Arc<Inner>);

struct Inner {
    certificate: CertificateDer<'static>,
    certificate_pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl fmt::Debug for CertificateAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertificateAuthority")
            .finish_non_exhaustive()
    }
}

impl CertificateAuthority {
    /// CA nueva que solo existe en memoria.
    pub fn generate() -> io::Result<Self> {
        Self::from_pem(&generate_pem()?)
    }

    /// Carga la CA guardada en `directory` o, si no hay ninguna, crea una y la guarda.
    ///
    /// El archivo se cifra con DPAPI: solo lo puede abrir el mismo usuario en el mismo equipo. Si
    /// está dañado devuelve un error en vez de crear otra CA, que no sería la que instaló el
    /// usuario; para empezar de cero hay que llamar a [`Self::delete`] y volver a instalar el
    /// certificado.
    ///
    /// Necesita un runtime de Tokio activo.
    pub async fn load_or_create(directory: impl Into<PathBuf>) -> io::Result<Self> {
        let directory = directory.into();
        blocking(move || load_or_create(&directory)).await
    }

    /// Carga la CA guardada en `directory`, o `None` si no hay ninguna. No crea nada.
    ///
    /// Si el archivo está dañado o lo cifró otro usuario, el error es
    /// [`InvalidData`](io::ErrorKind::InvalidData): reintentarlo no sirve de nada.
    ///
    /// Necesita un runtime de Tokio activo.
    pub async fn load(directory: impl Into<PathBuf>) -> io::Result<Option<Self>> {
        let path = directory.into().join(FILE_NAME);
        blocking(move || if_exists(load(&path))).await
    }

    /// Borra la CA guardada en `directory`, si la hay. No cambia en qué confía Windows.
    ///
    /// Necesita un runtime de Tokio activo.
    pub async fn delete(directory: impl Into<PathBuf>) -> io::Result<()> {
        let path = directory.into().join(FILE_NAME);
        blocking(move || if_exists(fs::remove_file(path)).map(|_| ())).await
    }

    /// Certificado público en DER.
    pub fn certificate_der(&self) -> &[u8] {
        &self.0.certificate
    }

    /// Certificado público en PEM.
    pub fn certificate_pem(&self) -> &str {
        &self.0.certificate_pem
    }

    /// Escribe el certificado público (`ca.crt`) en PEM. Sustituye el archivo si ya existe.
    pub fn export_certificate(&self, path: impl AsRef<Path>) -> io::Result<()> {
        fs::write(path, self.certificate_pem())
    }

    /// Firma un certificado de servidor para `host`, un nombre DNS o una IP sin corchetes.
    pub(crate) fn sign_leaf(
        &self,
        host: &str,
    ) -> Result<(CertificateDer<'static>, PrivatePkcs8KeyDer<'static>), rcgen::Error> {
        let mut params = CertificateParams::default();
        params
            .distinguished_name
            .push(DnType::CommonName, "Portcraft");
        params.subject_alt_names = vec![match host.parse::<IpAddr>() {
            Ok(address) => SanType::IpAddress(address),
            Err(_) => SanType::DnsName(host.try_into()?),
        }];
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.use_authority_key_identifier_extension = true;
        set_validity(&mut params, LEAF_DAYS);
        let key = KeyPair::generate()?;
        let certificate = params.signed_by(&key, &self.0.issuer)?;
        Ok((certificate.der().clone(), key.serialize_der().into()))
    }

    /// `pem` contiene el certificado y, detrás, la clave.
    fn from_pem(pem: &str) -> io::Result<Self> {
        let (certificate_pem, key) = pem
            .find(PRIVATE_KEY_HEADER)
            .and_then(|start| pem.split_at_checked(start))
            .ok_or_else(|| invalid("falta la clave privada de la CA"))?;
        Ok(Self(Arc::new(Inner {
            certificate: CertificateDer::from_pem_slice(certificate_pem.as_bytes())
                .map_err(invalid)?,
            certificate_pem: certificate_pem.to_owned(),
            issuer: Issuer::new(ca_params(), KeyPair::from_pem(key).map_err(invalid)?),
        })))
    }
}

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

/// El emisor de los certificados hoja se construye con estos mismos datos al cargar la CA: si
/// cambian el nombre o los usos, las CA ya guardadas dejan de validar lo que firman.
fn ca_params() -> CertificateParams {
    let mut params = CertificateParams::default();
    params
        .distinguished_name
        .push(DnType::CommonName, "Portcraft Local CA");
    params
        .distinguished_name
        .push(DnType::OrganizationName, "Portcraft");
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params
}

/// El texto se borra de la memoria al soltarlo. Las copias que hacen `rcgen` y `pem` por dentro, no.
fn generate_pem() -> io::Result<Zeroizing<String>> {
    let key = KeyPair::generate().map_err(io::Error::other)?;
    let mut params = ca_params();
    set_validity(&mut params, CA_DAYS);
    let certificate = params.self_signed(&key).map_err(io::Error::other)?.pem();
    let key = Zeroizing::new(key.serialize_pem());
    // Con sitio para todo desde el principio: si creciera, dejaría atrás una copia sin borrar.
    let mut pem = Zeroizing::new(String::with_capacity(certificate.len() + key.len()));
    pem.push_str(&certificate);
    pem.push_str(&key);
    Ok(pem)
}

/// Empieza un día antes por si el reloj de otro dispositivo va atrasado.
fn set_validity(params: &mut CertificateParams, days: u32) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let start = date_time_ymd(1970, 1, 1) + now.saturating_sub(DAY);
    params.not_before = start;
    params.not_after = start + DAY * days;
}

async fn blocking<T: Send + 'static>(
    call: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(call)
        .await
        .map_err(io::Error::other)?
}

fn if_exists<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        result => result.map(Some),
    }
}

fn load_or_create(directory: &Path) -> io::Result<CertificateAuthority> {
    let path = directory.join(FILE_NAME);
    if let Some(ca) = if_exists(load(&path))? {
        return Ok(ca);
    }
    fs::create_dir_all(directory)?;
    let encrypted = protect(generate_pem()?.as_bytes())?;
    let number = NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed);
    let temporary = directory.join(format!("{FILE_NAME}.{}-{number}.tmp", process::id()));
    // Si ya hay un archivo con ese nombre no es nuestro: mejor fallar que escribir en él.
    let mut file = File::create_new(&temporary)?;
    let written = file.write_all(&encrypted).and_then(|()| file.sync_all());
    drop(file);
    // El enlace publica el archivo ya completo y, al contrario que `rename`, falla si otro Portcraft
    // guardó antes la suya: en ese caso vale la del otro.
    let published = written.and_then(|()| fs::hard_link(&temporary, &path));
    // Si falla queda una copia cifrada que no usa nadie.
    let _ = fs::remove_file(&temporary);
    match published {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(error),
        _ => load(&path),
    }
}

fn load(path: &Path) -> io::Result<CertificateAuthority> {
    let pem = unprotect(&fs::read(path)?)
        .map_err(|error| invalid(format!("no se pudo descifrar {}: {error}", path.display())))?;
    CertificateAuthority::from_pem(str::from_utf8(&pem).map_err(invalid)?)
}

/// Cifra con la clave del usuario de Windows.
fn protect(data: &[u8]) -> io::Result<Output> {
    let input = blob(data)?;
    let mut output = CRYPT_INTEGER_BLOB::default();
    // SAFETY: `input` apunta a `data`, que sigue vivo y la función no modifica; los punteros nulos
    // son parámetros opcionales y `output` es válido para escribir.
    let ok = unsafe {
        CryptProtectData(
            &raw const input,
            ptr::null(),
            ptr::null(),
            ptr::null(),
            ptr::null(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &raw mut output,
        )
    };
    take_output(ok, &output)
}

fn unprotect(data: &[u8]) -> io::Result<Output> {
    let input = blob(data)?;
    let mut output = CRYPT_INTEGER_BLOB::default();
    // SAFETY: como en `protect`.
    let ok = unsafe {
        CryptUnprotectData(
            &raw const input,
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            ptr::null(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &raw mut output,
        )
    };
    take_output(ok, &output)
}

fn blob(data: &[u8]) -> io::Result<CRYPT_INTEGER_BLOB> {
    Ok(CRYPT_INTEGER_BLOB {
        cbData: u32::try_from(data.len()).map_err(invalid)?,
        pbData: data.as_ptr().cast_mut(),
    })
}

/// Se queda con el resultado de DPAPI. `ok` es lo que devolvió la función que lo rellenó.
fn take_output(ok: i32, output: &CRYPT_INTEGER_BLOB) -> io::Result<Output> {
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Output {
        data: output.pbData,
        len: usize::try_from(output.cbData).map_err(invalid)?,
    })
}

/// Memoria que reservó DPAPI. Puede tener la clave en claro, así que se borra antes de liberarla y se
/// lee sin copiarla a otro sitio.
struct Output {
    data: *mut u8,
    len: usize,
}

impl Deref for Output {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // Sin datos puede no haber puntero, y un slice no admite uno nulo ni con longitud 0.
        if self.len == 0 || self.data.is_null() {
            return &[];
        }
        // SAFETY: `data` apunta a los `len` bytes que escribió DPAPI, que son de `self` y solo se
        // liberan al soltarlo.
        unsafe { slice::from_raw_parts(self.data, self.len) }
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if !self.is_empty() {
            // SAFETY: como en `deref`, que ya descartó el puntero nulo, y nadie más los está usando.
            unsafe { slice::from_raw_parts_mut(self.data, self.len) }.zeroize();
        }
        // SAFETY: DPAPI reserva con `LocalAlloc` y esto solo se libera aquí. Con un puntero nulo no
        // hace nada.
        unsafe { LocalFree(self.data.cast()) };
    }
}

#[cfg(test)]
mod tests {
    use std::env;

    use windows_sys::Win32::System::{
        Diagnostics::Debug::ReadProcessMemory, Threading::GetCurrentProcess,
    };

    use super::*;

    /// Si el contenido de `secret` sigue en memoria después de soltarlo. Leer memoria liberada desde
    /// Rust no es válido, así que la copia Windows.
    fn survives(secret: impl Deref<Target: AsRef<[u8]>>) -> bool {
        let original = (*secret).as_ref().to_vec();
        let address = (*secret).as_ref().as_ptr();
        // Se reserva antes de soltarlo para que no ocupe su sitio.
        let mut found = vec![0; original.len()];
        drop(secret);
        // SAFETY: `found` tiene sitio para lo que se pide. Si `address` ya no se puede leer, la
        // función falla y no copia nada.
        unsafe {
            ReadProcessMemory(
                GetCurrentProcess(),
                address.cast(),
                found.as_mut_ptr().cast(),
                found.len(),
                ptr::null_mut(),
            )
        };
        // El sistema usa el principio de los bloques libres para enlazarlos.
        let half = original.len() / 2;
        found[half..] == original[half..]
    }

    #[test]
    fn secrets_are_wiped_before_being_freed() {
        let secret = [b'x'; 512];
        let decrypted = unprotect(&protect(&secret).unwrap()).unwrap();
        assert_eq!(*decrypted, secret);
        assert!(!survives(decrypted), "queda el resultado de DPAPI");
        assert!(
            !survives(generate_pem().unwrap()),
            "queda el PEM con la clave"
        );
    }

    /// Sin datos no tiene por qué haber puntero, y un slice no admite uno nulo.
    #[test]
    fn output_without_data_is_empty() {
        for len in [0, 4] {
            let output = CRYPT_INTEGER_BLOB {
                cbData: len,
                pbData: ptr::null_mut(),
            };
            assert!(take_output(1, &output).unwrap().is_empty());
        }
        assert!(unprotect(&protect(b"").unwrap()).unwrap().is_empty());
    }

    /// Un archivo que ya estaba ahí lo puso otro: ni se pisa ni se usa para guardar la CA.
    #[test]
    fn existing_temporary_file_is_not_reused() {
        let directory = env::temp_dir().join(format!("portcraft-ca-{}", process::id()));
        fs::create_dir_all(&directory).unwrap();
        let number = NEXT_TEMPORARY.load(Ordering::Relaxed);
        let temporary = directory.join(format!("{FILE_NAME}.{}-{number}.tmp", process::id()));
        fs::write(&temporary, "ajeno").unwrap();

        let created = load_or_create(&directory);
        let files = fs::read_dir(&directory).unwrap().count();
        let content = fs::read(&temporary);
        fs::remove_dir_all(&directory).unwrap();
        assert_eq!(created.unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!((files, content.unwrap()), (1, b"ajeno".to_vec()));
    }
}
