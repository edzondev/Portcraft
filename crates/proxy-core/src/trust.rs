//! Confianza en la CA de Portcraft dentro del almacén de certificados de Windows.
//!
//! Usa `CurrentUser\Root`, que no necesita permisos de administrador. Windows pide confirmación al
//! usuario al instalar y al quitar una raíz, y la llamada no vuelve hasta que contesta: hay que
//! hacerla fuera del hilo de la interfaz y de los hilos de Tokio.

use std::{ffi::c_void, io, mem, ptr};

use windows_sys::{
    Win32::{
        Foundation::ERROR_CANCELLED,
        Security::Cryptography::{
            CERT_CONTEXT, CERT_FIND_EXISTING, CERT_FIND_FLAGS, CERT_FIND_SUBJECT_NAME,
            CERT_STORE_ADD_USE_EXISTING, CertAddEncodedCertificateToStore, CertCloseStore,
            CertCreateCertificateContext, CertDeleteCertificateFromStore,
            CertFindCertificateInStore, CertFreeCertificateContext, CertOpenSystemStoreW,
            HCERTSTORE, X509_ASN_ENCODING,
        },
    },
    w,
};

use crate::CertificateAuthority;

/// Instala el certificado público de la CA como raíz de confianza del usuario actual.
///
/// No hace nada si ya está. Falla si el usuario responde que no al aviso de Windows.
pub fn install_ca(ca: &CertificateAuthority) -> io::Result<()> {
    Store::user_roots()?.add(ca.certificate_der())
}

/// Indica si el usuario actual confía en la CA. No cambia nada ni muestra avisos.
pub fn is_ca_installed(ca: &CertificateAuthority) -> io::Result<bool> {
    Store::user_roots()?.contains(ca.certificate_der())
}

/// Quita la CA de las raíces de confianza del usuario actual. No hace nada si no está.
pub fn uninstall_ca(ca: &CertificateAuthority) -> io::Result<()> {
    Store::user_roots()?.remove(ca.certificate_der())
}

/// Quita todas las CA de Portcraft de las raíces de confianza del usuario actual.
///
/// Las reconoce por el nombre, así que sirve cuando la guardada no se puede abrir y no se sabe cuál
/// se instaló. Windows pregunta por cada una y la primera negativa detiene el resto.
pub fn uninstall_all_cas() -> io::Result<()> {
    // Solo interesa el nombre, que es el mismo en todas.
    let ca = CertificateAuthority::generate()?;
    Store::user_roots()?.remove_namesakes(ca.certificate_der())
}

/// Indica si `error`, de una de las funciones anteriores, es que el usuario contestó que no.
pub fn user_declined(error: &io::Error) -> bool {
    error.raw_os_error() == Some(ERROR_CANCELLED.cast_signed())
}

struct Store(HCERTSTORE);

impl Store {
    fn user_roots() -> io::Result<Self> {
        // SAFETY: el primer parámetro es opcional y el segundo, una cadena UTF-16 terminada en nulo.
        Self::opened(unsafe { CertOpenSystemStoreW(0, w!("ROOT")) })
    }

    fn opened(store: HCERTSTORE) -> io::Result<Self> {
        if store.is_null() {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(store))
        }
    }

    fn add(&self, der: &[u8]) -> io::Result<()> {
        // SAFETY: el almacén está abierto, `der` es válido para la longitud indicada y el último
        // parámetro es opcional.
        let added = unsafe {
            CertAddEncodedCertificateToStore(
                self.0,
                X509_ASN_ENCODING,
                der.as_ptr(),
                length(der)?,
                CERT_STORE_ADD_USE_EXISTING,
                ptr::null_mut(),
            )
        };
        check(added)
    }

    fn contains(&self, der: &[u8]) -> io::Result<bool> {
        Ok(self.find(&Certificate::parse(der)?).is_some())
    }

    fn remove(&self, der: &[u8]) -> io::Result<()> {
        match self.find(&Certificate::parse(der)?) {
            Some(found) => found.delete(),
            None => Ok(()),
        }
    }

    /// Quita todos los certificados que se llaman igual que `der`.
    fn remove_namesakes(&self, der: &[u8]) -> io::Result<()> {
        let certificate = Certificate::parse(der)?;
        while let Some(found) = self.find_namesake(&certificate) {
            found.delete()?;
        }
        Ok(())
    }

    /// Busca exactamente el mismo certificado, no otro con el mismo nombre.
    fn find(&self, certificate: &Certificate) -> Option<Certificate> {
        // SAFETY: con `CERT_FIND_EXISTING` el parámetro es un contexto de certificado, que sigue vivo.
        unsafe { self.first(CERT_FIND_EXISTING, certificate.0.cast()) }
    }

    /// Busca uno cualquiera con el mismo nombre, que tiene que coincidir entero.
    fn find_namesake(&self, certificate: &Certificate) -> Option<Certificate> {
        // SAFETY: el contexto sigue vivo y Windows rellenó `pCertInfo` al crearlo.
        let name = unsafe { &raw const (*(*certificate.0).pCertInfo).Subject };
        // SAFETY: con `CERT_FIND_SUBJECT_NAME` el parámetro es un nombre codificado, que forma parte
        // del contexto.
        unsafe { self.first(CERT_FIND_SUBJECT_NAME, name.cast()) }
    }

    /// # Safety
    ///
    /// `parameter` tiene que ser válido y del tipo que Windows espera con `kind`.
    unsafe fn first(&self, kind: CERT_FIND_FLAGS, parameter: *const c_void) -> Option<Certificate> {
        // SAFETY: el almacén está abierto y quien llama responde de `parameter`.
        let found = unsafe {
            CertFindCertificateInStore(self.0, X509_ASN_ENCODING, 0, kind, parameter, ptr::null())
        };
        (!found.is_null()).then_some(Certificate(found))
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        // SAFETY: el almacén está abierto y nadie más lo cierra. Sin opciones, no puede fallar.
        unsafe { CertCloseStore(self.0, 0) };
    }
}

struct Certificate(*mut CERT_CONTEXT);

impl Certificate {
    fn parse(der: &[u8]) -> io::Result<Self> {
        // SAFETY: `der` es válido para la longitud indicada; Windows guarda su propia copia.
        let context =
            unsafe { CertCreateCertificateContext(X509_ASN_ENCODING, der.as_ptr(), length(der)?) };
        if context.is_null() {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(context))
        }
    }

    /// Lo quita del almacén en el que se encontró.
    fn delete(self) -> io::Result<()> {
        let context = self.0;
        // `CertDeleteCertificateFromStore` libera el contexto incluso si falla.
        mem::forget(self);
        // SAFETY: `context` es válido y no se vuelve a usar.
        check(unsafe { CertDeleteCertificateFromStore(context) })
    }
}

impl Drop for Certificate {
    fn drop(&mut self) {
        // SAFETY: el contexto es nuestro y no se ha liberado.
        unsafe { CertFreeCertificateContext(self.0) };
    }
}

fn length(der: &[u8]) -> io::Result<u32> {
    u32::try_from(der.len()).map_err(io::Error::other)
}

fn check(ok: i32) -> io::Result<()> {
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, DnType, KeyPair};
    use windows_sys::Win32::Security::Cryptography::{CERT_STORE_PROV_MEMORY, CertOpenStore};

    use super::*;

    /// Admite las mismas operaciones que `CurrentUser\Root`, pero solo existe en memoria.
    fn store() -> Store {
        // SAFETY: este proveedor no usa ninguno de los otros parámetros.
        Store::opened(unsafe { CertOpenStore(CERT_STORE_PROV_MEMORY, 0, 0, 0, ptr::null()) })
            .unwrap()
    }

    #[test]
    fn certificates_are_added_found_and_removed() {
        let store = store();
        let ca = CertificateAuthority::generate().unwrap();
        // Mismo nombre y distinta clave: no se pueden confundir.
        let other = CertificateAuthority::generate().unwrap();

        store.remove(ca.certificate_der()).unwrap();
        store.add(ca.certificate_der()).unwrap();
        store.add(ca.certificate_der()).unwrap();
        assert!(store.contains(ca.certificate_der()).unwrap());
        assert!(!store.contains(other.certificate_der()).unwrap());

        store.add(other.certificate_der()).unwrap();
        store.remove(ca.certificate_der()).unwrap();
        assert!(!store.contains(ca.certificate_der()).unwrap());
        assert!(store.contains(other.certificate_der()).unwrap());
        assert!(store.add(b"no es un certificado").is_err());
    }

    /// Las raíces de otros programas no se tocan, aunque se llamen casi igual.
    #[test]
    fn only_portcraft_authorities_are_removed_by_name() {
        let store = store();
        let authorities = [(); 3].map(|()| CertificateAuthority::generate().unwrap());
        for ca in &authorities {
            store.add(ca.certificate_der()).unwrap();
        }
        let mut params = CertificateParams::default();
        params
            .distinguished_name
            .push(DnType::CommonName, "Portcraft Local CA");
        let similar = params.self_signed(&KeyPair::generate().unwrap()).unwrap();
        store.add(similar.der()).unwrap();

        let ca = CertificateAuthority::generate().unwrap();
        store.remove_namesakes(ca.certificate_der()).unwrap();
        for ca in &authorities {
            assert!(!store.contains(ca.certificate_der()).unwrap());
        }
        assert!(store.contains(similar.der()).unwrap());
        store.remove_namesakes(ca.certificate_der()).unwrap();
    }
}
