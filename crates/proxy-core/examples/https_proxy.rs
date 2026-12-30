//! Prueba manual de la interceptación HTTPS y de la confianza en la CA, que los tests no tocan.
//!
//! ```powershell
//! cargo run -p proxy-core --example https_proxy -- serve <carpeta>
//! curl.exe -x http://127.0.0.1:9091 --cacert <carpeta>\ca.crt --ssl-no-revoke https://example.com/
//! ```
//!
//! `status` solo consulta `CurrentUser\Root`. `install` y `uninstall` lo cambian, y Windows pide
//! confirmación antes.

use std::{env, error::Error, path::PathBuf};

use proxy_core::{
    CaptureConfig, CaptureEvent, CaptureStore, CertificateAuthority, HttpsConfig, Proxy,
    ProxyConfig, install_ca, is_ca_installed, uninstall_ca,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let arguments: Vec<String> = env::args().skip(1).collect();
    let [action, directory] = arguments.as_slice() else {
        return Err("uso: https_proxy <serve|status|install|uninstall> <carpeta>".into());
    };
    let directory = PathBuf::from(directory);
    let ca = CertificateAuthority::load_or_create(&directory).await?;
    // Este proceso no hace nada más mientras Windows espera la respuesta del usuario.
    match action.as_str() {
        "serve" => return serve(ca, directory).await,
        "status" => {}
        "install" => install_ca(&ca)?,
        "uninstall" => uninstall_ca(&ca)?,
        _ => return Err(format!("acción desconocida: {action}").into()),
    }
    println!("instalada={}", is_ca_installed(&ca)?);
    Ok(())
}

async fn serve(ca: CertificateAuthority, directory: PathBuf) -> Result<(), Box<dyn Error>> {
    ca.export_certificate(directory.join("ca.crt"))?;
    let config = ProxyConfig {
        https: Some(HttpsConfig::new(ca)),
        ..ProxyConfig::default()
    };
    let captures = CaptureStore::open(CaptureConfig::default()).await?;
    let mut events = captures.subscribe();
    let proxy = Proxy::start_with("127.0.0.1:9091".parse()?, config, captures).await?;
    println!("escuchando en {}", proxy.local_addr());
    loop {
        if let CaptureEvent::Completed(exchange) | CaptureEvent::Failed(exchange) =
            events.recv().await?
        {
            println!(
                "{} {} {}://{}{} {:?} {:?}",
                exchange.protocol,
                exchange.method,
                exchange.scheme,
                exchange.host,
                exchange.path,
                exchange.status,
                exchange.state
            );
        }
    }
}
