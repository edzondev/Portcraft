//! Contrato de lo que necesita la aplicación para interceptar HTTPS solo con consentimiento.
//!
//! 1. Buscar la CA guardada no crea nada: sin consentimiento no queda ni un archivo.
//! 2. Una CA que no se puede abrir se distingue de que no haya ninguna, y solo se sustituye si se
//!    borra a propósito.
//! 3. Contestar que no al aviso de Windows se distingue de un fallo.
//! 4. Un proxy en marcha empieza y deja de interceptar sin soltar el puerto ni lo capturado, y
//!    ninguna conexión se queda con la configuración anterior.
//!
//! Ningún test toca el almacén de certificados de Windows.

use std::{
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use proxy_core::{
    CaptureConfig, CaptureStore, CertificateAuthority, ExchangeState, HttpsConfig, Proxy,
    ProxyConfig, Scheme, user_declined,
};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, ServerName},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_rustls::{TlsConnector, client::TlsStream};

const LOOPBACK: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

/// Carpeta propia de cada test, que todavía no existe.
fn directory(test: &str) -> PathBuf {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("4b1_{test}"));
    let _ = fs::remove_dir_all(&directory);
    directory
}

/// Proxy como el que arranca la aplicación: sin interceptar.
async fn start(test: &str) -> Proxy {
    let captures = CaptureStore::open(CaptureConfig {
        directory: directory(test),
        ..CaptureConfig::default()
    })
    .await
    .unwrap();
    Proxy::start_with(LOOPBACK.parse().unwrap(), ProxyConfig::default(), captures)
        .await
        .unwrap()
}

/// Configuración que intercepta y la raíz en la que tiene que confiar el cliente.
fn intercepting() -> (ProxyConfig, CertificateDer<'static>) {
    let ca = CertificateAuthority::generate().unwrap();
    let root = CertificateDer::from(ca.certificate_der().to_vec());
    let config = ProxyConfig {
        https: Some(HttpsConfig::new(ca)),
        ..ProxyConfig::default()
    };
    (config, root)
}

async fn restart(proxy: &mut Proxy, config: ProxyConfig) {
    timeout(LIMIT, proxy.restart_with(config))
        .await
        .expect("el proxy no terminó de reiniciarse")
        .unwrap();
}

/// Origen que cuelga a quien se conecta: basta para que haya un intercambio que capturar.
async fn hanging_up() -> SocketAddr {
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { while listener.accept().await.is_ok() {} });
    addr
}

async fn connect(proxy: SocketAddr, target: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(proxy).await.unwrap();
    let request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut head = Vec::new();
    timeout(LIMIT, async {
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
    })
    .await
    .expect("el proxy no respondió al CONNECT");
    let head = String::from_utf8(head).unwrap();
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    stream
}

/// Los dos extremos de un túnel que el proxy no descifra.
struct Tunnel {
    client: TcpStream,
    origin: TcpStream,
}

impl Tunnel {
    /// Falla si el proxy intercepta: no se conecta con el origen hasta que hay una petición.
    async fn open(proxy: SocketAddr) -> Self {
        let listener = TcpListener::bind(LOOPBACK).await.unwrap();
        let client = connect(proxy, listener.local_addr().unwrap()).await;
        let (origin, _) = timeout(LIMIT, listener.accept())
            .await
            .expect("el proxy interceptó el túnel")
            .unwrap();
        let mut tunnel = Self { client, origin };
        tunnel.assert_open().await;
        tunnel
    }

    /// Lo que envía el cliente, que empieza como un handshake TLS, llega tal cual al origen.
    async fn assert_open(&mut self) {
        const SENT: &[u8] = b"\x16\x03\x01cifrado";
        self.client.write_all(SENT).await.unwrap();
        let mut received = [0; SENT.len()];
        timeout(LIMIT, self.origin.read_exact(&mut received))
            .await
            .expect("el túnel no deja pasar los datos")
            .unwrap();
        assert_eq!(received, SENT);
    }
}

/// Handshake de un cliente que solo confía en `root`: no termina si el proxy no intercepta.
#[expect(
    deprecated,
    reason = "elegir el proveedor solo hace falta si hay varios: ver `src/tls.rs`"
)]
async fn open_tls(
    proxy: SocketAddr,
    target: SocketAddr,
    root: &CertificateDer<'static>,
) -> TlsStream<TcpStream> {
    let mut roots = RootCertStore::empty();
    roots.add(root.clone()).unwrap();
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(config));
    let name = ServerName::from(target.ip());
    let stream = connect(proxy, target).await;
    timeout(LIMIT, connector.connect(name, stream))
        .await
        .expect("el handshake no terminó")
        .unwrap()
}

/// Pide `target` y lee la respuesta entera.
async fn get(mut stream: impl AsyncRead + AsyncWrite + Unpin, target: &str) -> String {
    let request = format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(LIMIT, stream.read_to_string(&mut response))
        .await
        .expect("el proxy no respondió")
        .unwrap();
    response
}

async fn assert_closed(mut stream: impl AsyncRead + Unpin) {
    let read = timeout(LIMIT, stream.read(&mut [0; 1]))
        .await
        .expect("la conexión sigue abierta");
    assert!(!matches!(read, Ok(1..)), "{read:?}");
}

fn captured(proxy: &Proxy) -> Vec<(Scheme, String)> {
    let summaries = proxy.captures().list_summaries();
    summaries
        .into_iter()
        .map(|exchange| (exchange.scheme, exchange.path))
        .collect()
}

async fn load(directory: &Path) -> io::Result<Option<Vec<u8>>> {
    let ca = CertificateAuthority::load(directory).await?;
    Ok(ca.map(|ca| ca.certificate_der().to_vec()))
}

async fn load_or_create(directory: &Path) -> io::Result<Vec<u8>> {
    let ca = CertificateAuthority::load_or_create(directory).await?;
    Ok(ca.certificate_der().to_vec())
}

#[tokio::test]
async fn looking_for_the_ca_creates_nothing() {
    let directory = directory("load");
    assert_eq!(load(&directory).await.unwrap(), None);
    // Borrar la que no existe tampoco es un error.
    CertificateAuthority::delete(&directory).await.unwrap();
    assert!(!directory.exists());

    let created = load_or_create(&directory).await.unwrap();
    assert_eq!(load(&directory).await.unwrap(), Some(created));
}

#[tokio::test]
async fn an_unreadable_ca_is_only_replaced_after_deleting_it() {
    let directory = directory("unreadable");
    let created = load_or_create(&directory).await.unwrap();
    let mut files = fs::read_dir(&directory).unwrap();
    let file = files.next().unwrap().unwrap().path();
    let encrypted = fs::read(&file).unwrap();
    let mut altered = encrypted.clone();
    *altered.last_mut().unwrap() ^= 1;
    // Aquí dice DPAPI qué clave maestra hace falta. La de otro usuario o equipo no está en este.
    let mut foreign = encrypted.clone();
    foreign[24..40].fill(7);

    for (case, content) in [
        ("vacía", Vec::new()),
        ("otra cosa", b"no es una CA".to_vec()),
        ("a medias", encrypted[..encrypted.len() / 2].to_vec()),
        ("alterada", altered),
        ("de otro usuario", foreign),
    ] {
        fs::write(&file, &content).unwrap();
        let loaded = load(&directory).await.expect_err(case);
        assert_eq!(loaded.kind(), io::ErrorKind::InvalidData, "{case}");
        let replaced = load_or_create(&directory).await.expect_err(case);
        assert_eq!(replaced.kind(), io::ErrorKind::InvalidData, "{case}");
        assert_eq!(fs::read(&file).unwrap(), content, "{case}");
    }

    CertificateAuthority::delete(&directory).await.unwrap();
    assert_eq!(load(&directory).await.unwrap(), None);
    assert_ne!(load_or_create(&directory).await.unwrap(), created);
}

#[test]
fn declining_the_windows_prompt_is_not_a_failure() {
    const ERROR_ACCESS_DENIED: i32 = 5;
    // Lo que devuelve Windows 11 al contestar que no.
    const ERROR_CANCELLED: i32 = 1223;
    let declined = io::Error::from_raw_os_error(ERROR_CANCELLED);
    assert!(user_declined(&declined));
    for failure in [
        io::Error::from_raw_os_error(ERROR_ACCESS_DENIED),
        io::ErrorKind::Interrupted.into(),
        io::Error::other("cancelado"),
    ] {
        assert!(!user_declined(&failure), "{failure}");
    }
}

#[tokio::test]
async fn a_running_proxy_starts_and_stops_intercepting() {
    let mut proxy = start("consent").await;
    let address = proxy.local_addr();
    let origin = hanging_up().await;
    let before = Tunnel::open(address).await;
    let stream = TcpStream::connect(address).await.unwrap();
    get(stream, &format!("http://{origin}/antes")).await;
    assert_eq!(captured(&proxy), [(Scheme::Http, "/antes".to_owned())]);

    let (config, root) = intercepting();
    restart(&mut proxy, config).await;
    assert_eq!(proxy.local_addr(), address);
    // Si siguiera abierto, lo que pasa por él no se capturaría nunca.
    assert_closed(before.client).await;
    get(open_tls(address, origin, &root).await, "/durante").await;
    let both = [
        (Scheme::Http, "/antes".to_owned()),
        (Scheme::Https, "/durante".to_owned()),
    ];
    assert_eq!(captured(&proxy), both);

    let intercepted = open_tls(address, origin, &root).await;
    restart(&mut proxy, ProxyConfig::default()).await;
    assert_eq!(proxy.local_addr(), address);
    // Tener la conexión abierta no puede alargar un consentimiento que ya se retiró.
    assert_closed(intercepted).await;
    Tunnel::open(address).await;
    assert_eq!(captured(&proxy), both);
}

#[tokio::test]
async fn a_rejected_configuration_changes_nothing() {
    let mut proxy = start("rejected").await;
    let mut before = Tunnel::open(proxy.local_addr()).await;
    let (mut config, _) = intercepting();
    config.https.as_mut().unwrap().extra_origin_roots = vec![b"no es un certificado".to_vec()];

    let error = proxy.restart_with(config).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
    before.assert_open().await;
    Tunnel::open(proxy.local_addr()).await;
}

#[tokio::test]
async fn responses_in_progress_finish_while_new_connections_are_intercepted() {
    let mut proxy = start("in_progress").await;
    let address = proxy.local_addr();
    let idle = Tunnel::open(address).await;
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let target = format!("http://{}/lenta", listener.local_addr().unwrap());
    let client = tokio::spawn(async move {
        let stream = TcpStream::connect(address).await.unwrap();
        get(stream, &target).await
    });
    let (mut origin, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    origin
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nuno,")
        .await
        .unwrap();

    let (config, root) = intercepting();
    let during = async {
        // El corte de los túneles indica que el cambio ya ha empezado.
        assert_closed(idle.client).await;
        open_tls(address, hanging_up().await, &root).await;
        origin.write_all(b"dos.").await.unwrap();
    };
    tokio::join!(restart(&mut proxy, config), during);
    let response = client.await.unwrap();
    assert!(response.ends_with("uno,dos."), "{response}");
}

/// Con el proxy del sistema activo, un puerto sin nadie deja a Windows sin red, y otro programa
/// podría quedárselo. Un stream SSE no termina nunca: es cuando más tarda el cambio.
#[tokio::test]
async fn the_port_is_never_free_while_an_endless_response_is_cut() {
    let mut proxy = start("port").await;
    let address = proxy.local_addr();
    let listener = TcpListener::bind(LOOPBACK).await.unwrap();
    let origin = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(address).await.unwrap();
    let request = format!("GET http://{origin}/ HTTP/1.1\r\nHost: {origin}\r\n\r\n");
    client.write_all(request.as_bytes()).await.unwrap();
    let (mut stream, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    stream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\ndata: 1\n\n")
        .await
        .unwrap();
    client.read_u8().await.unwrap();

    let taking = async {
        loop {
            let taken = TcpListener::bind(address).await;
            assert!(taken.is_err(), "el puerto quedó libre");
            sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        () = taking => {}
        () = restart(&mut proxy, intercepting().0) => {}
    }
    // Al volver ya no queda nadie con la configuración anterior.
    let endless = proxy.captures().list_summaries().pop().unwrap();
    assert_ne!(endless.state, ExchangeState::InProgress);
    // Da igual lo que hubiera recibido: lo que se comprueba es que la conexión termina.
    let _ = timeout(LIMIT, client.read_to_end(&mut Vec::new()))
        .await
        .expect("el stream sigue abierto");

    proxy.shutdown().await.unwrap();
    let released = TcpListener::bind(address).await;
    released.expect("el puerto sigue ocupado");
}
