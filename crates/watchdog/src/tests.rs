use super::*;
use tempfile::tempdir;

#[derive(Default)]
struct FakeWinInet {
    settings: Settings,
    writes: usize,
    notifications: usize,
    fail_notify: bool,
    fail_first_write: bool,
    snapshot: PathBuf,
}

impl Backend for FakeWinInet {
    fn read(&self) -> io::Result<Settings> {
        Ok(self.settings.clone())
    }

    fn write(&mut self, settings: &Settings) -> io::Result<()> {
        // Ninguna escritura, ni siquiera la primera, sin un JSON completo en disco.
        let _: Settings = serde_json::from_slice(&fs::read(&self.snapshot)?)?;
        self.writes += 1;
        if self.fail_first_write && self.writes == 1 {
            // Simula que Windows aceptó ProxyServer antes de fallar en el siguiente valor.
            self.settings.proxy_server = settings.proxy_server.clone();
            return Err(io::Error::from(io::ErrorKind::PermissionDenied));
        }
        self.settings = settings.clone();
        Ok(())
    }

    fn notify(&mut self) -> io::Result<()> {
        self.notifications += 1;
        if self.fail_notify {
            return Err(io::Error::other("fallo de WinINet"));
        }
        Ok(())
    }
}

fn backend(dir: &Path) -> FakeWinInet {
    FakeWinInet {
        settings: Settings {
            proxy_enable: Value::Missing,
            proxy_server: Value::text("http=red:8080;https=red:444"),
            auto_config_url: Value::text("https://red/peñón.pac"),
            // Distingue un valor vacío de uno ausente.
            proxy_override: Value::text(""),
        },
        snapshot: dir.join(SNAPSHOT),
        ..Default::default()
    }
}

#[test]
fn snapshot_precedes_changes_and_restoration_is_exact_and_idempotent() {
    let dir = tempdir().unwrap();
    let fake = backend(dir.path());
    let before = fake.settings.clone();
    let file = fake.snapshot.clone();
    let mut session = Session::open(dir.path(), fake).unwrap().unwrap();
    session.enable(8123).unwrap();
    let saved: Settings = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    assert_eq!(saved, before);
    let active = &session.backend.settings;
    assert_eq!(active.proxy_enable, Value::dword(1));
    assert_eq!(active.proxy_server, Value::text("127.0.0.1:8123"));
    assert_eq!(active.auto_config_url, Value::Missing);
    assert_eq!(active.proxy_override, Value::Missing);
    assert_eq!(session.backend.notifications, 1);
    session.restore().unwrap();
    assert_eq!(session.backend.settings, before);
    assert!(!file.exists());
    session.restore().unwrap();
    assert_eq!(session.backend.writes, 2);
    assert_eq!(session.backend.notifications, 2);
}

#[test]
fn only_an_orphan_can_be_recovered() {
    let dir = tempdir().unwrap();
    let fake = backend(dir.path());
    let before = fake.settings.clone();
    let mut owner = Session::open(dir.path(), fake).unwrap().unwrap();
    owner.enable(9090).unwrap();
    assert!(
        Session::open(dir.path(), backend(dir.path()))
            .unwrap()
            .is_none()
    );
    let mut after_crash = backend(dir.path());
    after_crash.settings = owner.backend.settings.clone();
    drop(owner); // El proceso murió y soltó el bloqueo sin restaurar.
    let mut next = Session::open(dir.path(), after_crash).unwrap().unwrap();
    next.restore().unwrap();
    assert_eq!(next.backend.settings, before);
    assert!(!dir.path().join(SNAPSHOT).exists());
}

#[test]
fn failed_notification_rolls_back_and_keeps_the_backup_for_retry() {
    let dir = tempdir().unwrap();
    let mut fake = backend(dir.path());
    fake.fail_notify = true;
    let before = fake.settings.clone();
    let mut session = Session::open(dir.path(), fake).unwrap().unwrap();
    assert!(session.enable(9090).is_err());
    assert_eq!(session.backend.settings, before);
    assert!(dir.path().join(SNAPSHOT).exists());
    session.backend.fail_notify = false;
    session.restore().unwrap();
    assert!(!dir.path().join(SNAPSHOT).exists());
}

#[test]
fn invalid_snapshot_is_not_overwritten_or_applied() {
    let dir = tempdir().unwrap();
    let path = dir.path().join(SNAPSHOT);
    fs::write(&path, b"{}").unwrap();
    let mut session = Session::open(dir.path(), backend(dir.path()))
        .unwrap()
        .unwrap();
    assert!(session.restore().is_err());
    assert!(session.enable(9090).is_err());
    assert_eq!(session.backend.writes, 0);
    assert_eq!(fs::read(path).unwrap(), b"{}");
}

#[test]
fn failed_publication_never_touches_the_proxy() {
    let dir = tempdir().unwrap();
    let mut session = Session::open(dir.path(), backend(dir.path()))
        .unwrap()
        .unwrap();
    fs::create_dir(dir.path().join(SNAPSHOT)).unwrap();
    assert!(session.enable(9090).is_err());
    assert_eq!(session.backend.writes, 0);
}

#[test]
fn partial_write_rolls_back_before_removing_the_snapshot() {
    let dir = tempdir().unwrap();
    let mut fake = backend(dir.path());
    fake.fail_first_write = true;
    let before = fake.settings.clone();
    let mut session = Session::open(dir.path(), fake).unwrap().unwrap();

    assert_eq!(
        session.enable(9090).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(session.backend.settings, before);
    assert_eq!(session.backend.writes, 2);
    assert_eq!(session.backend.notifications, 2);
    assert!(!dir.path().join(SNAPSHOT).exists());
}
