//! El watchdog sobrevive a la muerte de Portcraft, con procesos, jobs y registro de verdad.
//!
//! Este ejecutable hace también de Portcraft y de watchdog, como `ui-gpui.exe` cuando no tiene
//! `watchdog.exe` al lado, y por eso no usa el arnés de cargo. Los procesos que tocan el proxy
//! usan una clave temporal del registro: el proxy de quien ejecuta los tests no cambia.

#[cfg(windows)]
fn main() {
    windows::main();
}

#[cfg(not(windows))]
fn main() {}

#[cfg(windows)]
mod windows {
    use std::{
        env,
        ffi::c_void,
        fs,
        io::{BufRead, BufReader, Write, stdin},
        os::windows::{
            io::{AsRawHandle, FromRawHandle, OwnedHandle},
            process::CommandExt,
        },
        panic::catch_unwind,
        path::PathBuf,
        process::{self, Child, ChildStdin, Command, Stdio},
        ptr::{null, null_mut},
        sync::mpsc,
        thread,
        time::{Duration, Instant},
    };

    use tempfile::TempDir;
    use windows_sys::Win32::{
        Foundation::{ERROR_FILE_NOT_FOUND, ERROR_SUCCESS},
        System::{
            Diagnostics::ToolHelp::{
                CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
                TH32CS_SNAPPROCESS,
            },
            JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, IsProcessInJob,
                JOB_OBJECT_LIMIT_BREAKAWAY_OK, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
                SetInformationJobObject,
            },
            Registry::{
                HKEY, HKEY_CURRENT_USER, KEY_ALL_ACCESS, KEY_QUERY_VALUE, REG_DWORD,
                REG_OPTION_VOLATILE, REG_SZ, RRF_RT_ANY, RegCloseKey, RegCreateKeyExW,
                RegDeleteTreeW, RegGetValueW, RegOpenKeyExW, RegSetValueExW,
            },
            Threading::{CREATE_BREAKAWAY_FROM_JOB, CREATE_NO_WINDOW, GetCurrentProcess},
        },
    };

    const KEY: &str = "PORTCRAFT_TEST_KEY";
    const SETTINGS: &str = r"Software\Microsoft\Windows\CurrentVersion\Internet Settings";
    const PORT: u16 = 43211;
    const DEADLINE: Duration = Duration::from_secs(10);

    pub fn main() {
        match env::args().nth(1).as_deref() {
            Some("--watch-parent") => {
                use_test_key();
                watchdog::watch_parent(&env::args().nth(2).unwrap()).unwrap();
            }
            Some("portcraft") => portcraft(),
            Some("recover") => {
                use_test_key();
                watchdog::recover().unwrap();
            }
            Some("in-a-job") => print!("{}", in_a_job()),
            _ => {
                let mut failed = false;
                for (name, test) in [
                    (
                        "closing_the_job_restores_the_proxy",
                        closing_the_job_restores_the_proxy as fn(),
                    ),
                    (
                        "killing_the_process_tree_restores_the_proxy",
                        killing_the_process_tree_restores_the_proxy,
                    ),
                    (
                        "a_job_without_breakaway_is_reported_and_the_next_start_recovers",
                        a_job_without_breakaway_is_reported_and_the_next_start_recovers,
                    ),
                    (
                        "a_normal_restore_leaves_no_process_behind",
                        a_normal_restore_leaves_no_process_behind,
                    ),
                    (
                        "the_proxy_of_whoever_runs_the_tests_is_untouched",
                        the_proxy_of_whoever_runs_the_tests_is_untouched,
                    ),
                ] {
                    let passed = catch_unwind(test).is_ok();
                    println!("test {name} ... {}", if passed { "ok" } else { "FAILED" });
                    failed |= !passed;
                }
                assert!(!failed, "hay tests que fallan");
            }
        }
    }

    /// Hace lo que Studio: activa el proxy cuando se le pide y lo restaura si llega la orden.
    fn portcraft() {
        use_test_key();
        let mut orders = stdin().lines();
        orders.next().unwrap().unwrap();
        let mut proxy = watchdog::SystemProxy::enable(PORT, || false).unwrap();
        println!(
            "{}",
            if proxy.confined() {
                "on, confined"
            } else {
                "on"
            }
        );
        orders.next().unwrap().unwrap();
        proxy.restore().unwrap();
        println!("off");
        // Sigue abierto, para que se vea si el watchdog termina antes que él.
        orders.next();
    }

    fn wide(text: &str) -> Vec<u16> {
        text.encode_utf16().chain([0]).collect()
    }

    struct Key(HKEY);

    impl Key {
        /// Volátil: si un test muere a medias, Windows la borra al reiniciar.
        fn create(path: &str) -> Self {
            let mut key = null_mut();
            // SAFETY: la ruta termina en NUL y `key` recibe el handle.
            let code = unsafe {
                RegCreateKeyExW(
                    HKEY_CURRENT_USER,
                    wide(path).as_ptr(),
                    0,
                    null(),
                    REG_OPTION_VOLATILE,
                    KEY_ALL_ACCESS,
                    null(),
                    &mut key,
                    null_mut(),
                )
            };
            assert_eq!(code, ERROR_SUCCESS, "{path}");
            Self(key)
        }

        /// Para las claves de verdad: no las crea ni pide permiso para cambiarlas.
        fn open_read_only(path: &str) -> Option<Self> {
            let mut key = null_mut();
            // SAFETY: la ruta termina en NUL y `key` recibe el handle.
            let code = unsafe {
                RegOpenKeyExW(
                    HKEY_CURRENT_USER,
                    wide(path).as_ptr(),
                    0,
                    KEY_QUERY_VALUE,
                    &mut key,
                )
            };
            if code == ERROR_FILE_NOT_FOUND {
                return None;
            }
            assert_eq!(code, ERROR_SUCCESS, "{path}");
            Some(Self(key))
        }

        fn set(&self, name: &str, kind: u32, bytes: &[u8]) {
            // SAFETY: la clave está abierta y la longitud es la del búfer.
            let code = unsafe {
                RegSetValueExW(
                    self.0,
                    wide(name).as_ptr(),
                    0,
                    kind,
                    bytes.as_ptr(),
                    bytes.len() as u32,
                )
            };
            assert_eq!(code, ERROR_SUCCESS, "{name}");
        }

        fn get(&self, name: &str) -> Option<Vec<u8>> {
            let mut bytes = vec![0; 4096];
            let mut len = bytes.len() as u32;
            // SAFETY: la clave está abierta y `len` es el tamaño del búfer.
            let code = unsafe {
                RegGetValueW(
                    self.0,
                    null(),
                    wide(name).as_ptr(),
                    RRF_RT_ANY,
                    null_mut(),
                    bytes.as_mut_ptr().cast(),
                    &mut len,
                )
            };
            if code == ERROR_FILE_NOT_FOUND {
                return None;
            }
            assert_eq!(code, ERROR_SUCCESS, "{name}");
            bytes.truncate(len as usize);
            Some(bytes)
        }

        fn values(&self) -> [Option<Vec<u8>>; 4] {
            [
                "ProxyEnable",
                "ProxyServer",
                "AutoConfigURL",
                "ProxyOverride",
            ]
            .map(|name| self.get(name))
        }
    }

    impl Drop for Key {
        fn drop(&mut self) {
            // SAFETY: es la única copia del handle.
            unsafe { RegCloseKey(self.0) };
        }
    }

    /// Sin esto se cambiaría el proxy de verdad: si falta la variable, el proceso termina aquí.
    fn use_test_key() {
        watchdog::use_test_key(&env::var(KEY).unwrap());
    }

    /// Un usuario con su propio proxy, y una copia de este ejecutable con un nombre único.
    struct Profile {
        key: String,
        settings: Key,
        before: [Option<Vec<u8>>; 4],
        exe: PathBuf,
        dir: TempDir,
    }

    impl Profile {
        fn new(name: &str) -> Self {
            let id = format!("PortcraftTest-{}-{name}", process::id());
            let key = format!(r"Software\{id}");
            let settings = Key::create(&key);
            let text = |text: &str| -> Vec<u8> {
                wide(text).into_iter().flat_map(u16::to_le_bytes).collect()
            };
            settings.set("ProxyEnable", REG_DWORD, &[0; 4]);
            settings.set("ProxyServer", REG_SZ, &text("empresa:8080"));
            settings.set("AutoConfigURL", REG_SZ, &text("https://empresa/proxy.pac"));
            let dir = tempfile::tempdir().unwrap();
            let exe = dir.path().join(format!("{id}.exe"));
            fs::copy(env::current_exe().unwrap(), &exe).unwrap();
            Self {
                before: settings.values(),
                key,
                settings,
                exe,
                dir,
            }
        }

        fn command(&self, role: &str) -> Command {
            let mut command = Command::new(&self.exe);
            command
                .arg(role)
                .env(KEY, &self.key)
                .env("LOCALAPPDATA", self.dir.path())
                .creation_flags(CREATE_NO_WINDOW);
            command
        }

        fn start(&self) -> Portcraft {
            let mut child = self
                .command("portcraft")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let stdout = BufReader::new(child.stdout.take().unwrap());
            let (send, lines) = mpsc::channel();
            thread::spawn(move || {
                for line in stdout.lines().map_while(Result::ok) {
                    let _ = send.send(line);
                }
            });
            Portcraft {
                stdin: child.stdin.take().unwrap(),
                lines,
                child,
            }
        }

        fn assert_enabled(&self) {
            let [enable, server, pac, _] = self.settings.values();
            let address = format!("127.0.0.1:{PORT}");
            let address: Vec<u8> = wide(&address)
                .into_iter()
                .flat_map(u16::to_le_bytes)
                .collect();
            assert_eq!(
                (enable, server, pac),
                (Some(vec![1, 0, 0, 0]), Some(address), None)
            );
        }

        fn assert_restored(&self) {
            wait("el proxy no se restauró", || {
                self.settings.values() == self.before
            });
            wait("quedó la copia", || {
                !self.dir.path().join("Portcraft/wininet.json").exists()
            });
        }

        fn assert_processes(&self, expected: usize) {
            let name = self.exe.file_name().unwrap().to_str().unwrap();
            wait("no son los procesos esperados", || count(name) == expected);
        }
    }

    impl Drop for Profile {
        fn drop(&mut self) {
            // SAFETY: solo borra la clave que creó este perfil.
            unsafe { RegDeleteTreeW(HKEY_CURRENT_USER, wide(&self.key).as_ptr()) };
        }
    }

    struct Portcraft {
        child: Child,
        stdin: ChildStdin,
        lines: mpsc::Receiver<String>,
    }

    impl Portcraft {
        fn order(&mut self) -> String {
            self.stdin.write_all(b"\n").unwrap();
            self.lines.recv_timeout(DEADLINE).unwrap()
        }
    }

    impl Drop for Portcraft {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn wait(problem: &str, done: impl Fn() -> bool) {
        let until = Instant::now() + DEADLINE;
        while !done() {
            assert!(Instant::now() < until, "{problem}");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn count(name: &str) -> usize {
        // SAFETY: devuelve un handle propio, o INVALID_HANDLE_VALUE, con el que no hay procesos.
        let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        // SAFETY: somos el único propietario del handle.
        let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
        let mut entry = PROCESSENTRY32W {
            dwSize: size_of::<PROCESSENTRY32W>() as u32,
            ..Default::default()
        };
        let mut found = 0;
        // SAFETY: `entry` declara su tamaño y el handle sigue abierto.
        let mut more = unsafe { Process32FirstW(snapshot.as_raw_handle(), &mut entry) };
        assert_ne!(more, 0);
        while more != 0 {
            let len = entry.szExeFile.iter().position(|c| *c == 0).unwrap();
            found += usize::from(String::from_utf16_lossy(&entry.szExeFile[..len]) == name);
            // SAFETY: igual que en la primera llamada.
            more = unsafe { Process32NextW(snapshot.as_raw_handle(), &mut entry) };
        }
        found
    }

    fn in_a_job() -> bool {
        let mut inside = 0;
        // SAFETY: el pseudohandle del proceso actual siempre es válido.
        let known = unsafe { IsProcessInJob(GetCurrentProcess(), null_mut(), &mut inside) };
        assert_ne!(known, 0);
        inside != 0
    }

    /// `cargo test` mete a sus hijos en un job del que no se sale, y ahí el watchdog siempre avisa.
    /// Ejecutado fuera de cargo, este test comprueba también que no avise de más.
    fn enabled_outside_its_job() -> &'static str {
        let probe = |flags| {
            Command::new(env::current_exe().unwrap())
                .arg("in-a-job")
                .creation_flags(CREATE_NO_WINDOW | flags)
                .output()
        };
        let output = probe(CREATE_BREAKAWAY_FROM_JOB)
            .or_else(|_| probe(0))
            .unwrap();
        match output.stdout.as_slice() {
            b"true" => "on, confined",
            b"false" => "on",
            other => panic!("{other:?}"),
        }
    }

    /// Al soltarlo mueren todos los procesos que contiene.
    fn job(limits: u32, child: &Child) -> OwnedHandle {
        let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        info.BasicLimitInformation.LimitFlags = limits;
        // SAFETY: sin nombre ni atributos de seguridad, así que el handle no se hereda.
        let job = unsafe { OwnedHandle::from_raw_handle(CreateJobObjectW(null(), null())) };
        // SAFETY: `info` es del tipo que corresponde a esa clase y vive durante la llamada.
        let set = unsafe {
            SetInformationJobObject(
                job.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&raw const info).cast::<c_void>(),
                size_of_val(&info) as u32,
            )
        };
        assert_ne!(set, 0);
        // SAFETY: los dos handles están abiertos.
        let assigned =
            unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) };
        assert_ne!(assigned, 0);
        job
    }

    fn closing_the_job_restores_the_proxy() {
        let profile = Profile::new("job");
        let mut portcraft = profile.start();
        let job = job(
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK,
            &portcraft.child,
        );
        assert_eq!(portcraft.order(), enabled_outside_its_job());
        profile.assert_enabled();
        // Sin matar antes a Portcraft: el watchdog tendría tiempo de restaurar aunque siguiera en el job.
        drop(job);
        profile.assert_restored();
        profile.assert_processes(0);
    }

    /// «Finalizar el árbol de procesos» del Administrador de tareas.
    fn killing_the_process_tree_restores_the_proxy() {
        let profile = Profile::new("tree");
        let mut portcraft = profile.start();
        assert_eq!(portcraft.order(), enabled_outside_its_job());
        profile.assert_enabled();
        let killed = Command::new("taskkill.exe")
            .args(["/T", "/F", "/PID", &portcraft.child.id().to_string()])
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            .unwrap();
        assert!(killed.status.success(), "{killed:?}");
        profile.assert_restored();
        profile.assert_processes(0);
    }

    fn a_job_without_breakaway_is_reported_and_the_next_start_recovers() {
        let profile = Profile::new("confined");
        let mut portcraft = profile.start();
        let job = job(JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, &portcraft.child);
        assert_eq!(portcraft.order(), "on, confined");
        drop(job);
        profile.assert_processes(0);
        profile.assert_enabled();
        assert!(profile.command("recover").status().unwrap().success());
        profile.assert_restored();
    }

    fn a_normal_restore_leaves_no_process_behind() {
        let profile = Profile::new("normal");
        let mut portcraft = profile.start();
        assert_eq!(portcraft.order(), enabled_outside_its_job());
        // Portcraft y el watchdog: el proceso intermedio ya terminó.
        profile.assert_processes(2);
        assert_eq!(portcraft.order(), "off");
        profile.assert_restored();
        profile.assert_processes(1);
    }

    /// El último. WinINet guarda otra copia en `Connections`, fuera de la clave que se restaura.
    fn the_proxy_of_whoever_runs_the_tests_is_untouched() {
        let missing = format!(r"Software\PortcraftTest-{}-missing", process::id());
        for _ in 0..2 {
            assert!(
                Key::open_read_only(&missing).is_none(),
                "leer creó la clave"
            );
        }
        let settings = Key::open_read_only(SETTINGS);
        let connections = Key::open_read_only(&format!(r"{SETTINGS}\Connections"));
        let read = |key: &Option<Key>, name| key.as_ref().and_then(|key| key.get(name));
        let port = PORT.to_string();
        for value in [
            read(&settings, "ProxyServer"),
            read(&connections, "DefaultConnectionSettings"),
            read(&connections, "SavedLegacySettings"),
        ] {
            // UTF-16 en la primera y ASCII en las otras.
            let text: Vec<u8> = value
                .unwrap_or_default()
                .into_iter()
                .filter(|b| *b != 0)
                .collect();
            assert!(!String::from_utf8_lossy(&text).contains(&port));
        }
    }
}
