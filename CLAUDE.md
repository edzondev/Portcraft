# Portcraft

- Verificación: `pwsh scripts/check.ps1`. CI ejecuta ese mismo script, así que si pasa en local debería pasar en el PR.
- El objetivo es Windows nativo con `x86_64-pc-windows-msvc`. La app depende de WinINet y del almacén de certificados de Windows, así que una prueba en WSL o con el toolchain GNU no demuestra que funcione.
- `rustls` usa `ring` porque `aws-lc-rs`, su backend por defecto, añade una compilación en C que puede pedir NASM o CMake en MSVC. Al añadir un crate que dependa de `rustls`, desactiva sus features por defecto: si entran los dos backends, `rustls` no puede elegir uno y hace panic al crear la configuración TLS. Se comprueba con `cargo tree -i aws-lc-rs`, que no debe encontrar nada.
- El proxy se construye sobre `hyper` en lugar de `hudsucker` porque este tiene abiertos fallos en dos funciones centrales de Portcraft: HTTP/2 sobre TLS entre cliente y proxy ([omjadas/hudsucker#145](https://github.com/omjadas/hudsucker/issues/145)) e interceptación de `wss://` ([omjadas/hudsucker#133](https://github.com/omjadas/hudsucker/issues/133)).
- `proxy-core` usará además `rcgen`, `tokio-tungstenite` y `rusqlite`. Ni estos ni `rustls` están todavía en los manifiestos porque Cargo avisa de las dependencias sin usar: añade cada uno junto con el código que lo necesite. `rusqlite` lleva la feature `bundled` porque Windows no trae una SQLite con la que enlazar.
