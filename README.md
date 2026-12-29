# Portcraft

Proxy local nativo de Windows para inspeccionar tráfico HTTP/HTTPS, WebSocket, SSE y webhooks. Escrito en Rust con GPUI.

En desarrollo inicial: la aplicación arranca el proxy en `127.0.0.1:9090` y muestra el tráfico HTTP/1.1 en claro que pasa por él. El proxy del sistema no se configura todavía: hay que indicarlo en cada cliente, por ejemplo con `curl.exe -x http://127.0.0.1:9090`. Faltan HTTPS y WebSocket.

## Requisitos

- Windows 10/11 x64
- Rust estable con el toolchain `x86_64-pc-windows-msvc`
- Visual Studio 2022 (o Build Tools) con «Desarrollo para el escritorio con C++» y el SDK de Windows

## Comandos

```powershell
cargo build --workspace       # compilar
cargo run -p ui-gpui          # abrir la aplicación
cargo run -p ui-gpui -- --fixture   # con tráfico simulado, sin proxy
pwsh scripts/check.ps1        # formato, lints y tests (lo mismo que CI)
```

## Licencia

[MIT](LICENSE)
