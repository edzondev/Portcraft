# Portcraft

Proxy local nativo de Windows para inspeccionar tráfico HTTP/HTTPS, WebSocket, SSE y webhooks. Escrito en Rust con GPUI.

En desarrollo inicial: la aplicación arranca el proxy en `127.0.0.1:9090` y muestra el tráfico HTTP/1.1 en claro que pasa por él, con los mensajes de cada WebSocket y los eventos de cada stream SSE según llegan. El interruptor «System proxy» lo configura en Windows mientras la aplicación está abierta; también se puede indicar en un solo cliente, por ejemplo con `curl.exe -x http://127.0.0.1:9090`. Falta activar HTTPS en la aplicación: `proxy-core` ya intercepta `https://` y `wss://`, pero de momento ese tráfico pasa cifrado y no se muestra.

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
