# Portcraft

Proxy local nativo de Windows para inspeccionar tráfico HTTP/HTTPS, WebSocket, SSE y webhooks. Escrito en Rust con GPUI.

En desarrollo inicial: `proxy-core` ya reenvía HTTP/1.1 en claro, pero la aplicación todavía abre una ventana vacía y no lo usa. Faltan HTTPS y WebSocket.

## Requisitos

- Windows 10/11 x64
- Rust estable con el toolchain `x86_64-pc-windows-msvc`
- Visual Studio 2022 (o Build Tools) con «Desarrollo para el escritorio con C++» y el SDK de Windows

## Comandos

```powershell
cargo build --workspace       # compilar
cargo run -p ui-gpui          # abrir la aplicación
pwsh scripts/check.ps1        # formato, lints y tests (lo mismo que CI)
```

## Licencia

[MIT](LICENSE)
