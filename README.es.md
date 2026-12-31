<p align="center">
  <img src="icon.svg" width="104" alt="Portcraft" />
</p>

<h1 align="center">Portcraft</h1>

<p align="center">
  <strong>Descubre por qué una petición funcionó y la otra falló.</strong><br>
  Un proxy local para depurar HTTP en Windows, hecho con Rust y GPUI.
</p>

<p align="center">
  <a href="crates/ui-gpui/src/fixture.rs">Tráfico de ejemplo</a> ·
  <a href="#compilar-desde-el-código-fuente">Compilar desde el código fuente</a> ·
  <a href="README.md">Read in English</a>
</p>

<p align="center">
  <img src="demo.svg" width="1000" alt="Ejemplo basado en los pedidos simulados de Portcraft. La cantidad en cero explica el error 422." /><br>
  <sub>Ejemplo basado en los pedidos simulados de Portcraft. La cantidad en cero explica el error 422.</sub>
</p>

Abre la sesión de ejemplo, busca dos peticiones `POST /v1/orders` y elige **Compare**. Los dos pedidos usan el mismo plan. Uno pide cero unidades y recibe `422 invalid_quantity`. El otro pide una y recibe `201`. Puedes probarlo sin iniciar el proxy ni cambiar la configuración de Windows.

## Qué puedes revisar

- Lee las cabeceras y los cuerpos de las peticiones y respuestas HTTP.
- Sigue los mensajes de WebSocket en ambas direcciones y los eventos SSE a medida que llegan.
- Repite una petición contra tu servidor de pruebas y compara el resultado con el original. Portcraft guarda la repetición como un intercambio nuevo enlazado al anterior.
- El [receptor de webhooks](crates/proxy-core/src/webhook.rs) del núcleo en Rust puede recibir una entrega y reenviarla a un servicio local. La sesión de ejemplo usa tráfico simulado.

## Compilar desde el código fuente

Portcraft está en desarrollo inicial. Necesitas Windows 10 u 11 de 64 bits, Rust estable con `x86_64-pc-windows-msvc`, Visual Studio 2022 o Build Tools con **Desarrollo para el escritorio con C++** y el SDK de Windows.

```powershell
git clone https://github.com/edzondev/portcraft.git
cd portcraft
cargo build --workspace --locked
cargo run -p ui-gpui -- --fixture
```

La [sesión de ejemplo](crates/ui-gpui/src/fixture.rs) abre con 10 000 intercambios simulados y añade uno por segundo. Ejecuta `pwsh scripts/check.ps1` para revisar formato, análisis estático y pruebas igual que en CI.

## Probar tu propia app

Ejecuta `cargo run -p ui-gpui` para abrir el proxy local en `127.0.0.1:9090`. Puedes configurarlo solo en tu cliente de desarrollo. **System proxy** cambia el proxy de Windows para el usuario actual mientras Portcraft está abierto. Revisa únicamente tráfico que tengas permiso de depurar.

| Tráfico | Por defecto | Con la CA local opcional |
| --- | --- | --- |
| HTTP, WS y SSE sobre HTTP | Visible | Visible |
| HTTPS, WSS y SSE sobre HTTPS | Cifrado y oculto | Visible en clientes que confían en la CA |

### HTTPS y certificados

**Enable HTTPS…** pide a Windows que confíe en una autoridad certificadora propia de tu usuario. Portcraft arranca sin ella. Si rechazas el aviso, puedes seguir usando HTTP. DPAPI protege la clave privada en `%LOCALAPPDATA%\Portcraft\portcraft-ca.dat`.

**Remove certificate…** retira la confianza y borra la clave. También puedes quitar **Portcraft Local CA** en `certmgr.msc`. Portcraft revisa la confianza al abrir. Cambiarla corta las conexiones activas del proxy. Vuelve a abrir las ventanas de Proxy Shell.

Los clientes con almacén de confianza propio o certificado fijo pueden rechazar la conexión. Los túneles de otros protocolos, como SSH, pueden dejar de funcionar. Portcraft verifica el certificado del servidor y responde `502` si es inválido.

### Antes de repetir una petición

**Replay** envía una petición real y puede repetir una escritura. Usa datos de prueba. Revisa el destino y el cuerpo. Completa o quita los campos con `[REDACTADO]`. Los valores que escribas en esos campos vuelven a quedar ocultos en la captura.

Portcraft sigue las redirecciones del mismo origen. Antes de cambiar de origen pide confirmación y quita las cabeceras con credenciales. **Una redirección 307 o 308 puede reenviar el cuerpo completo.** Espera 10 segundos para conectar y 120 sin respuesta. Usa **Stop** para cerrar una repetición de WebSocket o SSE.

## Licencia

[MIT](LICENSE).
