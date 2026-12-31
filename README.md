# Portcraft

Proxy local nativo de Windows para inspeccionar tráfico HTTP/HTTPS, WebSocket, SSE y webhooks. Escrito en Rust con GPUI.

En desarrollo inicial: la aplicación arranca el proxy en `127.0.0.1:9090` y muestra el tráfico que pasa por él, con los mensajes de cada WebSocket y los eventos de cada stream SSE según llegan. El interruptor «System proxy» lo configura en Windows mientras la aplicación está abierta; también se puede indicar en un solo cliente, por ejemplo con `curl.exe -x http://127.0.0.1:9090`.

## Qué se captura

Para leer HTTPS, el proxy se hace pasar por cada servidor con certificados firmados por una CA propia, y Windows tiene que confiar en ella:

| Tráfico | Sin la CA | Con la CA |
| --- | --- | --- |
| `http://` y `ws://`, con sus streams SSE | Se captura | Se captura |
| `https://` y `wss://`, con sus streams SSE | Pasa cifrado y no se muestra | Se captura |

La aplicación empieza sin la CA y nunca la instala por su cuenta. «Enable HTTPS…», en la barra lateral, la crea y pide a Windows que la añada a las raíces de confianza de tu usuario. Windows muestra su propio aviso; si lo rechazas, todo lo demás sigue funcionando.

- **Dónde está la clave.** Cada usuario tiene la suya en `%LOCALAPPDATA%\Portcraft\portcraft-ca.dat`, cifrada con DPAPI para que solo pueda abrirla tu usuario de Windows.
- **Cómo quitarla.** «Remove certificate…» la retira de Windows, borra la clave y deja de capturar HTTPS. También puedes quitarla con `certmgr.msc`, donde aparece como «Portcraft Local CA»: Portcraft lo comprueba cada vez que se abre.
- **Qué se interrumpe.** Al activarla o quitarla se cierran las conexiones que pasan por el proxy. Las terminales de Proxy Shell que ya estén abiertas hay que volver a abrirlas.
- **Qué puede fallar con ella.** Rechazan la conexión los programas que no usan las raíces de Windows y los que solo aceptan un certificado concreto (*certificate pinning*). Proxy Shell prepara Node, Python y OpenSSL; `curl.exe` necesita `--ssl-no-revoke`. Los túneles con otros protocolos, como SSH, dejan de pasar. El proxy sigue verificando a cada servidor: si su certificado no es válido, responde 502.

## Repetir y comparar

«Replay» vuelve a enviar una petición capturada, tal cual o con los cambios que hagas. La respuesta se guarda como un intercambio nuevo, enlazado al original.

- **Qué pasa con los secretos.** La captura no los guarda. En la petición que vas a repetir aparece `[REDACTADO]` donde había una contraseña o un token, y no se envía hasta que lo completes o lo quites. Lo que escribas no llega al disco, y en la captura de la repetición vuelve a salir tapado.
- **A dónde se envía.** Al origen de la captura, salvo que escribas otro en la URL. Las redirecciones se siguen solo dentro del mismo origen. Si una lleva a otro, Portcraft espera a que la confirmes y le quita las cabeceras con credenciales. El cuerpo sí va entero cuando la redirección pide repetirlo (307 o 308).
- **Cuánto espera.** 10 segundos para conectar y 120 sin noticias del servidor. Los streams SSE y los WebSocket siguen abiertos hasta que pulses «Stop».

«Compare» enseña las diferencias entre las cabeceras y los cuerpos de dos peticiones cualesquiera: elige cada una con un clic en la tabla.

## Recibir webhooks

«Receive webhooks», en la barra lateral, abre un receptor en el puerto que elijas (9091 por defecto). Solo escucha en este equipo, en `127.0.0.1` y `::1`: para que le llegue un webhook de Internet hace falta un túnel. No necesita que nada pase por el proxy.

- **Qué hace con ellos.** Los captura y responde 200. Si indicas un destino, por ejemplo `localhost:3000/api/webhooks`, los entrega ahí y devuelve su respuesta. El destino tiene que ser un servidor de este equipo.
- **Qué acepta.** Peticiones `POST` con JSON o un formulario. Las demás se rechazan, pero también aparecen en la tabla.
- **Cuáles son webhooks.** Los que entran por el receptor, sea cual sea su ruta. Una petición a `/api/webhooks/…` que pasa por el proxy es tráfico normal.
- **Cómo repetirlos.** Con «Replay», como cualquier otra petición. Vuelven a entrar por el receptor, así que tiene que estar activado en el mismo puerto: si no lo está, no se envían, porque ahí puede escuchar ahora otro programa. Las redirecciones del destino no se siguen: le entregarían lo mismo otra vez.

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
