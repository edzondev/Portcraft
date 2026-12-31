# Código Rust en Portcraft

## Simplicidad

- Empieza con lo más simple que funcione y no diseñes para casos futuros. Un trait con una sola implementación, un genérico con un solo tipo o un crate nuevo necesitan un motivo que exista hoy.
- Unifica código en la tercera repetición, y solo si las tres cambian por la misma razón.
- No hay límite de líneas. Separa una función, un módulo o una vista de GPUI si hace una segunda cosa con nombre propio, tiene su propio estado, se usa en dos o más sitios o merece un test propio. Un archivo largo que se lee de arriba abajo es mejor que pasar el mismo parámetro por tres niveles.
- Usa la biblioteca estándar o un crate que ya esté en el workspace antes de añadir otro.

## Tipos y errores

- Representa los estados con `enum`, no con varios `bool` o `Option` que deban coincidir. Convierte los datos externos a tipos propios al entrar y no los vuelvas a validar dentro.
- Propaga con `?` y trata el error donde se pueda hacer algo: la tarea de cada conexión, `main` o la interfaz. El fallo de una conexión no detiene el proxy.
- Si descartas un `Result` con `let _ =`, tiene que ser porque el fallo da igual; si no es evidente, di por qué en un comentario.
- Nada que venga de la red puede provocar un panic. `proxy-core` activa lints para `unwrap`, `expect`, `panic!`, indexado y conversiones con `as` que pierden datos; las sumas y restas sobre longitudes externas usan `checked_*` o `saturating_*`, porque eso no lo cubre ningún lint.

## Qué proteger

Antes de añadir o quitar una protección, pregunta: si falta, ¿el usuario solo repite la acción, o queda algo mal?

- **Solo repite la acción** (doble clic, cerrar un panel a medias): basta con desactivar el botón mientras trabaja. No añadas contadores de intentos ni bloqueos.
- **Queda algo mal**: protégelo siempre. Son el proxy del sistema sin restaurar, la clave privada de la CA expuesta, tráfico alterado, y una captura que no coincide con lo que se envió.

`Drop` restaura en un cierre normal y en un panic con unwind, pero no si el proceso muere o llama a `process::exit`. Por eso existe `watchdog`, y por eso el perfil de release no usa `panic = "abort"`. El watchdog no es hijo de Portcraft y sale de su job si este lo permite, para no morir con él: cuando `SystemProxy::confined` dice que no pudo, Studio lo avisa. Al cerrar, GPUI da 200 ms en total a todos los `on_app_quit`: restaura ahí el proxy del sistema antes que nada, sin esperar a las conexiones abiertas.

## Rendimiento

- Reenvía los cuerpos en streaming. Acumularlos en memoria rompe SSE y las descargas grandes; para capturarlos, guarda una copia con límite de tamaño.
- Usa canales con límite entre el proxy y la interfaz, y decide qué pasa cuando se llenan: la captura puede perder entradas si lo indica, el tráfico no se bloquea.
- No bloquees el runtime de Tokio: `rusqlite` y las API de Windows van en un hilo propio o en `spawn_blocking`. No mantengas un `Mutex` bloqueado durante un `.await`.
- GPUI tiene su propio ejecutor y no usa Tokio. El código de Tokio lanzado desde GPUI hace panic si no hay un runtime activo: el proxy corre en el suyo y habla con la interfaz por canales.
- `render` solo describe la vista, sin E/S ni cálculos largos, que van en `background_spawn`. Las listas de tráfico usan `uniform_list` o la tabla virtual de `gpui-component`, y las actualizaciones se agrupan antes de llamar a `notify`.
- Para el resto, mide en `--release` antes de optimizar. Un `clone` que simplifica el código se queda si no aparece en el perfil.

## Interfaz y `unsafe`

- Toma los colores de `cx.theme()`, no de valores hexadecimales.
- Mantén `unsafe` en funciones pequeñas con una API segura por fuera y un comentario `// SAFETY:` que explique por qué es válido.
