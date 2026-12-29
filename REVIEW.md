# Guía de revisión

## Bloqueante (Important)

- El proxy WinINet del usuario puede quedar sin restaurar en alguna salida: cierre normal, error, panic o muerte del proceso. Deja al usuario sin red.
- Certificados o claves inseguros: clave privada de la CA en logs, en el repositorio o legible por otros usuarios; validación TLS del servidor de origen desactivada; CA compartida entre instalaciones.
- Un panic alcanzable desde datos de red: `unwrap`, `expect`, indexado o aritmética sobre entrada del cliente o del origen.
- Algo que no compila o no funciona en `x86_64-pc-windows-msvc`, incluidas dependencias que exijan NASM o CMake, o que activen `aws-lc-rs`.

Todo lo demás es como máximo un comentario menor (Nit).

## Evidencia

Cada hallazgo cita `archivo:línea` y describe la entrada o el estado que provoca el fallo. Si no se puede señalar la línea, no se publica.

## Qué omitir

- Lo que ya valida CI: formato, lints de clippy, errores de compilación y tests que fallan.
- `Cargo.lock`, salvo que entre una dependencia que caiga en los bloqueantes.
- `unwrap` y `expect` en tests.

Como máximo 5 comentarios menores por revisión; si hay más, quedarse con los de mayor impacto.
