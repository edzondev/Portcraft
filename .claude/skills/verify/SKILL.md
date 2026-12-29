---
name: verify
description: Levanta Portcraft en local y comprueba que la app y el proxy funcionan de verdad en Windows. Usar tras cambiar código de los crates, además de scripts/check.ps1.
---

# Verificar Portcraft en local

Ejecuta los pasos en PowerShell desde la raíz del repositorio e informa de la salida real de cada uno. Si no puedes ejecutar alguno, dilo en lugar de darlo por bueno.

## 1. Checks

```powershell
pwsh scripts/check.ps1
```

## 2. Proxy

```powershell
cargo test -p proxy-core --test acceptance_http_forward -- --include-ignored
```

`fixtures_work_without_proxy` debe pasar siempre: si falla, el problema está en el entorno o en los auxiliares del test. Mientras el hito 1 no esté implementado, `forwards_http_request_and_shuts_down_cleanly` falla con «proxy-core todavía no implementa el reenvío HTTP»; cualquier otro fallo es un error real.

Todavía no hay ningún ejecutable que exponga el proxy. Cuando lo haya, propón al usuario añadir aquí la petición con `curl.exe -x http://127.0.0.1:<puerto>` contra un servidor local.

## 3. Aplicación

Abre la app, espera a la ventana, la cierra como lo haría el usuario y comprueba que el proxy del sistema queda como estaba.

```powershell
$key = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Internet Settings'
$read = { "$(Get-ItemProperty $key | Select-Object ProxyEnable, ProxyServer, AutoConfigURL)" }
$before = & $read
cargo build -p ui-gpui -p watchdog
$app = Start-Process target\debug\ui-gpui.exe -PassThru
$null = $app.Handle   # sin esto, ExitCode queda vacío
for ($i = 0; $i -lt 50 -and -not $app.MainWindowTitle -and -not $app.HasExited; $i++) { Start-Sleep -Milliseconds 200; $app.Refresh() }
"ventana='$($app.MainWindowTitle)' responde=$($app.Responding)"
$null = $app.CloseMainWindow()
"terminó=$($app.WaitForExit(5000)) código=$($app.ExitCode)"
"proxy intacto=$($before -eq (& $read))"
```

Se espera `ventana='Portcraft' responde=True`, `terminó=True código=0` y `proxy intacto=True`. Si la app no termina, ciérrala con `Stop-Process -Id $app.Id`, no por nombre: el usuario puede tener otra abierta.

La app de escritorio de Claude puede mostrar una copia privada de HKCU a los procesos que lanza. Cuando Portcraft ya escriba la configuración de WinINet, repite este paso en una terminal normal antes de darlo por verificado.
