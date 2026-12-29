# Checks de Portcraft: formato, lints y tests. CI ejecuta este mismo script.
# Se detiene en el primer fallo y sale con el código de cargo.

$ErrorActionPreference = 'Stop'

function Invoke-Cargo {
    Write-Host "==> cargo $args" -ForegroundColor Cyan
    & cargo @args
    if ($LASTEXITCODE -ne 0) {
        Write-Host "FALLO ($LASTEXITCODE): cargo $args" -ForegroundColor Red
        exit $LASTEXITCODE
    }
}

Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    Invoke-Cargo fmt --all '--' --check
    Invoke-Cargo clippy --workspace --all-targets '--' -D warnings
    Invoke-Cargo test --workspace
    Write-Host 'OK: todos los checks pasaron' -ForegroundColor Green
}
finally {
    Pop-Location
}
