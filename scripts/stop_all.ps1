# Stop every process recorded in run/pids.json.

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$pidFile = Join-Path $root "run\pids.json"

if (-not (Test-Path -LiteralPath $pidFile)) {
    Write-Host "no pid file found: $pidFile"
    exit 0
}

$entries = Get-Content -LiteralPath $pidFile -Raw | ConvertFrom-Json
foreach ($entry in $entries) {
    $proc = Get-Process -Id $entry.pid -ErrorAction SilentlyContinue
    if ($proc) {
        Stop-Process -Id $entry.pid -Force
        Write-Host ("stopped {0,-8} pid={1}" -f $entry.name, $entry.pid)
    }
    else {
        Write-Host ("already gone {0,-8} pid={1}" -f $entry.name, $entry.pid)
    }
}

Remove-Item -LiteralPath $pidFile -Force
Write-Host "all processes stopped"
