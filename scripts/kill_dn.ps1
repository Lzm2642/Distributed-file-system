param(
    [ValidateSet("dn1", "dn2")]
    [string]$Name = "dn1",
    [string]$PidFile = ""
)

# Fault injection helper: kill one running data node started by start_all.ps1.
# The MDS heartbeat monitor marks the node dead after
# DFS_HEARTBEAT_MISSES x DFS_HEARTBEAT_INTERVAL (default 3 x 1s).
# Output is printed for screenshots; the pid entry stays in run\pids.json so
# stop_all.ps1 can still clean the rest of the cluster.

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
if (-not $PidFile) {
    $PidFile = Join-Path $root "run\pids.json"
}
if (-not (Test-Path -LiteralPath $PidFile)) {
    Write-Host "pid file not found: $PidFile (run scripts\start_all.ps1 first)"
    exit 1
}

$entries = Get-Content -LiteralPath $PidFile -Raw | ConvertFrom-Json
$target = @($entries) | Where-Object { $_.name -eq $Name } | Select-Object -First 1
if (-not $target) {
    Write-Host ("no process named {0} in {1}" -f $Name, $PidFile)
    exit 1
}

$proc = Get-Process -Id $target.pid -ErrorAction SilentlyContinue
if ($proc) {
    Stop-Process -Id $target.pid -Force
    Write-Host ("killed {0} pid={1} at {2}" -f $Name, $target.pid, (Get-Date).ToString("o"))
}
else {
    Write-Host ("{0} pid={1} is already gone" -f $Name, $target.pid)
}

$port = if ($Name -eq "dn1") { 8001 } else { 8002 }
Write-Host ("restart manually with: python -m src.dn.server --dn-id {0} --port {1}" -f $Name, $port)
Write-Host "expected MDS transition: alive -> dead after 3 missed heartbeats; on restart the DN reports chunks and repairs pending replicas"
