param(
    [string]$PythonExe = "python"
)

# Start the five D1 processes: MDS, two data nodes and two client services.
# PIDs are written to run/pids.json so stop_all.ps1 can shut everything down.

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $root

New-Item -ItemType Directory -Force -Path (Join-Path $root "run"), (Join-Path $root "logs") | Out-Null
$pidFile = Join-Path $root "run\pids.json"

$services = @(
    @{ Name = "mds";     Args = @("-m", "src.mds.server",   "--host", "127.0.0.1", "--port", "8000") },
    @{ Name = "dn1";     Args = @("-m", "src.dn.server",    "--dn-id", "dn1", "--host", "127.0.0.1", "--port", "8001", "--mds-host", "127.0.0.1", "--mds-port", "8000") },
    @{ Name = "dn2";     Args = @("-m", "src.dn.server",    "--dn-id", "dn2", "--host", "127.0.0.1", "--port", "8002", "--mds-host", "127.0.0.1", "--mds-port", "8000") },
    @{ Name = "client1"; Args = @("-m", "src.client.cli",   "serve", "--name", "client1", "--host", "127.0.0.1", "--port", "8011") },
    @{ Name = "client2"; Args = @("-m", "src.client.cli",   "serve", "--name", "client2", "--host", "127.0.0.1", "--port", "8012") }
)

$entries = @()
foreach ($svc in $services) {
    $stdout = Join-Path $root ("logs\" + $svc.Name + ".stdout.log")
    $stderr = Join-Path $root ("logs\" + $svc.Name + ".stderr.log")
    $proc = Start-Process -FilePath $PythonExe -ArgumentList $svc.Args -WorkingDirectory $root `
        -PassThru -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr
    $entries += [pscustomobject]@{ name = $svc.Name; pid = $proc.Id; started = (Get-Date).ToString("o") }
    Write-Host ("started {0,-8} pid={1}" -f $svc.Name, $proc.Id)
}

$entries | ConvertTo-Json | Set-Content -LiteralPath $pidFile -Encoding UTF8
Write-Host ("pid file: " + $pidFile)

Start-Sleep -Seconds 2
Write-Host "health check:"
& $PythonExe -m src.client.cli ping all
if ($LASTEXITCODE -ne 0) {
    Write-Host "health check FAILED - see logs under $root\logs"
    exit 1
}
