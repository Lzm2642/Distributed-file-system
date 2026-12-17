param(
    [string]$PythonExe = "python"
)

# D5/D6 manual walkthrough against a running cluster.
# Start the cluster first:  scripts\start_all.ps1
# Then run:                 scripts\demo_d5_d6.ps1
# Operation log is written to logs\ops-demo.log

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $root

function Invoke-Dfs {
    param([string[]]$DfsArgs)
    & $PythonExe -m src.client.cli @DfsArgs --name demo
    if ($LASTEXITCODE -ne 0) { throw ("dfs command failed: " + ($DfsArgs -join " ")) }
}

Write-Host "== mkdir /demo =="
Invoke-Dfs @("mkdir", "/demo")

Write-Host "== write /demo/hello.txt =="
Invoke-Dfs @("write", "/demo/hello.txt", "--text", "hello distributed file system")

Write-Host "== read /demo/hello.txt =="
Invoke-Dfs @("read", "/demo/hello.txt")
Write-Host ""

Write-Host "== ls /demo =="
Invoke-Dfs @("ls", "/demo")

Write-Host "== stat /demo/hello.txt =="
Invoke-Dfs @("stat", "/demo/hello.txt")

Write-Host "== mkdir + touch + rm nested entries =="
Invoke-Dfs @("mkdir", "/demo/sub")
Invoke-Dfs @("touch", "/demo/sub/empty.txt")
Invoke-Dfs @("ls", "/demo")
Invoke-Dfs @("rm", "/demo/sub/empty.txt")
Invoke-Dfs @("rm", "/demo/sub")

Write-Host "== cleanup =="
Invoke-Dfs @("rm", "/demo/hello.txt")
Invoke-Dfs @("rm", "/demo")

Write-Host "== operation log (logs\ops-demo.log) =="
Get-Content -LiteralPath (Join-Path $root "logs\ops-demo.log")
