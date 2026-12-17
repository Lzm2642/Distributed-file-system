param(
    [string]$PythonExe = "python"
)

# One-click runner for the five D13 fault-tolerance test scripts (T1-T5).

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $root

$modules = @(
    "tests.test_t1_concurrent_read",
    "tests.test_t2_concurrent_write",
    "tests.test_t3_dn_failover_read",
    "tests.test_t4_dn_restart_repair",
    "tests.test_t5_client_restart_cache"
)

$failed = 0
foreach ($module in $modules) {
    Write-Host ("=== {0} ===" -f $module)
    & $PythonExe -m unittest -v $module
    if ($LASTEXITCODE -ne 0) {
        $failed = 1
    }
}

if ($failed -ne 0) {
    Write-Host "T1-T5: FAILED"
    exit 1
}
Write-Host "T1-T5: ALL PASSED"
