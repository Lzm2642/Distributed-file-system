param(
    [string]$PythonExe = "python"
)

# One-click full fault/recovery matrix T1-T9 (D16).
# Pins the fault-injection seed and hash seed so repeated runs are reproducible.

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $root

if (-not $env:RPC_FAULT_SEED) { $env:RPC_FAULT_SEED = "42" }
if (-not $env:PYTHONHASHSEED) { $env:PYTHONHASHSEED = "42" }

$tests = @(
    @{ Id = "T1"; Target = "tests.test_t1_concurrent_read" },
    @{ Id = "T2"; Target = "tests.test_t2_concurrent_write" },
    @{ Id = "T3"; Target = "tests.test_t3_dn_failover_read" },
    @{ Id = "T4"; Target = "tests.test_t4_dn_restart_repair" },
    @{ Id = "T5"; Target = "tests.test_t5_client_restart_cache" },
    @{ Id = "T6"; Target = "tests.test_cache.ClientCacheTest.test_write_push_invalidation_evicts_reader_memory_and_disk" },
    @{ Id = "T7"; Target = "tests.test_leases.LeaseRPCTest.test_renew_extends_deadline_and_expiry_frees_the_file" },
    @{ Id = "T8"; Target = "tests.test_mds_rpc.MetadataServerRPCTest.test_metadata_survives_restart_without_checkpoint" },
    @{ Id = "T8"; Target = "tests.test_d15_recovery.RecoveryLoopTest.test_mds_restart_restores_leases_and_pending_replica_table" },
    @{ Id = "T9"; Target = "tests.test_d15_recovery.RecoveryLoopTest.test_read_reports_corrupt_replica_and_mds_rebuilds_from_healthy_copy" },
    @{ Id = "T9"; Target = "tests.test_d15_recovery.RecoveryLoopTest.test_scrub_repairs_missing_and_checksum_mismatched_replicas" },
    @{ Id = "T9"; Target = "tests.test_d15_recovery.RecoveryLoopTest.test_dn_restart_report_repairs_checksum_mismatched_replica" }
)

$failed = 0
foreach ($test in $tests) {
    Write-Host ("=== {0}: {1} ===" -f $test.Id, $test.Target)
    & $PythonExe -m unittest -v $test.Target
    if ($LASTEXITCODE -ne 0) {
        Write-Host ("{0} FAILED" -f $test.Id)
        $failed = 1
    }
}

if ($failed -ne 0) {
    Write-Host "T1-T9 MATRIX: FAILED (seed=$env:RPC_FAULT_SEED)"
    exit 1
}
Write-Host "T1-T9 MATRIX: ALL PASSED (seed=$env:RPC_FAULT_SEED)"
