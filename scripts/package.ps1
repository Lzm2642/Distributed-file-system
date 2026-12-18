param(
    [Parameter(Mandatory = $true)]
    [string]$StudentId,
    [Parameter(Mandatory = $true)]
    [string]$Name,
    [string]$OutputDir = ""
)

# Build the submission archive "<StudentId>_<Name>.zip" containing only the
# deliverables: src, tests, scripts, docs, README.md. Runtime artefacts
# (logs/data/cache/run), .git and Python caches are excluded.

$ErrorActionPreference = "Stop"
$projectRoot = Split-Path -Parent $PSScriptRoot
if (-not $OutputDir) {
    $OutputDir = $projectRoot
} else {
    New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null
}
$safeId = $StudentId.Trim()
$safeName = $Name.Trim()
if (-not $safeId -or -not $safeName) {
    throw "StudentId and Name must not be empty"
}
$zipName = "{0}_{1}.zip" -f $safeId, $safeName
$outPath = Join-Path $OutputDir $zipName
if (Test-Path -LiteralPath $outPath) {
    Remove-Item -LiteralPath $outPath -Force
}

$stage = Join-Path ([System.IO.Path]::GetTempPath()) ("dfs-package-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $stage | Out-Null
try {
    foreach ($item in @("src", "tests", "scripts", "docs", "README.md")) {
        $source = Join-Path $projectRoot $item
        if (-not (Test-Path -LiteralPath $source)) {
            throw ("missing deliverable: " + $source)
        }
        Copy-Item -LiteralPath $source -Destination $stage -Recurse -Force
    }

    Get-ChildItem -LiteralPath $stage -Recurse -Force -Directory |
        Where-Object { $_.Name -in @("__pycache__", ".pytest_cache") } |
        Remove-Item -Recurse -Force
    Get-ChildItem -LiteralPath $stage -Recurse -Force -File |
        Where-Object { $_.Extension -in @(".pyc", ".pyo") } |
        Remove-Item -Force

    Compress-Archive -Path (Join-Path $stage "*") -DestinationPath $outPath -CompressionLevel Optimal

    Write-Host ("package created: " + $outPath)
    Write-Host ("size: {0:N0} bytes" -f (Get-Item -LiteralPath $outPath).Length)
    Write-Host "included: src, tests, scripts, docs, README.md (runtime artefacts and .git excluded)"
}
finally {
    if (Test-Path -LiteralPath $stage) {
        Remove-Item -LiteralPath $stage -Recurse -Force -ErrorAction SilentlyContinue
    }
}
