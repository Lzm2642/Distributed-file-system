param(
    [string]$PythonExe = "python"
)

# Run the whole automated test suite from the project root.

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $root

& $PythonExe -m unittest discover -s tests -t . -v
exit $LASTEXITCODE
