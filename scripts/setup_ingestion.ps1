param(
    [string]$PythonExe,
    [string]$JdkHome = $env:JAVA_HOME,
    [switch]$LocalOnly
)
$ErrorActionPreference = 'Stop'
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $ProjectRoot

# Accept a normal Python 3.13 installation or a user-supplied portable interpreter.
if (-not $PythonExe) {
    $PythonExe = & py -3.13 -c 'import sys; print(sys.executable)'
    if ($LASTEXITCODE -ne 0) { throw 'Install Python 3.13, or supply -PythonExe C:\path\python.exe.' }
}
& $PythonExe -c 'import sys; assert sys.version_info[:2] == (3, 13), sys.version'
if ($LASTEXITCODE -ne 0) { throw 'Python 3.13 is required.' }
if ($JdkHome) {
    $env:JAVA_HOME = (Resolve-Path -LiteralPath $JdkHome).Path
    $env:PATH = (Join-Path $env:JAVA_HOME 'bin') + [IO.Path]::PathSeparator + $env:PATH
}
if (-not $LocalOnly) {
    $JavaVersion = & java -version 2>&1 | Out-String
    if ($JavaVersion -notmatch 'version "17\.') { throw 'Set JAVA_HOME to JDK 17, or pass -JdkHome.' }
    & docker info --format '{{.ServerVersion}}'
    if ($LASTEXITCODE -ne 0) { throw 'Start Docker Desktop with Linux containers.' }
    & docker compose version
    if ($LASTEXITCODE -ne 0) { throw 'Docker Compose v2 is required.' }
}
$VenvDirectory = Join-Path $ProjectRoot '.venv'
if (Test-Path -LiteralPath $VenvDirectory) {
    # Never put Python 3.13 over a 3.10 environment: pip can retain incompatible wheels.
    $ExistingPython = Join-Path $VenvDirectory 'Scripts\python.exe'
    $Reusable = $false
    if (Test-Path -LiteralPath $ExistingPython) {
        & $ExistingPython -c 'import sys; assert sys.version_info[:2] == (3, 13); import duckdb, pyarrow, shapely, pyproj' 2>$null
        $Reusable = $LASTEXITCODE -eq 0
    }
    if (-not $Reusable) {
        $BackupDirectory = Join-Path $ProjectRoot ('output\venv-before-setup-' + [Guid]::NewGuid().ToString('N'))
        $WorkspacePrefix = [IO.Path]::GetFullPath($ProjectRoot).TrimEnd('\') + '\'
        foreach ($TaskPath in @($VenvDirectory, $BackupDirectory)) {
            if (-not [IO.Path]::GetFullPath($TaskPath).StartsWith($WorkspacePrefix, [StringComparison]::OrdinalIgnoreCase)) {
                throw 'Environment backup path is outside the project.'
            }
        }
        New-Item -ItemType Directory -Path (Split-Path -Parent $BackupDirectory) -Force | Out-Null
        Move-Item -LiteralPath $VenvDirectory -Destination $BackupDirectory
        Write-Host "Saved incompatible environment at $BackupDirectory"
    }
}
if (-not (Test-Path -LiteralPath $VenvDirectory)) {
    & $PythonExe -m venv $VenvDirectory
    if ($LASTEXITCODE -ne 0) { throw 'Could not create .venv.' }
}
& .\.venv\Scripts\python.exe -m pip install -r requirements-ingestion.txt
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed.' }
& .\.venv\Scripts\python.exe -c 'import duckdb, pyarrow, kafka, yaml, requests, shapely, shapefile, pyproj, zoneinfo; zoneinfo.ZoneInfo("America/New_York")'
if ($LASTEXITCODE -ne 0) { throw 'Dependency import check failed.' }
Write-Host 'Ready. Run: .\.venv\Scripts\python.exe tests/e2e_ingestion.py'
if ($LocalOnly) { Write-Host 'Append --local for contract doubles. This does not verify real HDFS/Kafka.' }
