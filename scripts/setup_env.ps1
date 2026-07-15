$ErrorActionPreference = "Stop"

$SourceProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$ProjectRoot = $SourceProjectRoot

if ($SourceProjectRoot -match "[^\x00-\x7F]") {
    $AsciiProjectRoot = Join-Path `
        (Split-Path -Parent $SourceProjectRoot) `
        "hive_spark_project"
    if (-not (Test-Path -LiteralPath $AsciiProjectRoot)) {
        New-Item `
            -ItemType Junction `
            -Path $AsciiProjectRoot `
            -Target $SourceProjectRoot | Out-Null
    }
    $ProjectRoot = $AsciiProjectRoot
}

$PythonCommand = Get-Command python -ErrorAction SilentlyContinue
if (-not $PythonCommand) {
    throw "Python 3.11+ was not found on PATH."
}

$VenvRoot = Join-Path $ProjectRoot ".venv"
if (-not (Test-Path -LiteralPath $VenvRoot -PathType Container)) {
    & $PythonCommand.Source -m venv $VenvRoot
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create the virtual environment."
    }
}

$PythonExe = Join-Path $VenvRoot "Scripts\python.exe"
& $PythonExe -m pip install --upgrade pip
& $PythonExe -m pip install -r (Join-Path $ProjectRoot "requirements.txt")
if ($LASTEXITCODE -ne 0) {
    throw "Dependency installation failed."
}

$JarDirectory = Join-Path $ProjectRoot ".runtime\jars"
$JarPath = Join-Path `
    $JarDirectory `
    "hadoop-bare-naked-local-fs-0.1.0.jar"
if (-not (Test-Path -LiteralPath $JarPath -PathType Leaf)) {
    New-Item -ItemType Directory -Force -Path $JarDirectory | Out-Null
    $JarUri = `
        "https://repo1.maven.org/maven2/com/globalmentor/" + `
        "hadoop-bare-naked-local-fs/0.1.0/" + `
        "hadoop-bare-naked-local-fs-0.1.0.jar"
    Invoke-WebRequest -Uri $JarUri -OutFile $JarPath
}

Write-Host "Environment setup completed." -ForegroundColor Green
Write-Host "Run: . .\scripts\activate_env.ps1"
