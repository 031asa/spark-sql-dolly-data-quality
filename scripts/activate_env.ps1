$ErrorActionPreference = "Stop"

$SourceProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$ProjectRoot = $SourceProjectRoot

# Spark launchers on Windows are more reliable with an ASCII-only path. If the
# repository path contains non-ASCII characters, setup_env.ps1 creates this
# sibling junction and the runtime uses it without duplicating project files.
if ($SourceProjectRoot -match "[^\x00-\x7F]") {
    $AsciiProjectRoot = Join-Path `
        (Split-Path -Parent $SourceProjectRoot) `
        "hive_spark_project"
    if (-not (Test-Path -LiteralPath $AsciiProjectRoot -PathType Container)) {
        throw "ASCII project junction is missing. Run scripts\setup_env.ps1 first."
    }
    $ProjectRoot = $AsciiProjectRoot
}

$VenvRoot = Join-Path $ProjectRoot ".venv"
$PythonExe = Join-Path $VenvRoot "Scripts\python.exe"
if (-not (Test-Path -LiteralPath $PythonExe -PathType Leaf)) {
    throw "Project virtual environment is missing. Run scripts\setup_env.ps1 first."
}

$JavaCandidates = @()
$LocalJdkRoot = Join-Path $ProjectRoot ".runtime\jdk17"
if (Test-Path -LiteralPath $LocalJdkRoot -PathType Container) {
    $LocalJdkJava = Get-ChildItem `
        -LiteralPath $LocalJdkRoot `
        -Recurse `
        -Filter "java.exe" `
        -File `
        -ErrorAction SilentlyContinue |
        Where-Object { $_.FullName -like "*\bin\java.exe" } |
        Select-Object -First 1
    if ($LocalJdkJava) {
        $JavaCandidates += Split-Path -Parent `
            (Split-Path -Parent $LocalJdkJava.FullName)
    }
}
if ($env:JAVA_HOME) {
    $JavaCandidates += $env:JAVA_HOME
}

$JavaHome = $JavaCandidates |
    Where-Object {
        (Test-Path -LiteralPath (Join-Path $_ "bin\java.exe")) -and
        (Test-Path -LiteralPath (Join-Path $_ "bin\javac.exe"))
    } |
    Select-Object -First 1

if (-not $JavaHome) {
    throw "JDK 17+ was not found. Set JAVA_HOME, then rerun setup_env.ps1."
}

$LocalFsJar = Join-Path `
    $ProjectRoot `
    ".runtime\jars\hadoop-bare-naked-local-fs-0.1.0.jar"
if (-not (Test-Path -LiteralPath $LocalFsJar -PathType Leaf)) {
    throw "Windows local filesystem compatibility JAR is missing. Run scripts\setup_env.ps1."
}

$env:VIRTUAL_ENV = $VenvRoot
$env:HIVE_SPARK_PROJECT_ROOT = $ProjectRoot
$env:JAVA_HOME = $JavaHome
$env:SPARK_HOME = Join-Path $VenvRoot "Lib\site-packages\pyspark"
$env:PYSPARK_PYTHON = $PythonExe
$env:PYSPARK_DRIVER_PYTHON = $PythonExe
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:PYSPARK_SUBMIT_ARGS = `
    "--driver-class-path `"$LocalFsJar`" pyspark-shell"
$env:PATH = `
    "$(Join-Path $VenvRoot 'Scripts');$(Join-Path $JavaHome 'bin');$env:PATH"

Write-Host "Environment activated:" -ForegroundColor Green
Write-Host "  Project:   $ProjectRoot"
Write-Host "  Python:    $PythonExe"
Write-Host "  JAVA_HOME: $JavaHome"
Write-Host "  SPARK_HOME: $env:SPARK_HOME"
