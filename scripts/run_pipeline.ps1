$ErrorActionPreference = "Stop"

# Dot-source the existing bootstrap so its environment variables remain active
# for every Python process launched by this script.
$ActivateScript = Join-Path $PSScriptRoot "activate_env.ps1"
if (-not (Test-Path -LiteralPath $ActivateScript -PathType Leaf)) {
    throw "Environment activation script is missing: $ActivateScript"
}

. $ActivateScript

# Force Python to use UTF-8 for Chinese log output in PowerShell and PyCharm.
$env:PYTHONUTF8 = "1"

$ProjectRoot = $env:HIVE_SPARK_PROJECT_ROOT
if (-not $ProjectRoot -or -not (Test-Path -LiteralPath $ProjectRoot -PathType Container)) {
    throw "HIVE_SPARK_PROJECT_ROOT does not point to a valid directory: $ProjectRoot"
}

$PythonExe = $env:PYSPARK_PYTHON
if (-not $PythonExe -or -not (Test-Path -LiteralPath $PythonExe -PathType Leaf)) {
    $PythonExe = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
}
if (-not (Test-Path -LiteralPath $PythonExe -PathType Leaf)) {
    throw "Project Python executable is missing: $PythonExe"
}

$RawDataPath = Join-Path $ProjectRoot "data\raw\databricks-dolly-15k\databricks-dolly-15k.jsonl"
if (-not (Test-Path -LiteralPath $RawDataPath -PathType Leaf)) {
    throw "Raw Dolly JSONL file is missing: $RawDataPath"
}

$Steps = @(
    "src\step03_load_ods.py",
    "src\step04_profile_ods.py",
    "src\step05_clean_dwd.py",
    "src\step06_score_quality.py",
    "src\step07_build_dws.py",
    "src\step08_export_ads.py"
)

$OriginalLocation = Get-Location
try {
    # Spark and Hadoop use the ASCII junction supplied by activate_env.ps1.
    Set-Location -LiteralPath $ProjectRoot

    foreach ($RelativeStep in $Steps) {
        $StepPath = Join-Path $ProjectRoot $RelativeStep
        if (-not (Test-Path -LiteralPath $StepPath -PathType Leaf)) {
            throw "Pipeline step is missing: $StepPath"
        }

        Write-Host ""
        Write-Host "========== Running $RelativeStep ==========" -ForegroundColor Cyan
        & $PythonExe $StepPath
        $StepExitCode = $LASTEXITCODE

        if ($StepExitCode -ne 0) {
            throw "Pipeline step failed with exit code ${StepExitCode}: $RelativeStep"
        }
    }
}
finally {
    Set-Location -LiteralPath $OriginalLocation
}

$ReportsPath = Join-Path $ProjectRoot "reports"
Write-Host ""
Write-Host "Pipeline completed successfully." -ForegroundColor Green
Write-Host "Reports: $ReportsPath" -ForegroundColor Green
