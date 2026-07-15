$ErrorActionPreference = "Stop"

. (Join-Path $PSScriptRoot "activate_env.ps1")
& $env:PYSPARK_PYTHON (Join-Path $env:HIVE_SPARK_PROJECT_ROOT "scripts\check_env.py")

if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}
