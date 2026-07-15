# Runtime and Environment

## Supported baseline

- Python 3.11+
- JDK 17+
- PySpark 4.1
- Windows 10/11, Linux, or macOS

Python dependencies are pinned in `requirements.txt`. Spark is provided by the `pyspark` package and runs in local mode by default.

## Windows setup

Run the repository bootstrap from PowerShell:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\scripts\setup_env.ps1"
```

The script performs three operations:

1. creates `.venv` and installs pinned Python dependencies;
2. downloads `hadoop-bare-naked-local-fs-0.1.0.jar` from Maven Central;
3. creates an ASCII-only sibling junction when the repository path contains non-ASCII characters.

The junction points to the same files and does not duplicate the repository. Cloning directly to an ASCII-only path avoids the junction requirement.

Activate the configured runtime:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
. .\scripts\activate_env.ps1
```

The activation script sets process-scoped values for `HIVE_SPARK_PROJECT_ROOT`, `JAVA_HOME`, `SPARK_HOME`, `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, `SPARK_LOCAL_IP`, and `PYSPARK_SUBMIT_ARGS`. It does not modify permanent user or system environment variables.

Validate Spark SQL and Parquet read/write support:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\scripts\check_env.ps1"
```

## Linux and macOS setup

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export JAVA_HOME=/path/to/jdk-17
python scripts/check_env.py
```

The Windows compatibility JAR is not required outside Windows.

## PyCharm

Select the repository interpreter:

```text
<repository>\.venv\Scripts\python.exe
```

Run pipeline modules with the repository root as the working directory. Direct execution is supported because `src/project_runtime.py` resolves the project root from the module location. `HIVE_SPARK_PROJECT_ROOT` remains available as an explicit override.

## Runtime configuration

`src/project_runtime.py` is the single SparkSession factory. It standardizes:

- local master and application names;
- shuffle partition count;
- warehouse directory;
- Spark UI behavior;
- Windows local filesystem compatibility.

Centralizing this configuration prevents stage-specific Spark differences and keeps environment behavior consistent across the pipeline and environment checks.

## Common failures

### Java gateway exits before sending its port

Confirm that `JAVA_HOME` points to a complete JDK 17 installation and that both `java` and `javac` exist under `JAVA_HOME/bin`.

### Windows local filesystem compatibility JAR is missing

Rerun `scripts/setup_env.ps1`. The expected file is:

```text
.runtime/jars/hadoop-bare-naked-local-fs-0.1.0.jar
```

### Raw dataset is missing

Run:

```powershell
python .\scripts\download_data.py
```

The downloader validates the four required fields and the expected 15,011 non-empty records before accepting the file.

### Parquet appears unreadable in a text editor

Parquet is a compressed binary columnar format. Read it through Spark, PyArrow, pandas, DuckDB, or another Parquet-capable engine.
