from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path


def _project_root() -> Path:
    configured_root = os.environ.get("HIVE_SPARK_PROJECT_ROOT")
    if configured_root:
        return Path(configured_root).expanduser()
    return Path(__file__).resolve().parents[1]


PROJECT_ROOT = _project_root()
LOCAL_FS_JAR = (
    PROJECT_ROOT
    / ".runtime"
    / "jars"
    / "hadoop-bare-naked-local-fs-0.1.0.jar"
)


def _discover_java_home() -> Path | None:
    configured_home = os.environ.get("JAVA_HOME")
    if configured_home:
        candidate = Path(configured_home)
        if (candidate / "bin" / "java.exe").exists() or (
            candidate / "bin" / "java"
        ).exists():
            return candidate

    local_jdks = sorted((PROJECT_ROOT / ".runtime" / "jdk17").glob("*/bin/java.exe"))
    if local_jdks:
        return local_jdks[0].parent.parent

    java_executable = shutil.which("java")
    if java_executable:
        return Path(java_executable).resolve().parent.parent
    return None


def configure_process_environment() -> None:
    """Configure Spark-related environment variables for the current process."""
    os.environ.setdefault("HIVE_SPARK_PROJECT_ROOT", str(PROJECT_ROOT))
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    java_home = _discover_java_home()
    if java_home:
        os.environ.setdefault("JAVA_HOME", str(java_home))

    if os.name == "nt":
        if not LOCAL_FS_JAR.is_file():
            raise FileNotFoundError(
                "Windows local filesystem compatibility JAR is missing: "
                f"{LOCAL_FS_JAR}. Run scripts/setup_env.ps1 first."
            )
        os.environ.setdefault(
            "PYSPARK_SUBMIT_ARGS",
            f'--driver-class-path "{LOCAL_FS_JAR}" pyspark-shell',
        )


configure_process_environment()


def build_spark_session(app_name: str, master: str = "local[2]"):
    """Create the consistently configured local SparkSession used by all stages."""
    from pyspark.sql import SparkSession

    warehouse_uri = (PROJECT_ROOT / ".spark" / "warehouse").as_uri()
    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.warehouse.dir", warehouse_uri)
        .config("spark.ui.enabled", "false")
    )
    if os.name == "nt" and LOCAL_FS_JAR.is_file():
        builder = builder.config("spark.driver.extraClassPath", str(LOCAL_FS_JAR))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if os.name == "nt" and LOCAL_FS_JAR.is_file():
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        hadoop_conf.set(
            "fs.file.impl",
            "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem",
        )
        spark._jvm.org.apache.hadoop.fs.FileSystem.closeAll()

    return spark
