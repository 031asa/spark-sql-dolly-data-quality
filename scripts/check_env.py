from __future__ import annotations

import os
import platform
import sys
import tempfile
from pathlib import Path

import pandas
import pyarrow
import pyspark
import pytest
import yaml


PROJECT_ROOT = Path(
    os.environ.get("HIVE_SPARK_PROJECT_ROOT", Path(__file__).resolve().parents[1])
).resolve()
SPARK_TEMP_ROOT = PROJECT_ROOT / ".spark"
SPARK_TEMP_ROOT.mkdir(exist_ok=True)
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from project_runtime import build_spark_session


def main() -> None:
    print("=== Runtime versions ===")
    print(f"Python:  {sys.version.split()[0]} ({platform.architecture()[0]})")
    print(f"PySpark: {pyspark.__version__}")
    print(f"pandas:  {pandas.__version__}")
    print(f"PyArrow: {pyarrow.__version__}")
    print(f"PyYAML:  {yaml.__version__}")
    print(f"pytest:  {pytest.__version__}")
    print(f"JAVA_HOME: {os.environ.get('JAVA_HOME', '<unset>')}")

    with tempfile.TemporaryDirectory(prefix="check_env_", dir=SPARK_TEMP_ROOT) as temp_dir:
        temp_path = Path(temp_dir)
        parquet_path = temp_path / "parquet"

        spark = build_spark_session("hive-spark-llm-env-check")

        try:
            print(f"Java:    {spark._jvm.java.lang.System.getProperty('java.version')}")
            print(f"Spark:   {spark.version}")

            spark.range(5).createOrReplaceTempView("numbers")
            total = spark.sql("SELECT SUM(id) AS total FROM numbers").first()["total"]
            if total != 10:
                raise RuntimeError(f"Spark SQL self-check failed: expected 10, got {total}")

            spark.sql(
                "SELECT id, CASE WHEN id % 2 = 0 THEN 'even' ELSE 'odd' END AS parity "
                "FROM numbers"
            ).write.mode("overwrite").parquet(str(parquet_path))
            row_count = spark.read.parquet(str(parquet_path)).count()
            if row_count != 5:
                raise RuntimeError(
                    f"Parquet self-check failed: expected 5 rows, got {row_count}"
                )

            print("Spark SQL: PASS (SUM(id) = 10)")
            print("Parquet:   PASS (write/read 5 rows)")
            print("Environment check: PASS")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
