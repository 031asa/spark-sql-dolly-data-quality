import sys
from pathlib import Path


# Windows PowerShell 可能默认使用 GBK，统一为 UTF-8 避免中文日志乱码。
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")


import pandas as pd
from project_runtime import PROJECT_ROOT, build_spark_session
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


DWD_SCORED_PATH = PROJECT_ROOT / "data" / "dwd" / "dolly_scored"
DWS_ROOT = PROJECT_ROOT / "data" / "dws"
CATEGORY_INPUT_PATH = DWS_ROOT / "category_quality_summary"
GRADE_INPUT_PATH = DWS_ROOT / "quality_grade_summary"
FLAG_INPUT_PATH = DWS_ROOT / "quality_flag_summary"
REPORTS_ROOT = PROJECT_ROOT / "reports"

CATEGORY_REPORT_PATH = REPORTS_ROOT / "category_quality_report.csv"
GRADE_REPORT_PATH = REPORTS_ROOT / "quality_grade_report.csv"
FLAG_REPORT_PATH = REPORTS_ROOT / "quality_flag_report.csv"
LOW_QUALITY_REPORT_PATH = REPORTS_ROOT / "low_quality_samples.csv"


def export_csv(dataframe: DataFrame, output_path: Path) -> int:
    """将小型 ADS 报表写成 WPS/Excel 可直接打开的 CSV。"""
    pandas_df = dataframe.toPandas()
    pandas_df.to_csv(
        output_path,
        index=False,
        encoding="utf-8-sig",
        lineterminator="\n",
    )
    return len(pandas_df)


spark = build_spark_session("step08-export-ads")


try:
    REPORTS_ROOT.mkdir(parents=True, exist_ok=True)

    print("\n========== 1. 读取 DWS 汇总 ==========")
    category_df = (
        spark.read.parquet(str(CATEGORY_INPUT_PATH))
        .orderBy(F.desc("row_count"), F.asc("category"))
    )
    grade_df = (
        spark.read.parquet(str(GRADE_INPUT_PATH))
        .orderBy("quality_grade")
    )
    flag_df = (
        spark.read.parquet(str(FLAG_INPUT_PATH))
        .orderBy(F.desc("affected_rows"), F.asc("flag"))
    )

    print("\n========== 2. 生成低质量人工复核清单 ==========")
    scored_df = spark.read.parquet(str(DWD_SCORED_PATH))
    review_df = (
        scored_df
        .filter(F.col("quality_grade").isin("B", "C", "D"))
        .withColumn(
            "quality_flags_text",
            F.concat_ws(" | ", F.col("quality_flags")),
        )
        .select(
            "record_id",
            "category",
            "quality_score",
            "quality_grade",
            "quality_flags_text",
            "duplicate_count",
            "instruction_length",
            "context_length",
            "response_length",
            "instruction",
            "context",
            "response",
        )
        .orderBy(
            F.asc("quality_score"),
            F.asc("category"),
            F.asc("record_id"),
        )
    )

    print("\n========== 3. 导出 UTF-8 BOM CSV ==========")
    exported_rows = {
        CATEGORY_REPORT_PATH.name: export_csv(
            category_df,
            CATEGORY_REPORT_PATH,
        ),
        GRADE_REPORT_PATH.name: export_csv(
            grade_df,
            GRADE_REPORT_PATH,
        ),
        FLAG_REPORT_PATH.name: export_csv(
            flag_df,
            FLAG_REPORT_PATH,
        ),
        LOW_QUALITY_REPORT_PATH.name: export_csv(
            review_df,
            LOW_QUALITY_REPORT_PATH,
        ),
    }

    for file_name, row_count in exported_rows.items():
        print(f"{file_name}: {row_count} 行")

    print("\n========== 4. 用 Pandas 回读 CSV 验收 ==========")
    expected_rows = {
        CATEGORY_REPORT_PATH: 8,
        GRADE_REPORT_PATH: grade_df.count(),
        FLAG_REPORT_PATH: flag_df.count(),
        LOW_QUALITY_REPORT_PATH: review_df.count(),
    }

    for report_path, expected_count in expected_rows.items():
        check_df = pd.read_csv(report_path, encoding="utf-8-sig")
        actual_count = len(check_df)
        if actual_count != expected_count:
            raise RuntimeError(
                f"{report_path.name} 回读失败："
                f"预期 {expected_count} 行，实际 {actual_count} 行。"
            )
        print(
            f"PASS  {report_path.name}: "
            f"{actual_count} 行, {len(check_df.columns)} 列"
        )

    print(f"\nADS 报表目录：{REPORTS_ROOT}")

finally:
    spark.stop()
