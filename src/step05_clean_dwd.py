from project_runtime import PROJECT_ROOT, build_spark_session
from pyspark.sql import Window
from pyspark.sql import functions as F


ODS_INPUT_PATH = PROJECT_ROOT / "data" / "ods" / "dolly_raw"
DWD_OUTPUT_PATH = PROJECT_ROOT / "data" / "dwd" / "dolly_clean"

VALID_CATEGORIES = [
    "open_qa",
    "general_qa",
    "classification",
    "closed_qa",
    "brainstorming",
    "information_extraction",
    "summarization",
    "creative_writing",
]

# 保留换行符和制表符，删除其他不可见 ASCII 控制字符。
UNWANTED_CONTROL_CHARS = r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]"


def normalize_text(column_name: str):
    """统一换行、清除控制字符并删除首尾空格。"""
    value = F.coalesce(F.col(column_name), F.lit(""))
    value = F.regexp_replace(value, r"\r\n?", "\n")
    value = F.regexp_replace(value, UNWANTED_CONTROL_CHARS, "")
    return F.trim(value)


spark = build_spark_session("step05-clean-dwd")


try:
    print("\n========== 1. 读取 ODS ==========")
    ods_df = spark.read.parquet(str(ODS_INPUT_PATH))
    ods_count = ods_df.count()
    print(f"ODS 行数：{ods_count}")

    print("\n========== 2. 文本标准化 ==========")
    normalized_df = ods_df.select(
        normalize_text("instruction").alias("instruction"),
        normalize_text("context").alias("context"),
        normalize_text("response").alias("response"),
        F.lower(normalize_text("category")).alias("category"),
    ).cache()

    missing_required_condition = (
        (F.col("instruction") == "")
        | (F.col("response") == "")
        | (F.col("category") == "")
    )
    invalid_category_condition = (
        (F.col("category") != "")
        & (~F.col("category").isin(VALID_CATEGORIES))
    )

    missing_required_count = normalized_df.filter(
        missing_required_condition
    ).count()
    invalid_category_count = normalized_df.filter(
        invalid_category_condition
    ).count()

    print(f"缺少必填字段的行数：{missing_required_count}")
    print(f"非法类别行数：{invalid_category_count}")

    print("\n========== 3. 合法性过滤 ==========")
    valid_df = normalized_df.filter(
        (~missing_required_condition)
        & F.col("category").isin(VALID_CATEGORIES)
    )
    valid_count = valid_df.count()
    print(f"过滤后、去重前行数：{valid_count}")

    print("\n========== 4. 生成 SHA-256 记录指纹 ==========")
    hash_payload = F.to_json(
        F.struct(
            F.col("instruction"),
            F.col("context"),
            F.col("response"),
            F.col("category"),
        )
    )
    hashed_df = valid_df.withColumn(
        "record_id",
        F.sha2(hash_payload, 256),
    )

    print("\n========== 5. 精确去重 ==========")
    duplicate_window = Window.partitionBy("record_id")
    rank_window = duplicate_window.orderBy(
        "instruction",
        "context",
        "response",
        "category",
    )

    ranked_df = (
        hashed_df
        .withColumn(
            "duplicate_count",
            F.count(F.lit(1)).over(duplicate_window),
        )
        .withColumn(
            "duplicate_rank",
            F.row_number().over(rank_window),
        )
    )

    dwd_df = (
        ranked_df
        .filter(F.col("duplicate_rank") == 1)
        .select(
            "record_id",
            "instruction",
            "context",
            "response",
            "category",
            "duplicate_count",
            "duplicate_rank",
        )
    )

    dwd_count = dwd_df.count()
    duplicate_rows_removed = valid_count - dwd_count
    print(f"去重后行数：{dwd_count}")
    print(f"删除的重复行数：{duplicate_rows_removed}")

    print("\n========== 6. 写入 DWD Parquet ==========")
    (
        dwd_df
        .write
        .mode("overwrite")
        .parquet(str(DWD_OUTPUT_PATH))
    )
    print(f"DWD 保存位置：{DWD_OUTPUT_PATH}")

    print("\n========== 7. 回读并用 SQL 验收 ==========")
    dwd_check_df = spark.read.parquet(str(DWD_OUTPUT_PATH))
    dwd_check_df.createOrReplaceTempView("dwd_dolly_clean")

    spark.sql(f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT record_id) AS unique_record_ids,
            SUM(CASE
                    WHEN instruction IS NULL OR TRIM(instruction) = '' THEN 1
                    ELSE 0
                END) AS empty_instruction,
            SUM(CASE
                    WHEN response IS NULL OR TRIM(response) = '' THEN 1
                    ELSE 0
                END) AS empty_response,
            SUM(CASE
                    WHEN category NOT IN (
                        {", ".join(repr(value) for value in VALID_CATEGORIES)}
                    ) THEN 1
                    ELSE 0
                END) AS invalid_category,
            MAX(duplicate_count) AS max_duplicate_count
        FROM dwd_dolly_clean
    """).show(truncate=False)

    print("\n========== 8. 查看 DWD 样例 ==========")
    spark.sql("""
        SELECT
            record_id,
            category,
            duplicate_count,
            instruction
        FROM dwd_dolly_clean
        ORDER BY duplicate_count DESC, category
        LIMIT 5
    """).show(truncate=80)

    normalized_df.unpersist()

finally:
    spark.stop()
