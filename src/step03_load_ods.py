from project_runtime import PROJECT_ROOT, build_spark_session

# 原始数据文件
input_path = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "databricks-dolly-15k"
    / "databricks-dolly-15k.jsonl"
)

spark = build_spark_session("step03-load-ods")

try:
    # 1. Spark 读取 JSONL
    ods_df = spark.read.json(str(input_path))

    print("\n========== 数据结构 ==========")
    ods_df.printSchema()

    # 2. 注册成临时表
    ods_df.createOrReplaceTempView("ods_dolly_raw")

    print("\n========== 总行数 ==========")
    spark.sql("""
        SELECT COUNT(*) AS total_rows
        FROM ods_dolly_raw
    """).show()

    print("\n========== 各类别数量 ==========")
    spark.sql("""
        SELECT
            category,
            COUNT(*) AS row_count
        FROM ods_dolly_raw
        GROUP BY category
        ORDER BY row_count DESC
    """).show(truncate=False)

    print("\n========== 查看前5条 ==========")
    spark.sql("""
        SELECT
            category,
            instruction,
            response
        FROM ods_dolly_raw
        LIMIT 5
    """).show(truncate=80)

    print("\n========== 写入 ODS 层 ==========")
    ods_output_path = PROJECT_ROOT / "data" / "ods" / "dolly_raw"

    (
        ods_df
        .select(
            "instruction",
            "context",
            "response",
            "category",
        )
        .write
        .mode("overwrite")
        .parquet(str(ods_output_path))
    )

    print(f"ODS保存位置：{ods_output_path}")

    print("\n========== 重新读取ODS并校验 ==========")
    ods_check_df = spark.read.parquet(str(ods_output_path))
    ods_check_df.createOrReplaceTempView("ods_dolly_raw_disk")

    spark.sql("""
        SELECT COUNT(*) AS ods_total_rows
        FROM ods_dolly_raw_disk
    """).show()

finally:
    spark.stop()
