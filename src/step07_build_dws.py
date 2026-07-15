from project_runtime import PROJECT_ROOT, build_spark_session


DWD_INPUT_PATH = PROJECT_ROOT / "data" / "dwd" / "dolly_scored"
DWS_ROOT = PROJECT_ROOT / "data" / "dws"
CATEGORY_OUTPUT_PATH = DWS_ROOT / "category_quality_summary"
GRADE_OUTPUT_PATH = DWS_ROOT / "quality_grade_summary"
FLAG_OUTPUT_PATH = DWS_ROOT / "quality_flag_summary"
spark = build_spark_session("step07-build-dws")


try:
    print("\n========== 1. 读取评分后 DWD ==========")
    scored_df = spark.read.parquet(str(DWD_INPUT_PATH)).cache()
    scored_df.createOrReplaceTempView("dwd_dolly_scored")
    input_count = scored_df.count()
    print(f"DWD 输入行数：{input_count}")

    print("\n========== 2. 生成类别质量汇总 ==========")
    category_summary_df = spark.sql("""
        SELECT
            category,
            COUNT(*) AS row_count,
            ROUND(
                COUNT(*) * 100.0
                / (SELECT COUNT(*) FROM dwd_dolly_scored),
                2
            ) AS dataset_percentage,
            ROUND(AVG(quality_score), 2) AS avg_quality_score,
            MIN(quality_score) AS min_quality_score,
            MAX(quality_score) AS max_quality_score,
            ROUND(AVG(instruction_length), 2) AS avg_instruction_length,
            ROUND(AVG(context_length), 2) AS avg_context_length,
            ROUND(AVG(response_length), 2) AS avg_response_length,
            SUM(CASE WHEN quality_grade = 'A' THEN 1 ELSE 0 END)
                AS grade_a_count,
            SUM(CASE WHEN quality_grade = 'B' THEN 1 ELSE 0 END)
                AS grade_b_count,
            SUM(CASE WHEN quality_grade = 'C' THEN 1 ELSE 0 END)
                AS grade_c_count,
            SUM(CASE WHEN quality_grade = 'D' THEN 1 ELSE 0 END)
                AS grade_d_count,
            SUM(CASE WHEN context_length > 0 THEN 1 ELSE 0 END)
                AS context_filled_count,
            ROUND(
                SUM(CASE WHEN context_length > 0 THEN 1 ELSE 0 END)
                * 100.0 / COUNT(*),
                2
            ) AS context_filled_percentage,
            SUM(CASE
                    WHEN ARRAY_CONTAINS(
                        quality_flags,
                        'source_duplicate'
                    ) THEN 1
                    ELSE 0
                END) AS source_duplicate_count
        FROM dwd_dolly_scored
        GROUP BY category
        ORDER BY row_count DESC
    """)
    category_summary_df.show(truncate=False)

    print("\n========== 3. 生成质量等级汇总 ==========")
    grade_summary_df = spark.sql("""
        WITH grade_counts AS (
            SELECT
                quality_grade,
                COUNT(*) AS row_count,
                ROUND(AVG(quality_score), 2) AS avg_quality_score,
                MIN(quality_score) AS min_quality_score,
                MAX(quality_score) AS max_quality_score
            FROM dwd_dolly_scored
            GROUP BY quality_grade
        ),
        total AS (
            SELECT COUNT(*) AS total_rows
            FROM dwd_dolly_scored
        )
        SELECT
            quality_grade,
            row_count,
            ROUND(row_count * 100.0 / total_rows, 2) AS percentage,
            avg_quality_score,
            min_quality_score,
            max_quality_score
        FROM grade_counts
        CROSS JOIN total
        ORDER BY quality_grade
    """)
    grade_summary_df.show(truncate=False)

    print("\n========== 4. 生成质量问题汇总 ==========")
    flag_summary_df = spark.sql("""
        WITH exploded_flags AS (
            SELECT
                record_id,
                category,
                EXPLODE(quality_flags) AS flag
            FROM dwd_dolly_scored
        ),
        flag_counts AS (
            SELECT
                flag,
                COUNT(DISTINCT record_id) AS affected_rows,
                COUNT(DISTINCT category) AS affected_categories
            FROM exploded_flags
            GROUP BY flag
        ),
        total AS (
            SELECT COUNT(*) AS total_rows
            FROM dwd_dolly_scored
        )
        SELECT
            flag,
            affected_rows,
            ROUND(affected_rows * 100.0 / total_rows, 2)
                AS affected_percentage,
            affected_categories
        FROM flag_counts
        CROSS JOIN total
        ORDER BY affected_rows DESC, flag
    """)
    flag_summary_df.show(truncate=False)

    print("\n========== 5. 写入 DWS Parquet ==========")
    (
        category_summary_df
        .write
        .mode("overwrite")
        .parquet(str(CATEGORY_OUTPUT_PATH))
    )
    (
        grade_summary_df
        .write
        .mode("overwrite")
        .parquet(str(GRADE_OUTPUT_PATH))
    )
    (
        flag_summary_df
        .write
        .mode("overwrite")
        .parquet(str(FLAG_OUTPUT_PATH))
    )

    print(f"类别汇总：{CATEGORY_OUTPUT_PATH}")
    print(f"等级汇总：{GRADE_OUTPUT_PATH}")
    print(f"问题汇总：{FLAG_OUTPUT_PATH}")

    print("\n========== 6. 回读 DWS 并验收 ==========")
    category_check_df = spark.read.parquet(str(CATEGORY_OUTPUT_PATH))
    grade_check_df = spark.read.parquet(str(GRADE_OUTPUT_PATH))
    flag_check_df = spark.read.parquet(str(FLAG_OUTPUT_PATH))

    category_check_df.createOrReplaceTempView(
        "dws_category_quality_summary"
    )
    grade_check_df.createOrReplaceTempView("dws_quality_grade_summary")
    flag_check_df.createOrReplaceTempView("dws_quality_flag_summary")

    spark.sql("""
        SELECT
            (SELECT COUNT(*)
             FROM dws_category_quality_summary) AS category_summary_rows,
            (SELECT SUM(row_count)
             FROM dws_category_quality_summary) AS category_total_rows,
            (SELECT SUM(row_count)
             FROM dws_quality_grade_summary) AS grade_total_rows,
            (SELECT COUNT(*)
             FROM dws_quality_flag_summary) AS flag_type_count
    """).show()

    scored_df.unpersist()

finally:
    spark.stop()
