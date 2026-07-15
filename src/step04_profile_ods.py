from project_runtime import PROJECT_ROOT, build_spark_session


ods_input_path = PROJECT_ROOT / "data" / "ods" / "dolly_raw"


spark = build_spark_session("step04-profile-ods")


try:
    ods_df = spark.read.parquet(str(ods_input_path))
    ods_df.createOrReplaceTempView("ods_dolly_raw")

    print("\n========== 1. ODS 总行数 ==========")
    spark.sql("""
        SELECT COUNT(*) AS total_rows
        FROM ods_dolly_raw
    """).show()

    print("\n========== 2. 空值和空字符串 ==========")
    spark.sql("""
        SELECT
            SUM(CASE
                    WHEN instruction IS NULL OR TRIM(instruction) = '' THEN 1
                    ELSE 0
                END) AS empty_instruction,
            SUM(CASE
                    WHEN response IS NULL OR TRIM(response) = '' THEN 1
                    ELSE 0
                END) AS empty_response,
            SUM(CASE
                    WHEN context IS NULL OR TRIM(context) = '' THEN 1
                    ELSE 0
                END) AS empty_context,
            SUM(CASE
                    WHEN category IS NULL OR TRIM(category) = '' THEN 1
                    ELSE 0
                END) AS empty_category
        FROM ods_dolly_raw
    """).show()

    print("\n========== 3. 首尾空白检查 ==========")
    spark.sql("""
        SELECT
            SUM(CASE
                    WHEN instruction IS NOT NULL
                     AND instruction != TRIM(instruction) THEN 1
                    ELSE 0
                END) AS instruction_needs_trim,
            SUM(CASE
                    WHEN response IS NOT NULL
                     AND response != TRIM(response) THEN 1
                    ELSE 0
                END) AS response_needs_trim,
            SUM(CASE
                    WHEN context IS NOT NULL
                     AND context != TRIM(context) THEN 1
                    ELSE 0
                END) AS context_needs_trim,
            SUM(CASE
                    WHEN category IS NOT NULL
                     AND category != TRIM(category) THEN 1
                    ELSE 0
                END) AS category_needs_trim
        FROM ods_dolly_raw
    """).show()

    print("\n========== 4. 完全重复数据 ==========")
    spark.sql("""
        WITH duplicate_groups AS (
            SELECT
                instruction,
                context,
                response,
                category,
                COUNT(*) AS group_count
            FROM ods_dolly_raw
            GROUP BY instruction, context, response, category
            HAVING COUNT(*) > 1
        )
        SELECT
            COUNT(*) AS duplicate_groups,
            COALESCE(SUM(group_count), 0) AS rows_in_duplicate_groups,
            COALESCE(SUM(group_count - 1), 0) AS duplicate_rows_to_remove
        FROM duplicate_groups
    """).show()

    print("\n========== 5. 文本长度统计 ==========")
    spark.sql("""
        SELECT
            MIN(LENGTH(TRIM(instruction))) AS min_instruction_length,
            ROUND(AVG(LENGTH(TRIM(instruction))), 2) AS avg_instruction_length,
            MAX(LENGTH(TRIM(instruction))) AS max_instruction_length,
            MIN(LENGTH(TRIM(response))) AS min_response_length,
            ROUND(AVG(LENGTH(TRIM(response))), 2) AS avg_response_length,
            MAX(LENGTH(TRIM(response))) AS max_response_length
        FROM ods_dolly_raw
    """).show()

    print("\n========== 6. 各类别数据量及占比 ==========")
    spark.sql("""
        WITH category_counts AS (
            SELECT
                category,
                COUNT(*) AS row_count
            FROM ods_dolly_raw
            GROUP BY category
        ),
        total AS (
            SELECT COUNT(*) AS total_rows
            FROM ods_dolly_raw
        )
        SELECT
            category,
            row_count,
            ROUND(row_count * 100.0 / total_rows, 2) AS percentage
        FROM category_counts
        CROSS JOIN total
        ORDER BY row_count DESC
    """).show(truncate=False)

    print("\n========== 7. 异常类别检查 ==========")
    spark.sql("""
        SELECT
            category,
            COUNT(*) AS row_count
        FROM ods_dolly_raw
        WHERE category IS NULL
           OR TRIM(category) = ''
           OR category NOT IN (
                'open_qa',
                'general_qa',
                'classification',
                'closed_qa',
                'brainstorming',
                'information_extraction',
                'summarization',
                'creative_writing'
           )
        GROUP BY category
        ORDER BY row_count DESC
    """).show(truncate=False)

finally:
    spark.stop()
