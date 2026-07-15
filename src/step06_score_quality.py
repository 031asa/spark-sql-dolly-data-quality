from project_runtime import PROJECT_ROOT, build_spark_session
import yaml
from pyspark.sql import functions as F


CONFIG_PATH = PROJECT_ROOT / "configs" / "quality_rules.yaml"
DWD_INPUT_PATH = PROJECT_ROOT / "data" / "dwd" / "dolly_clean"
DWD_OUTPUT_PATH = PROJECT_ROOT / "data" / "dwd" / "dolly_scored"


def load_rules() -> dict:
    """从 YAML 读取质量评分规则。"""
    with CONFIG_PATH.open("r", encoding="utf-8") as config_file:
        return yaml.safe_load(config_file)


rules = load_rules()
score_config = rules["score"]
grade_config = rules["grades"]
category_config = rules["categories"]
instruction_rule = rules["rules"]["instruction_length"]
response_rule = rules["rules"]["response_length"]
context_rule = rules["rules"]["context_length"]

context_required = category_config["context_required"]
short_response_exempt = category_config["short_response_exempt"]


spark = build_spark_session("step06-score-quality")


try:
    print("\n========== 1. 读取 DWD 清洗数据 ==========")
    clean_df = spark.read.parquet(str(DWD_INPUT_PATH))
    input_count = clean_df.count()
    print(f"输入行数：{input_count}")

    print("\n========== 2. 计算文本长度 ==========")
    length_df = (
        clean_df
        .withColumn("instruction_length", F.length("instruction"))
        .withColumn("context_length", F.length("context"))
        .withColumn("response_length", F.length("response"))
    )

    instruction_length = F.col("instruction_length")
    response_length = F.col("response_length")
    context_length = F.col("context_length")
    category = F.col("category")

    print("\n========== 3. 按 YAML 规则计算扣分 ==========")
    instruction_deduction = (
        F.when(
            instruction_length <= instruction_rule["very_short_max"],
            instruction_rule["deductions"]["very_short"],
        )
        .when(
            instruction_length <= instruction_rule["short_max"],
            instruction_rule["deductions"]["short"],
        )
        .when(
            instruction_length > instruction_rule["long_max"],
            instruction_rule["deductions"]["extreme"],
        )
        .when(
            instruction_length > instruction_rule["normal_max"],
            instruction_rule["deductions"]["long"],
        )
        .otherwise(0)
    )

    short_response_condition = ~category.isin(short_response_exempt)
    response_deduction = (
        F.when(
            short_response_condition
            & (response_length <= response_rule["very_short_max"]),
            response_rule["deductions"]["very_short"],
        )
        .when(
            short_response_condition
            & (response_length <= response_rule["short_max"]),
            response_rule["deductions"]["short"],
        )
        .when(
            response_length > response_rule["long_max"],
            response_rule["deductions"]["extreme"],
        )
        .when(
            response_length > response_rule["normal_max"],
            response_rule["deductions"]["long"],
        )
        .otherwise(0)
    )

    required_context_condition = category.isin(context_required)
    context_deduction = (
        F.when(
            required_context_condition & (context_length == 0),
            context_rule["deductions"]["missing_required"],
        )
        .when(
            required_context_condition
            & (context_length <= context_rule["very_short_max"]),
            context_rule["deductions"]["very_short"],
        )
        .when(
            context_length > context_rule["long_max"],
            context_rule["deductions"]["extreme"],
        )
        .when(
            context_length > context_rule["normal_max"],
            context_rule["deductions"]["long"],
        )
        .otherwise(0)
    )

    scored_df = (
        length_df
        .withColumn("instruction_deduction", instruction_deduction)
        .withColumn("response_deduction", response_deduction)
        .withColumn("context_deduction", context_deduction)
        .withColumn(
            "quality_score",
            F.greatest(
                F.lit(score_config["minimum"]),
                F.lit(score_config["initial"])
                - F.col("instruction_deduction")
                - F.col("response_deduction")
                - F.col("context_deduction"),
            ),
        )
    )

    print("\n========== 4. 生成质量标记 ==========")
    quality_flags = F.array_compact(
        F.array(
            F.when(
                instruction_length <= instruction_rule["very_short_max"],
                F.lit("very_short_instruction"),
            ),
            F.when(
                (instruction_length > instruction_rule["very_short_max"])
                & (instruction_length <= instruction_rule["short_max"]),
                F.lit("short_instruction"),
            ),
            F.when(
                (instruction_length > instruction_rule["normal_max"])
                & (instruction_length <= instruction_rule["long_max"]),
                F.lit("long_instruction"),
            ),
            F.when(
                instruction_length > instruction_rule["long_max"],
                F.lit("extreme_instruction"),
            ),
            F.when(
                short_response_condition
                & (response_length <= response_rule["very_short_max"]),
                F.lit("very_short_response"),
            ),
            F.when(
                short_response_condition
                & (response_length > response_rule["very_short_max"])
                & (response_length <= response_rule["short_max"]),
                F.lit("short_response"),
            ),
            F.when(
                (response_length > response_rule["normal_max"])
                & (response_length <= response_rule["long_max"]),
                F.lit("long_response"),
            ),
            F.when(
                response_length > response_rule["long_max"],
                F.lit("extreme_response"),
            ),
            F.when(
                required_context_condition & (context_length == 0),
                F.lit("missing_required_context"),
            ),
            F.when(
                required_context_condition
                & (context_length > 0)
                & (context_length <= context_rule["very_short_max"]),
                F.lit("very_short_context"),
            ),
            F.when(
                (~required_context_condition) & (context_length > 0),
                F.lit("unexpected_context"),
            ),
            F.when(
                (context_length > context_rule["normal_max"])
                & (context_length <= context_rule["long_max"]),
                F.lit("long_context"),
            ),
            F.when(
                context_length > context_rule["long_max"],
                F.lit("extreme_context"),
            ),
            F.when(
                F.col("duplicate_count") > 1,
                F.lit("source_duplicate"),
            ),
        )
    )

    scored_df = scored_df.withColumn("quality_flags", quality_flags)

    print("\n========== 5. 生成 A/B/C/D 等级 ==========")
    scored_df = scored_df.withColumn(
        "quality_grade",
        F.when(F.col("quality_score") >= grade_config["A"], "A")
        .when(F.col("quality_score") >= grade_config["B"], "B")
        .when(F.col("quality_score") >= grade_config["C"], "C")
        .otherwise("D"),
    )

    final_df = scored_df.select(
        "record_id",
        "instruction",
        "context",
        "response",
        "category",
        "duplicate_count",
        "duplicate_rank",
        "instruction_length",
        "context_length",
        "response_length",
        "quality_score",
        "quality_grade",
        "quality_flags",
    )

    print("\n========== 6. 写入评分后 DWD ==========")
    (
        final_df
        .write
        .mode("overwrite")
        .parquet(str(DWD_OUTPUT_PATH))
    )
    print(f"评分结果保存位置：{DWD_OUTPUT_PATH}")

    print("\n========== 7. 回读验收 ==========")
    check_df = spark.read.parquet(str(DWD_OUTPUT_PATH))
    check_df.createOrReplaceTempView("dwd_dolly_scored")

    spark.sql("""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT record_id) AS unique_record_ids,
            MIN(quality_score) AS min_score,
            MAX(quality_score) AS max_score,
            SUM(CASE
                    WHEN quality_score < 0 OR quality_score > 100 THEN 1
                    ELSE 0
                END) AS invalid_scores
        FROM dwd_dolly_scored
    """).show()

    print("\n========== 8. 质量等级分布 ==========")
    spark.sql("""
        SELECT
            quality_grade,
            COUNT(*) AS row_count,
            ROUND(AVG(quality_score), 2) AS avg_score
        FROM dwd_dolly_scored
        GROUP BY quality_grade
        ORDER BY quality_grade
    """).show()

    print("\n========== 9. 质量标记分布 ==========")
    spark.sql("""
        SELECT
            flag,
            COUNT(*) AS row_count
        FROM dwd_dolly_scored
        LATERAL VIEW EXPLODE(quality_flags) exploded AS flag
        GROUP BY flag
        ORDER BY row_count DESC, flag
    """).show(truncate=False)

finally:
    spark.stop()
