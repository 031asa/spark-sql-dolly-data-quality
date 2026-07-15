# Spark SQL Dolly Data Quality Pipeline

基于 PySpark 与 Spark SQL 的指令数据质量流水线。项目使用 Databricks Dolly 15k 数据集，完成原始数据接入、质量探查、标准化去重、规则评分、主题聚合和报表交付，并通过数据契约测试验证各层输出。

## 项目价值

指令数据进入模型训练、评测或检索系统之前，需要解决字段缺失、重复记录、上下文不一致和文本长度异常等问题。本项目将这些检查组织为可重复执行的数据工程流程，核心能力包括：

- 基于 ODS、DWD、DWS、ADS 职责划分构建数据链路；
- 使用 Spark SQL 进行质量探查、窗口去重和主题聚合；
- 使用 SHA-256 内容指纹建立稳定记录标识；
- 通过 YAML 配置管理质量规则和等级阈值；
- 保留 `quality_flags`，使每次扣分可解释、可追踪；
- 输出 Parquet 分析数据集和 UTF-8 BOM CSV 交付文件；
- 使用 pytest 校验行数、唯一性、评分边界、分层对账和文件编码。

## 技术栈

| 组件 | 用途 |
|---|---|
| Python 3.11 | 流程编排、配置读取和数据交付 |
| PySpark 4.1 | 分布式 DataFrame 计算与 Spark SQL 执行 |
| Spark SQL | 数据探查、聚合、窗口函数和数组展开 |
| Parquet + Snappy | ODS、DWD、DWS 列式存储 |
| YAML | 质量规则配置 |
| pandas / PyArrow | ADS CSV 导出与 Parquet 测试回读 |
| pytest | 数据契约和端到端结果验证 |

## 数据架构

```mermaid
flowchart LR
    RAW["Dolly 15k JSONL"] --> ODS["ODS · 原始接入"]
    ODS --> PROFILE["质量探查"]
    ODS --> DWD1["DWD · 标准化与去重"]
    DWD1 --> DWD2["DWD · 可解释质量评分"]
    DWD2 --> DWS1["DWS · 类别质量汇总"]
    DWD2 --> DWS2["DWS · 等级汇总"]
    DWD2 --> DWS3["DWS · 问题标记汇总"]
    DWS1 --> ADS["ADS · CSV 报表"]
    DWS2 --> ADS
    DWS3 --> ADS
    DWD2 --> ADS
```

| 层级 | 数据粒度 | 主要处理 | 存储格式 |
|---|---|---|---|
| RAW | 一行一条原始指令记录 | 保留源文件 | JSONL |
| ODS | 一行一条原始指令记录 | 固定四字段并持久化 | Parquet |
| DWD Clean | 一行一条唯一有效记录 | 文本标准化、类别校验、内容指纹、精确去重 | Parquet |
| DWD Scored | 一行一条已评分记录 | 长度指标、规则扣分、等级和问题标记 | Parquet |
| DWS | 一行一个分析维度成员 | 类别、等级、质量问题聚合 | Parquet |
| ADS | 一行一个报表记录 | 排序、筛选、CSV 编码与回读验收 | CSV |

## 关键设计

### 稳定记录标识

Dolly 原始数据不提供主键。DWD 使用规范化后的四个业务字段生成 SHA-256 内容指纹：

```python
record_id = sha2(
    to_json(struct(instruction, context, response, category)),
    256,
)
```

相同业务内容映射到同一 `record_id`。窗口函数按该字段统计 `duplicate_count` 并保留一条记录，从而同时满足唯一性与重复来源追踪需求。

### 配置驱动评分

每条有效记录从 100 分开始，按指令长度、回答长度和上下文完整性扣分。分类任务豁免短回答扣分；`closed_qa`、`information_extraction` 和 `summarization` 必须提供上下文。阈值与扣分均维护在 [`configs/quality_rules.yaml`](configs/quality_rules.yaml)。

评分只衡量结构完整性、长度异常和上下文一致性，不等价于事实正确性、语义相关性或安全性评估。

### 多值问题标记

一条记录可以同时命中多个 `quality_flags`。DWS 使用 `EXPLODE(quality_flags)` 将数组拆分为记录—问题关联，再按问题类型聚合影响行数和影响类别数。

## 仓库结构

```text
.
├── .github/workflows/ci.yml          # 端到端持续集成
├── configs/quality_rules.yaml        # 质量规则与等级阈值
├── scripts/
│   ├── setup_env.ps1                 # Windows 环境初始化
│   ├── activate_env.ps1              # PowerShell 环境激活
│   ├── check_env.py                  # Spark SQL / Parquet 自检
│   ├── check_env.ps1
│   ├── download_data.py              # 数据下载与结构校验
│   └── run_pipeline.ps1              # Windows 全流程执行
├── src/
│   ├── project_runtime.py            # 统一 SparkSession 与运行时配置
│   ├── step03_load_ods.py
│   ├── step04_profile_ods.py
│   ├── step05_clean_dwd.py
│   ├── step06_score_quality.py
│   ├── step07_build_dws.py
│   └── step08_export_ads.py
├── tests/
│   ├── conftest.py
│   └── test_pipeline_outputs.py
├── ENVIRONMENT.md
├── LICENSE
└── requirements.txt
```

原始数据、Parquet 中间层、CSV 报表、虚拟环境和 Spark 本地状态不会提交到 Git。

## 快速运行

### Windows

前置条件：Python 3.11+、JDK 17+、PowerShell 5.1+。建议将仓库克隆到仅包含 ASCII 字符的路径。

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\scripts\setup_env.ps1"
Set-ExecutionPolicy -Scope Process Bypass
. .\scripts\activate_env.ps1
python .\scripts\download_data.py
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\scripts\check_env.ps1"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\scripts\run_pipeline.ps1"
python -m pytest -q
```

Windows 初始化脚本会创建虚拟环境、安装依赖，并从 Maven Central 下载纯 Java 本地文件系统兼容 JAR。该方案不依赖 `winutils.exe`。

### Linux / macOS

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python scripts/download_data.py
python src/step03_load_ods.py
python src/step04_profile_ods.py
python src/step05_clean_dwd.py
python src/step06_score_quality.py
python src/step07_build_dws.py
python src/step08_export_ads.py
pytest -q
```

JDK 17 必须可通过 `JAVA_HOME` 或系统 `PATH` 访问。

## 流水线阶段

| 阶段 | 入口 | 输入 | 输出 |
|---|---|---|---|
| ODS 接入 | `src/step03_load_ods.py` | Dolly JSONL | `data/ods/dolly_raw` |
| ODS 探查 | `src/step04_profile_ods.py` | ODS Parquet | 终端质量统计 |
| DWD 清洗 | `src/step05_clean_dwd.py` | ODS Parquet | `data/dwd/dolly_clean` |
| 质量评分 | `src/step06_score_quality.py` | DWD Clean + YAML | `data/dwd/dolly_scored` |
| DWS 聚合 | `src/step07_build_dws.py` | DWD Scored | `data/dws/*` |
| ADS 导出 | `src/step08_export_ads.py` | DWS + DWD Scored | `reports/*.csv` |

所有持久化阶段使用 `overwrite` 模式，支持调整规则后完整重算。每个阶段在退出前执行回读或对账检查，任一阶段失败都会使流水线停止。

## 输出数据契约

### DWD Clean

| 字段 | 类型 | 说明 |
|---|---|---|
| `record_id` | string | 64 位 SHA-256 内容指纹 |
| `instruction` | string | 标准化后的指令 |
| `context` | string | 标准化后的上下文，可为空字符串 |
| `response` | string | 标准化后的回答 |
| `category` | string | 八类合法任务之一 |
| `duplicate_count` | long | 原始数据中相同内容的出现次数 |
| `duplicate_rank` | int | 去重窗口排名，输出恒为 1 |

### DWD Scored

在 DWD Clean 基础上增加：

- `instruction_length`、`context_length`、`response_length`
- `quality_score`：0–100
- `quality_grade`：A / B / C / D
- `quality_flags`：命中的可解释规则数组

### ADS 报表

| 文件 | 内容 |
|---|---|
| `category_quality_report.csv` | 各任务类别的数据量、占比、平均分和长度指标 |
| `quality_grade_report.csv` | 各质量等级的数据量、占比和分数区间 |
| `quality_flag_report.csv` | 各问题标记的影响行数、比例和类别覆盖 |
| `low_quality_samples.csv` | B/C/D 级记录复核清单 |

## 已验证结果

使用 Dolly 15k 当前版本与默认规则，端到端结果如下：

| 指标 | 结果 |
|---|---:|
| RAW / ODS 行数 | 15,011 |
| 必填字段异常 | 0 |
| 非法类别 | 0 |
| 精确重复删除 | 8 |
| DWD 唯一记录 | 15,003 |
| A / B / C / D | 14,879 / 123 / 1 / 0 |
| 最低 / 最高质量分 | 60 / 100 |

对账关系：`15,011 - 8 = 15,003`。pytest 进一步验证 ODS、DWD、DWS 和 ADS 之间的行数一致性、主键唯一性、评分等级映射和 CSV 编码。

## 数据与许可

项目代码采用 [MIT License](LICENSE)。Databricks Dolly 15k 数据集不包含在仓库中，由下载脚本从 [Hugging Face 数据集仓库](https://huggingface.co/datasets/databricks/databricks-dolly-15k) 获取；数据集由 Databricks 发布并采用 CC BY-SA 3.0 许可。使用数据时应遵守其归属、共享方式与已知限制说明。

Windows 本地文件系统兼容层使用 Maven Central 的 [`com.globalmentor:hadoop-bare-naked-local-fs:0.1.0`](https://central.sonatype.com/artifact/com.globalmentor/hadoop-bare-naked-local-fs/0.1.0)。

## 工程边界

- 当前执行模式为 `local[2]`，数据接口和 Spark SQL 逻辑可迁移到集群环境，但部署、权限和元数据服务不在本仓库范围内。
- 项目使用 Hive 风格的分层职责，不启动 HiveServer2，也不依赖独立 Hadoop 集群。
- 质量评分基于确定性规则，适合数据筛查与复核优先级排序；语义质量需要结合模型评估或人工审核。
- `record_id` 是内容指纹。若后续需要保留同内容的多次采集事件，应增加 `source_file`、`batch_id`、`source_row_id` 和 `ingest_time` 等来源字段。
