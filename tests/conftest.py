import os
from pathlib import Path

import pandas as pd
import pytest


def _resolve_project_root() -> Path:
    """Resolve the same ASCII-safe project path used by the pipeline."""
    configured_root = os.environ.get("HIVE_SPARK_PROJECT_ROOT")
    candidates = []
    if configured_root:
        candidates.append(Path(configured_root).expanduser())

    candidates.append(Path(__file__).resolve().parents[1])

    for candidate in candidates:
        if (candidate / "data").is_dir() and (candidate / "reports").is_dir():
            return candidate.resolve()

    attempted = "\n".join(f"  - {path}" for path in candidates)
    raise FileNotFoundError(
        "Cannot find the Hive/Spark project root. Paths checked:\n" + attempted
    )


@pytest.fixture(scope="session")
def project_root() -> Path:
    return _resolve_project_root()


@pytest.fixture(scope="session")
def ods_df(project_root: Path) -> pd.DataFrame:
    return pd.read_parquet(project_root / "data" / "ods" / "dolly_raw", engine="pyarrow")


@pytest.fixture(scope="session")
def clean_df(project_root: Path) -> pd.DataFrame:
    return pd.read_parquet(
        project_root / "data" / "dwd" / "dolly_clean", engine="pyarrow"
    )


@pytest.fixture(scope="session")
def scored_df(project_root: Path) -> pd.DataFrame:
    return pd.read_parquet(
        project_root / "data" / "dwd" / "dolly_scored", engine="pyarrow"
    )


@pytest.fixture(scope="session")
def category_summary_df(project_root: Path) -> pd.DataFrame:
    return pd.read_parquet(
        project_root / "data" / "dws" / "category_quality_summary",
        engine="pyarrow",
    )


@pytest.fixture(scope="session")
def grade_summary_df(project_root: Path) -> pd.DataFrame:
    return pd.read_parquet(
        project_root / "data" / "dws" / "quality_grade_summary",
        engine="pyarrow",
    )


@pytest.fixture(scope="session")
def flag_summary_df(project_root: Path) -> pd.DataFrame:
    return pd.read_parquet(
        project_root / "data" / "dws" / "quality_flag_summary",
        engine="pyarrow",
    )
