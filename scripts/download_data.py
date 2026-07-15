from __future__ import annotations

import argparse
import json
import os
import urllib.request
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_URL = (
    "https://huggingface.co/datasets/databricks/databricks-dolly-15k/"
    "resolve/main/databricks-dolly-15k.jsonl"
)
OUTPUT_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "databricks-dolly-15k"
    / "databricks-dolly-15k.jsonl"
)
EXPECTED_FIELDS = {"instruction", "context", "response", "category"}
EXPECTED_ROWS = 15_011


def validate_dataset(path: Path) -> int:
    row_count = 0
    with path.open("r", encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            row_count += 1
            record = json.loads(line)
            missing_fields = EXPECTED_FIELDS.difference(record)
            if missing_fields:
                missing = ", ".join(sorted(missing_fields))
                raise ValueError(f"Line {line_number} is missing fields: {missing}")

    if row_count != EXPECTED_ROWS:
        raise ValueError(
            f"Expected {EXPECTED_ROWS} non-empty rows, found {row_count}."
        )
    return row_count


def download_dataset(destination: Path, force: bool) -> None:
    if destination.exists() and not force:
        print(f"Dataset already exists: {destination}")
        return

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = destination.with_suffix(".jsonl.download")
    request = urllib.request.Request(
        os.environ.get("DOLLY_DATASET_URL", DEFAULT_URL),
        headers={"User-Agent": "hive-spark-dolly-pipeline/1.0"},
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            with temporary_path.open("wb") as target:
                while chunk := response.read(1024 * 1024):
                    target.write(chunk)
        validate_dataset(temporary_path)
        temporary_path.replace(destination)
    finally:
        if temporary_path.exists():
            temporary_path.unlink()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download and validate the Databricks Dolly 15k JSONL dataset."
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="replace an existing local dataset",
    )
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="validate the existing dataset without downloading",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if not args.check_only:
        download_dataset(OUTPUT_PATH, force=args.force)
    if not OUTPUT_PATH.is_file():
        raise FileNotFoundError(f"Dataset not found: {OUTPUT_PATH}")
    row_count = validate_dataset(OUTPUT_PATH)
    print(f"Dataset validation passed: {row_count} rows")
    print(f"Path: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
