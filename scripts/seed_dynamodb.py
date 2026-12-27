#!/usr/bin/env python3
"""Seed dữ liệu cấu hình mẫu từ thư mục config/ lên các bảng DynamoDB.

Cách chạy:
    python scripts/seed_dynamodb.py
    python scripts/seed_dynamodb.py --region ap-southeast-1
    python scripts/seed_dynamodb.py --dry-run
"""

import argparse
import json
from decimal import Decimal
from pathlib import Path

import boto3


REPO_ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = REPO_ROOT / "config"

SEED_FILES = [
    ("etl_pipelines", CONFIG_DIR / "pipelines.json"),
    ("etl_job_config", CONFIG_DIR / "job_configs.json"),
]


def load_json_items(file_path: Path) -> list[dict]:
    """Đọc JSON và tự chuyển float -> Decimal (yêu cầu bắt buộc của DynamoDB boto3)."""
    with file_path.open("r", encoding="utf-8") as f:
        return json.load(f, parse_float=Decimal)


def seed_table(dynamodb, table_name: str, items: list[dict], dry_run: bool) -> None:
    print(f"\n==> Bảng: {table_name} ({len(items)} items)")
    if dry_run:
        for item in items:
            key_preview = {k: item[k] for k in ("pipeline_id", "stage_key") if k in item}
            print(f"  [DRY-RUN] Would put item: {key_preview}")
        return

    table = dynamodb.Table(table_name)
    with table.batch_writer() as batch:
        for item in items:
            batch.put_item(Item=item)
            key_preview = {k: item[k] for k in ("pipeline_id", "stage_key") if k in item}
            print(f"  [OK] Upserted: {key_preview}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed DynamoDB ETL config tables")
    parser.add_argument(
        "--region",
        default="ap-southeast-1",
        help="AWS Region chứa bảng DynamoDB (mặc định: ap-southeast-1)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Chỉ kiểm tra dữ liệu JSON, không ghi lên AWS",
    )
    args = parser.parse_args()

    dynamodb = boto3.resource("dynamodb", region_name=args.region)

    for table_name, file_path in SEED_FILES:
        if not file_path.exists():
            raise FileNotFoundError(f"Không tìm thấy file cấu hình: {file_path}")
        items = load_json_items(file_path)
        seed_table(dynamodb, table_name, items, dry_run=args.dry_run)

    print("\nHoàn tất seed dữ liệu DynamoDB!")


if __name__ == "__main__":
    main()
