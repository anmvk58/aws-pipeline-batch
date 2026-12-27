#!/usr/bin/env python3
"""Tạo bảng cờ sẵn sàng `etl_source_ready_flags` trên MySQL RDS và bật cờ READY cho ngày cần test.

Cách chạy:
    python scripts/seed_ready_flag.py --ready-key CORE_T24_SALE_TRANSACTION_READY --business-date 20261226
"""

import argparse
import json

import boto3
import pymysql


def get_db_secret(secret_name: str, region: str) -> dict:
    client = boto3.client("secretsmanager", region_name=region)
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


def main() -> None:
    parser = argparse.ArgumentParser(description="Create & seed MySQL source ready flag table")
    parser.add_argument("--secret-name", default="dev/src/t24_mysql")
    parser.add_argument("--region", default="ap-southeast-1")
    parser.add_argument("--schema", default="t24")
    parser.add_argument("--table", default="etl_source_ready_flags")
    parser.add_argument("--ready-key", default="CORE_T24_SALE_TRANSACTION_READY")
    parser.add_argument("--business-date", required=True, help="Định dạng YYYYMMDD (VD: 20261226)")
    parser.add_argument("--is-ready", type=int, default=1, choices=[0, 1])
    args = parser.parse_args()

    secret = get_db_secret(args.secret_name, args.region)
    conn = pymysql.connect(
        host=secret["host"],
        port=int(secret.get("port", 3306)),
        user=secret["username"],
        password=secret["password"],
        database=args.schema or secret.get("dbname"),
        charset="utf8mb4",
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{args.table}` (
                    ready_key VARCHAR(128) NOT NULL,
                    business_date VARCHAR(8) NOT NULL,
                    is_ready TINYINT(1) NOT NULL DEFAULT 0,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                    PRIMARY KEY (ready_key, business_date)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
                """
            )
            cur.execute(
                f"""
                INSERT INTO `{args.table}` (ready_key, business_date, is_ready)
                VALUES (%s, %s, %s)
                ON DUPLICATE KEY UPDATE is_ready = VALUES(is_ready);
                """,
                (args.ready_key, args.business_date, args.is_ready),
            )
            print(
                f"[OK] Đã set `{args.schema}.{args.table}`: "
                f"ready_key='{args.ready_key}', business_date='{args.business_date}', is_ready={args.is_ready}"
            )
    finally:
        conn.close()


if __name__ == "__main__":
    main()
