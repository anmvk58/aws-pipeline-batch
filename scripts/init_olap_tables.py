#!/usr/bin/env python3
"""Khởi tạo sẵn bảng tổng hợp OLAP (`public.mart_customer_daily_sales`) trên RDS PostgreSQL.

Mục đích:
- Tạo sẵn schema, bảng đích và Unique Index khớp 100% với Stage 03_OLAP (`glue_jobs/iceberg_to_olap.py`)
  ngay sau khi deploy hạ tầng, giúp Dashboard có thể mở lên trước khi chạy pipeline mà không bị lỗi
  "relation does not exist".

Cách chạy:
    python scripts/init_olap_tables.py
    python scripts/init_olap_tables.py --secret-name dev/olap/dwh_postgres --region ap-southeast-1
    python scripts/init_olap_tables.py --truncate
"""

import argparse
import json
import sys

import boto3

try:
    import psycopg2
except ImportError as exc:
    raise SystemExit(
        "Thiếu thư viện 'psycopg2'. Hãy cài đặt bằng lệnh:\n"
        "    pip install psycopg2-binary"
    ) from exc


def get_db_secret(secret_name: str, region: str) -> dict:
    client = boto3.client("secretsmanager", region_name=region)
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Pre-create OLAP mart table in RDS PostgreSQL"
    )
    parser.add_argument("--secret-name", default="dev/olap/dwh_postgres")
    parser.add_argument("--region", default="ap-southeast-1")
    parser.add_argument("--schema", default="public")
    parser.add_argument("--table", default="mart_customer_daily_sales")
    parser.add_argument(
        "--truncate",
        action="store_true",
        help="Xóa sạch dữ liệu trong bảng OLAP sau khi đảm bảo bảng tồn tại (tiện reset trước khi demo)",
    )
    args = parser.parse_args()

    print(f"Đang lấy credentials OLAP từ Secrets Manager: {args.secret_name} ...")
    secret = get_db_secret(args.secret_name, args.region)

    host = secret["host"]
    port = int(secret.get("port", 5432))
    dbname = secret.get("dbname", "dwh")

    print(f"Đang kết nối tới PostgreSQL: {host}:{port}/{dbname} ...")
    conn = psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=secret["username"],
        password=secret["password"],
        sslmode="require",
        connect_timeout=10,
    )
    conn.autocommit = False

    schema = args.schema
    table = args.table
    full_table = f'"{schema}"."{table}"'
    uq_index_name = f"uq_{table}_pk"

    try:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}";')

            # Định nghĩa cột & kiểu dữ liệu khớp với output Spark SQL ở Stage 03_OLAP (config/job_configs.json)
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {full_table} (
                    "business_date" DATE NOT NULL,
                    "customer_id" TEXT NOT NULL,
                    "customer_name" TEXT,
                    "total_orders" BIGINT,
                    "total_quantity" BIGINT,
                    "total_spending" NUMERIC(25, 2)
                );
                """
            )

            # Unique index khớp chính xác tên & cột với glue_jobs/iceberg_to_olap.py
            cur.execute(
                f"""
                CREATE UNIQUE INDEX IF NOT EXISTS "{uq_index_name}"
                ON {full_table} ("business_date", "customer_id");
                """
            )

            if args.truncate:
                cur.execute(f"TRUNCATE TABLE {full_table};")
                print(f"Đã TRUNCATE bảng {full_table}.")

            cur.execute(f"SELECT COUNT(*) FROM {full_table};")
            row_count = cur.fetchone()[0]

        conn.commit()
        print(
            f"[OK] Bảng OLAP {full_table} đã sẵn sàng "
            f"(Unique Index: {uq_index_name}, hiện có {row_count} dòng)."
        )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        print(f"[ERROR] Không thể khởi tạo bảng OLAP: {err}", file=sys.stderr)
        sys.exit(1)
