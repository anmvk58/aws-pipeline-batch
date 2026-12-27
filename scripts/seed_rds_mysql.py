#!/usr/bin/env python3
"""Tạo bảng và nạp 1,000 bản ghi mẫu vào RDS MySQL (đọc credentials từ AWS Secrets Manager).

Cách chạy:
    python scripts/seed_rds_mysql.py
    python scripts/seed_rds_mysql.py --rows 1000 --table transactions --truncate
"""

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3
import pymysql


VN_TZ = timezone(timedelta(hours=7))

SAMPLE_CUSTOMERS = [
    ("CUST-001", "Nguyen Van An"),
    ("CUST-002", "Tran Thi Bich"),
    ("CUST-003", "Le Hoang Cuong"),
    ("CUST-004", "Pham Minh Duc"),
    ("CUST-005", "Hoang Thu Ha"),
    ("CUST-006", "Vu Quoc Hung"),
    ("CUST-007", "Do Ngoc Khanh"),
    ("CUST-008", "Bui Thi Lan"),
    ("CUST-009", "Dang Van Long"),
    ("CUST-010", "Ngo Thanh Mai"),
    ("CUST-011", "Duong Gia Nam"),
    ("CUST-012", "Ly Thi Oanh"),
    ("CUST-013", "Truong Minh Phuc"),
    ("CUST-014", "Nguyen Hai Quan"),
    ("CUST-015", "Tran Kim Thao"),
]

SAMPLE_PRODUCTS = [
    ("PRD-001", Decimal("150000.00")),
    ("PRD-002", Decimal("320000.00")),
    ("PRD-003", Decimal("490000.00")),
    ("PRD-004", Decimal("85000.00")),
    ("PRD-005", Decimal("1250000.00")),
    ("PRD-006", Decimal("210000.00")),
    ("PRD-007", Decimal("675000.00")),
    ("PRD-008", Decimal("95000.00")),
    ("PRD-009", Decimal("540000.00")),
    ("PRD-010", Decimal("1890000.00")),
]


def get_db_secret(secret_name: str, region: str) -> dict:
    client = boto3.client("secretsmanager", region_name=region)
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


def generate_rows(num_rows: int) -> list[tuple]:
    """Sinh dữ liệu rải đều trong 4 ngày gần nhất (T-3, T-2, T-1, T) để dễ test lọc T-1."""
    now_vn = datetime.now(VN_TZ).replace(tzinfo=None)
    day_offsets = [0, 1, 1, 1, 2, 2, 3]  # Ưu tiên nhiều bản ghi hơn ở ngày T-1

    rows = []
    for _ in range(num_rows):
        cust_id, cust_name = random.choice(SAMPLE_CUSTOMERS)
        prod_code, unit_price = random.choice(SAMPLE_PRODUCTS)
        quantity = random.randint(1, 10)
        total = unit_price * quantity

        offset = random.choice(day_offsets)
        base_day = (now_vn - timedelta(days=offset)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        tx_time = base_day + timedelta(seconds=random.randint(0, 86399))
        created_at = tx_time + timedelta(seconds=random.randint(1, 300))

        rows.append(
            (
                cust_id,
                cust_name,
                prod_code,
                quantity,
                total,
                tx_time,
                created_at,
            )
        )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed sample data into RDS MySQL")
    parser.add_argument("--secret-name", default="dev/src/t24_mysql")
    parser.add_argument("--region", default="ap-southeast-1")
    parser.add_argument("--table", default="sale_transactions")
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument(
        "--truncate",
        action="store_true",
        help="Xóa dữ liệu cũ trong bảng trước khi nạp mới",
    )
    args = parser.parse_args()

    print(f"Đang lấy credentials từ Secrets Manager: {args.secret_name} ...")
    secret = get_db_secret(args.secret_name, args.region)

    print(f"Đang kết nối tới MySQL: {secret['host']}:{secret.get('port', 3306)}/{secret['dbname']} ...")
    conn = pymysql.connect(
        host=secret["host"],
        port=int(secret.get("port", 3306)),
        user=secret["username"],
        password=secret["password"],
        database=secret["dbname"],
        charset="utf8mb4",
        autocommit=False,
    )

    try:
        with conn.cursor() as cur:
            create_sql = f"""
            CREATE TABLE IF NOT EXISTS `{args.table}` (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                customer_id VARCHAR(32) NOT NULL,
                customer_name VARCHAR(100) NOT NULL,
                product_code VARCHAR(32) NOT NULL,
                quantity INT NOT NULL,
                total DECIMAL(15, 2) NOT NULL,
                transaction_time DATETIME NOT NULL,
                created_at DATETIME NOT NULL,
                INDEX idx_transaction_time (transaction_time),
                INDEX idx_created_at (created_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """
            cur.execute(create_sql)

            if args.truncate:
                cur.execute(f"TRUNCATE TABLE `{args.table}`;")
                print(f"Đã TRUNCATE bảng `{args.table}`.")

            rows = generate_rows(args.rows)
            insert_sql = f"""
            INSERT INTO `{args.table}` (
                customer_id, customer_name, product_code,
                quantity, total, transaction_time, created_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s);
            """
            cur.executemany(insert_sql, rows)
            conn.commit()
            print(f"Đã nạp thành công {len(rows)} bản ghi vào `{secret['dbname']}.{args.table}`!\n")

            # In thống kê phân bổ theo ngày để tiện đối chiếu khi test kéo dữ liệu T-1
            cur.execute(
                f"""
                SELECT DATE(transaction_time) AS tx_date, COUNT(*) AS row_count
                FROM `{args.table}`
                GROUP BY DATE(transaction_time)
                ORDER BY tx_date DESC;
                """
            )
            print("Phân bổ số dòng theo ngày (transaction_time):")
            for tx_date, cnt in cur.fetchall():
                print(f"  - {tx_date}: {cnt} dòng")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
