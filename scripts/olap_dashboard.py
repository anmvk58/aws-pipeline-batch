#!/usr/bin/env python3
"""Web Dashboard đơn giản hiển thị kết quả tổng hợp OLAP (`public.mart_customer_daily_sales`).

Tính năng:
- Tự động lấy credentials PostgreSQL từ AWS Secrets Manager (`dev/olap/dwh_postgres`).
- Không phụ thuộc web framework ngoài (dùng `http.server` chuẩn của Python).
- Phân biệt rõ ràng 4 trạng thái dữ liệu để phục vụ demo trước & sau khi chạy ETL pipeline:
  1. TABLE_NOT_EXISTS : Bảng chưa được tạo trên OLAP PostgreSQL.
  2. NO_DATA          : Bảng đã tồn tại nhưng chưa có bản ghi báo cáo nào (KPI hiển thị "—", không hiển thị 0).
  3. HAS_DATA_ZERO    : Đã có bản ghi báo cáo trong bảng, nhưng giá trị tổng hợp thực tế = 0.
  4. HAS_DATA         : Đã có dữ liệu báo cáo đầy đủ (KPI + biểu đồ Top khách hàng + bảng chi tiết).
- Hỗ trợ lọc theo `business_date`, nút Làm mới ngay và bật/tắt Tự động làm mới mỗi 5 giây.

Cách chạy:
    python scripts/olap_dashboard.py
    python scripts/olap_dashboard.py --port 8501 --region ap-southeast-1
    python scripts/olap_dashboard.py --no-browser
"""

import argparse
import json
import sys
import webbrowser
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import boto3

try:
    import psycopg2
    from psycopg2.extras import RealDictCursor
except ImportError as exc:
    raise SystemExit(
        "Thiếu thư viện 'psycopg2'. Hãy cài đặt bằng lệnh:\n"
        "    pip install psycopg2-binary"
    ) from exc

try:
    import pymysql
    from pymysql.cursors import DictCursor
except ImportError as exc:
    raise SystemExit(
        "Thiếu thư viện 'pymysql'. Hãy cài đặt bằng lệnh:\n"
        "    pip install pymysql"
    ) from exc

VN_TZ = timezone(timedelta(hours=7))


def get_db_secret(secret_name: str, region: str) -> dict:
    client = boto3.client("secretsmanager", region_name=region)
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


def classify_report_state(
    table_exists: bool,
    row_count: int,
    total_orders: int,
    total_quantity: int,
    total_spending: float,
) -> str:
    """Phân loại trạng thái báo cáo rõ ràng giữa 'chưa có dữ liệu' và 'có dữ liệu nhưng = 0'."""
    if not table_exists:
        return "TABLE_NOT_EXISTS"
    if row_count == 0:
        return "NO_DATA"
    if total_orders == 0 and total_quantity == 0 and total_spending == 0:
        return "HAS_DATA_ZERO"
    return "HAS_DATA"


def _to_json_safe(val):
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, (date, datetime)):
        return val.isoformat()
    return val


def fetch_dashboard_payload(
    secret: dict,
    schema: str,
    table: str,
    selected_date: str | None = None,
) -> dict:
    """Truy vấn OLAP PostgreSQL và trả về JSON đầy đủ cho giao diện Dashboard."""
    host = secret["host"]
    port = int(secret.get("port", 5432))
    dbname = secret.get("dbname", "dwh")
    full_table = f'"{schema}"."{table}"'
    queried_at = datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S (UTC+7)")

    conn = psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=secret["username"],
        password=secret["password"],
        sslmode="require",
        connect_timeout=10,
    )
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # 1. Kiểm tra bảng đã tồn tại chưa
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = %s
                ) AS exists;
                """,
                (schema, table),
            )
            table_exists = bool(cur.fetchone()["exists"])

            if not table_exists:
                return {
                    "state": "TABLE_NOT_EXISTS",
                    "table_exists": False,
                    "schema": schema,
                    "table": table,
                    "db_host": host,
                    "dbname": dbname,
                    "selected_date": selected_date or "ALL",
                    "queried_at": queried_at,
                    "summary": {
                        "row_count": 0,
                        "customer_count": None,
                        "total_orders": None,
                        "total_quantity": None,
                        "total_spending": None,
                    },
                    "rows": [],
                }

            # 2. Truy vấn dữ liệu theo filter business_date (nếu có)
            where_clause = ""
            params: tuple = ()
            if selected_date and selected_date != "ALL":
                where_clause = 'WHERE "business_date" = %s'
                params = (selected_date,)

            cur.execute(
                f"""
                SELECT
                    COUNT(*) AS row_count,
                    COUNT(DISTINCT "customer_id") AS customer_count,
                    COALESCE(SUM("total_orders"), 0) AS total_orders,
                    COALESCE(SUM("total_quantity"), 0) AS total_quantity,
                    COALESCE(SUM("total_spending"), 0) AS total_spending
                FROM {full_table}
                {where_clause};
                """,
                params,
            )
            agg = cur.fetchone()
            row_count = int(agg["row_count"])
            customer_count = int(agg["customer_count"])
            total_orders = int(agg["total_orders"])
            total_quantity = int(agg["total_quantity"])
            total_spending = float(agg["total_spending"])

            state = classify_report_state(
                table_exists=True,
                row_count=row_count,
                total_orders=total_orders,
                total_quantity=total_quantity,
                total_spending=total_spending,
            )

            # Nếu chưa có dữ liệu -> trả về None cho các KPI để UI phân biệt rõ với số 0
            if state == "NO_DATA":
                summary = {
                    "row_count": 0,
                    "customer_count": None,
                    "total_orders": None,
                    "total_quantity": None,
                    "total_spending": None,
                }
                rows = []
            else:
                summary = {
                    "row_count": row_count,
                    "customer_count": customer_count,
                    "total_orders": total_orders,
                    "total_quantity": total_quantity,
                    "total_spending": total_spending,
                }
                cur.execute(
                    f"""
                    SELECT
                        "business_date",
                        "customer_id",
                        "customer_name",
                        "total_orders",
                        "total_quantity",
                        "total_spending"
                    FROM {full_table}
                    {where_clause}
                    ORDER BY "business_date" DESC, "total_spending" DESC, "customer_id" ASC
                    LIMIT 200;
                    """,
                    params,
                )
                rows = [
                    {k: _to_json_safe(v) for k, v in dict(r).items()}
                    for r in cur.fetchall()
                ]

            return {
                "state": state,
                "table_exists": True,
                "schema": schema,
                "table": table,
                "db_host": host,
                "dbname": dbname,
                "selected_date": selected_date or "ALL",
                "queried_at": queried_at,
                "summary": summary,
                "rows": rows,
            }
    finally:
        conn.close()


def fetch_source_transactions_payload(
    secret: dict,
    schema: str,
    table: str,
    selected_date: str | None = None,
    customer_id: str | None = None,
) -> dict:
    """Truy vấn bảng giao dịch nguồn trên RDS MySQL (`t24.sale_transactions`) để đối chiếu từng giao dịch."""
    host = secret["host"]
    port = int(secret.get("port", 3306))
    dbname = schema or secret.get("dbname", "t24")
    queried_at = datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S (UTC+7)")
    clean_customer_id = (customer_id or "").strip()

    conn = pymysql.connect(
        host=host,
        port=port,
        user=secret["username"],
        password=secret["password"],
        database=dbname,
        charset="utf8mb4",
        connect_timeout=10,
        read_timeout=15,
        cursorclass=DictCursor,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s;
                """,
                (dbname, table),
            )
            table_exists = int(cur.fetchone()["cnt"]) > 0

            if not table_exists:
                return {
                    "state": "TABLE_NOT_EXISTS",
                    "table_exists": False,
                    "schema": dbname,
                    "table": table,
                    "db_host": host,
                    "dbname": dbname,
                    "selected_date": selected_date or "ALL",
                    "customer_id": clean_customer_id,
                    "queried_at": queried_at,
                    "summary": {
                        "row_count": 0,
                        "customer_count": None,
                        "total_orders": None,
                        "total_quantity": None,
                        "total_spending": None,
                    },
                    "rows": [],
                }

            conditions: list[str] = []
            params: list = []

            if selected_date and selected_date != "ALL":
                start_dt = datetime.strptime(selected_date, "%Y-%m-%d").date()
                next_dt = start_dt + timedelta(days=1)
                conditions.append("transaction_time >= %s AND transaction_time < %s")
                params.extend(
                    [f"{start_dt.isoformat()} 00:00:00", f"{next_dt.isoformat()} 00:00:00"]
                )

            if clean_customer_id:
                conditions.append("UPPER(customer_id) LIKE UPPER(%s)")
                params.append(f"%{clean_customer_id}%")

            where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""

            cur.execute(
                f"""
                SELECT
                    COUNT(*) AS row_count,
                    COUNT(DISTINCT customer_id) AS customer_count,
                    COALESCE(SUM(quantity), 0) AS total_quantity,
                    COALESCE(SUM(total), 0) AS total_spending
                FROM `{table}`
                {where_clause};
                """,
                tuple(params),
            )
            agg = cur.fetchone()
            row_count = int(agg["row_count"])
            customer_count = int(agg["customer_count"])
            total_quantity = int(agg["total_quantity"])
            total_spending = float(agg["total_spending"])

            state = classify_report_state(
                table_exists=True,
                row_count=row_count,
                total_orders=row_count,
                total_quantity=total_quantity,
                total_spending=total_spending,
            )

            if state == "NO_DATA":
                summary = {
                    "row_count": 0,
                    "customer_count": None,
                    "total_orders": None,
                    "total_quantity": None,
                    "total_spending": None,
                }
                rows = []
            else:
                summary = {
                    "row_count": row_count,
                    "customer_count": customer_count,
                    "total_orders": row_count,
                    "total_quantity": total_quantity,
                    "total_spending": total_spending,
                }
                cur.execute(
                    f"""
                    SELECT
                        id,
                        customer_id,
                        customer_name,
                        product_code,
                        quantity,
                        total,
                        transaction_time,
                        created_at
                    FROM `{table}`
                    {where_clause}
                    ORDER BY transaction_time DESC, id DESC
                    LIMIT 500;
                    """,
                    tuple(params),
                )
                rows = [
                    {k: _to_json_safe(v) for k, v in r.items()}
                    for r in cur.fetchall()
                ]

            return {
                "state": state,
                "table_exists": True,
                "schema": dbname,
                "table": table,
                "db_host": host,
                "dbname": dbname,
                "selected_date": selected_date or "ALL",
                "customer_id": clean_customer_id,
                "queried_at": queried_at,
                "summary": summary,
                "rows": rows,
            }
    finally:
        conn.close()


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>OLAP Sales Dashboard — Customer Daily Sales</title>
  <style>
    :root {
      --bg: #f4f6f9;
      --surface: #ffffff;
      --surface-soft: #f8fafc;
      --border: #e2e8f0;
      --border-strong: #cbd5e1;
      --text: #0f172a;
      --text-secondary: #475569;
      --muted: #64748b;
      --primary: #2563eb;
      --primary-hover: #1d4ed8;
      --primary-soft: #eff6ff;

      --emerald: #059669;
      --emerald-bg: #ecfdf5;
      --emerald-border: #a7f3d0;

      --amber: #b45309;
      --amber-bg: #fffbeb;
      --amber-border: #fde68a;

      --sky: #0369a1;
      --sky-bg: #f0f9ff;
      --sky-border: #bae6fd;

      --rose: #be123c;
      --rose-bg: #fff1f2;
      --rose-border: #fecdd3;

      --violet: #7c3aed;
      --violet-bg: #f5f3ff;

      --shadow-sm: 0 1px 2px rgba(15, 23, 42, 0.05);
      --shadow-md: 0 4px 12px rgba(15, 23, 42, 0.06), 0 1px 3px rgba(15, 23, 42, 0.04);
      --radius: 14px;
    }

    * { box-sizing: border-box; margin: 0; padding: 0; }

    body {
      font-family: "Inter", "Segoe UI", system-ui, -apple-system, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
      -webkit-font-smoothing: antialiased;
    }

    /* Top Header Bar */
    .topbar {
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
      z-index: 20;
      box-shadow: var(--shadow-sm);
    }
    .topbar-inner {
      max-width: 1280px;
      margin: 0 auto;
      padding: 14px 24px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 14px;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 12px;
    }
    .brand-icon {
      width: 40px;
      height: 40px;
      border-radius: 10px;
      background: linear-gradient(135deg, #2563eb, #3b82f6);
      color: #ffffff;
      display: flex;
      align-items: center;
      justify-content: center;
      box-shadow: 0 2px 8px rgba(37, 99, 235, 0.25);
      flex-shrink: 0;
    }
    .brand h1 {
      font-size: 1.15rem;
      font-weight: 700;
      color: var(--text);
      letter-spacing: -0.015em;
    }
    .brand-sub {
      display: flex;
      align-items: center;
      gap: 8px;
      font-size: 0.8rem;
      color: var(--muted);
      margin-top: 2px;
    }
    .db-pill {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      background: var(--surface-soft);
      border: 1px solid var(--border);
      border-radius: 999px;
      padding: 2px 10px;
      font-size: 0.76rem;
      color: var(--text-secondary);
      font-weight: 500;
    }
    .db-pill .live-dot {
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: #10b981;
    }

    /* Controls */
    .controls {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 10px;
    }
    select, input[type="date"], input[type="search"] {
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border-strong);
      border-radius: 9px;
      padding: 8px 12px;
      font-size: 0.86rem;
      font-family: inherit;
      outline: none;
      transition: border-color 0.15s, box-shadow 0.15s;
    }
    select:focus, input[type="date"]:focus, input[type="search"]:focus {
      border-color: var(--primary);
      box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.12);
    }

    /* Toggle Switch */
    .switch-wrap {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      background: var(--surface-soft);
      border: 1px solid var(--border);
      border-radius: 9px;
      padding: 7px 12px;
      font-size: 0.84rem;
      color: var(--text-secondary);
      font-weight: 500;
      cursor: pointer;
      user-select: none;
    }
    .switch-wrap input {
      accent-color: var(--primary);
      width: 15px;
      height: 15px;
      cursor: pointer;
    }
    .pulse-dot {
      display: none;
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: #10b981;
      animation: pulse 1.6s infinite;
    }
    .switch-wrap.active .pulse-dot { display: inline-block; }
    @keyframes pulse {
      0%, 100% { opacity: 1; transform: scale(1); }
      50% { opacity: 0.4; transform: scale(1.25); }
    }

    button.btn-primary {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      background: var(--primary);
      color: #ffffff;
      border: none;
      border-radius: 9px;
      padding: 9px 15px;
      font-size: 0.86rem;
      font-weight: 600;
      font-family: inherit;
      cursor: pointer;
      box-shadow: 0 1px 2px rgba(37, 99, 235, 0.25);
      transition: background 0.15s, transform 0.1s;
    }
    button.btn-primary:hover { background: var(--primary-hover); }
    button.btn-primary:active { transform: translateY(1px); }
    button.btn-primary:disabled { opacity: 0.65; cursor: wait; }

    /* Main Content */
    .container {
      max-width: 1280px;
      margin: 0 auto;
      padding: 24px;
    }

    /* Status Banner */
    .banner {
      background: var(--surface);
      border: 1px solid var(--border);
      border-left: 4px solid var(--primary);
      border-radius: var(--radius);
      padding: 16px 20px;
      margin-bottom: 22px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 14px;
      box-shadow: var(--shadow-sm);
    }
    .banner-left {
      display: flex;
      align-items: flex-start;
      gap: 14px;
      flex: 1;
      min-width: 260px;
    }
    .banner-icon {
      width: 38px;
      height: 38px;
      border-radius: 10px;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-shrink: 0;
      font-size: 1.15rem;
    }
    .banner-title { font-weight: 700; font-size: 0.96rem; color: var(--text); }
    .banner-desc { color: var(--text-secondary); font-size: 0.86rem; margin-top: 2px; }
    .status-badge {
      padding: 5px 12px;
      border-radius: 999px;
      font-size: 0.76rem;
      font-weight: 700;
      letter-spacing: 0.03em;
      text-transform: uppercase;
      white-space: nowrap;
    }

    .banner.no-data {
      background: var(--amber-bg);
      border-color: var(--amber-border);
      border-left-color: #d97706;
    }
    .banner.no-data .banner-icon { background: #fef3c7; color: var(--amber); }
    .banner.no-data .banner-title { color: #92400e; }
    .banner.no-data .status-badge { background: #fef3c7; color: #92400e; border: 1px solid #fcd34d; }

    .banner.has-data {
      background: var(--emerald-bg);
      border-color: var(--emerald-border);
      border-left-color: var(--emerald);
    }
    .banner.has-data .banner-icon { background: #d1fae5; color: var(--emerald); }
    .banner.has-data .banner-title { color: #065f46; }
    .banner.has-data .status-badge { background: #d1fae5; color: #065f46; border: 1px solid #6ee7b7; }

    .banner.has-zero {
      background: var(--sky-bg);
      border-color: var(--sky-border);
      border-left-color: var(--sky);
    }
    .banner.has-zero .banner-icon { background: #e0f2fe; color: var(--sky); }
    .banner.has-zero .banner-title { color: #075985; }
    .banner.has-zero .status-badge { background: #e0f2fe; color: #075985; border: 1px solid #7dd3fc; }

    .banner.error {
      background: var(--rose-bg);
      border-color: var(--rose-border);
      border-left-color: var(--rose);
    }
    .banner.error .banner-icon { background: #ffe4e6; color: var(--rose); }
    .banner.error .banner-title { color: #9f1239; }
    .banner.error .status-badge { background: #ffe4e6; color: #9f1239; border: 1px solid #fda4af; }

    .banner.hidden { display: none; }

    .date-filter {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      background: var(--surface-soft);
      border: 1px solid var(--border);
      border-radius: 9px;
      padding: 4px 6px 4px 12px;
    }
    .date-filter label {
      font-size: 0.82rem;
      font-weight: 600;
      color: var(--text-secondary);
      white-space: nowrap;
    }
    .date-filter input[type="date"] {
      border: none;
      background: var(--surface);
      padding: 5px 8px;
      border-radius: 7px;
      box-shadow: var(--shadow-sm);
    }
    button.btn-ghost {
      background: transparent;
      color: var(--muted);
      border: none;
      border-radius: 7px;
      padding: 5px 9px;
      font-size: 0.8rem;
      font-weight: 600;
      font-family: inherit;
      cursor: pointer;
    }
    button.btn-ghost:hover {
      background: #e2e8f0;
      color: var(--text);
    }

    /* KPI Cards */
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 16px;
      margin-bottom: 24px;
    }
    .kpi-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px 20px;
      box-shadow: var(--shadow-sm);
      transition: box-shadow 0.2s, transform 0.15s;
    }
    .kpi-card:hover {
      box-shadow: var(--shadow-md);
      transform: translateY(-1px);
    }
    .kpi-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 10px;
    }
    .kpi-label {
      color: var(--muted);
      font-size: 0.82rem;
      font-weight: 600;
    }
    .kpi-icon {
      width: 34px;
      height: 34px;
      border-radius: 9px;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    .kpi-icon.green { background: var(--emerald-bg); color: var(--emerald); }
    .kpi-icon.blue { background: var(--primary-soft); color: var(--primary); }
    .kpi-icon.violet { background: var(--violet-bg); color: var(--violet); }
    .kpi-icon.amber { background: var(--amber-bg); color: #d97706; }

    .kpi-value {
      font-size: 1.7rem;
      font-weight: 800;
      color: var(--text);
      font-variant-numeric: tabular-nums;
      letter-spacing: -0.02em;
    }
    .kpi-value.empty {
      color: #d97706;
      font-weight: 700;
    }
    .kpi-value.zero {
      color: var(--sky);
    }
    .kpi-sub {
      display: inline-block;
      margin-top: 8px;
      font-size: 0.78rem;
      color: var(--muted);
      background: var(--surface-soft);
      border: 1px solid var(--border);
      padding: 2px 8px;
      border-radius: 6px;
    }
    .kpi-sub.empty {
      color: #92400e;
      background: var(--amber-bg);
      border-color: var(--amber-border);
    }
    .kpi-sub.zero {
      color: #075985;
      background: var(--sky-bg);
      border-color: var(--sky-border);
    }

    /* Panels */
    .panel {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 20px 22px;
      margin-bottom: 22px;
      box-shadow: var(--shadow-sm);
    }
    .panel-header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      margin-bottom: 18px;
      padding-bottom: 12px;
      border-bottom: 1px solid var(--border);
    }
    .panel-title {
      font-size: 1.02rem;
      font-weight: 700;
      color: var(--text);
    }
    .panel-meta {
      font-size: 0.8rem;
      color: var(--muted);
      font-weight: 500;
    }

    /* Horizontal Bar Chart */
    .bar-list { display: flex; flex-direction: column; gap: 12px; }
    .bar-row {
      display: grid;
      grid-template-columns: 32px 200px 1fr 170px;
      align-items: center;
      gap: 12px;
      font-size: 0.88rem;
    }
    .rank-badge {
      width: 26px;
      height: 26px;
      border-radius: 7px;
      background: var(--surface-soft);
      border: 1px solid var(--border);
      color: var(--text-secondary);
      font-size: 0.76rem;
      font-weight: 700;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    .rank-badge.top1 { background: #fef3c7; border-color: #fcd34d; color: #92400e; }
    .rank-badge.top2 { background: #e2e8f0; border-color: #cbd5e1; color: #334155; }
    .rank-badge.top3 { background: #ffedd5; border-color: #fdba74; color: #9a3412; }

    .bar-name {
      font-weight: 600;
      color: var(--text);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .bar-name small {
      display: block;
      font-size: 0.74rem;
      font-weight: 500;
      color: var(--muted);
    }
    .bar-track {
      background: #f1f5f9;
      height: 12px;
      border-radius: 999px;
      overflow: hidden;
    }
    .bar-fill {
      background: linear-gradient(90deg, #3b82f6, #2563eb);
      height: 100%;
      border-radius: 999px;
      transition: width 0.4s ease;
    }
    .bar-val {
      text-align: right;
      font-variant-numeric: tabular-nums;
      font-weight: 700;
      color: var(--text);
    }
    .bar-val small {
      display: block;
      font-size: 0.74rem;
      font-weight: 500;
      color: var(--muted);
    }

    /* Data Table */
    .table-wrap { overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; font-size: 0.88rem; }
    thead th {
      background: var(--surface-soft);
      color: var(--muted);
      font-weight: 700;
      font-size: 0.75rem;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      padding: 11px 14px;
      text-align: left;
      border-bottom: 1px solid var(--border);
      white-space: nowrap;
    }
    tbody td {
      padding: 12px 14px;
      border-bottom: 1px solid #f1f5f9;
      color: var(--text-secondary);
    }
    tbody tr:hover { background: #f8fafc; }
    tbody tr:last-child td { border-bottom: none; }
    td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
    td.money { font-weight: 700; color: var(--text); }
    .date-pill {
      display: inline-block;
      background: var(--primary-soft);
      color: var(--primary);
      font-weight: 600;
      font-size: 0.8rem;
      padding: 2px 9px;
      border-radius: 6px;
      font-variant-numeric: tabular-nums;
    }
    .code-pill {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      background: #f1f5f9;
      color: #334155;
      padding: 2px 7px;
      border-radius: 6px;
      font-size: 0.8rem;
      font-weight: 600;
    }

    /* Empty State */
    .empty-box {
      text-align: center;
      padding: 40px 20px;
      color: var(--muted);
      background: var(--surface-soft);
      border: 1px dashed var(--border-strong);
      border-radius: 12px;
    }
    .empty-box .empty-icon {
      width: 48px;
      height: 48px;
      margin: 0 auto 12px;
      border-radius: 12px;
      background: #fef3c7;
      color: #d97706;
      display: flex;
      align-items: center;
      justify-content: center;
    }
    .empty-box strong {
      color: var(--text);
      font-size: 0.98rem;
      display: block;
      margin-bottom: 6px;
    }
    .empty-box p {
      max-width: 520px;
      margin: 0 auto;
      font-size: 0.86rem;
    }

    footer {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      gap: 10px;
      color: var(--muted);
      font-size: 0.8rem;
      padding: 6px 4px 20px;
    }

    code {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      background: rgba(15, 23, 42, 0.06);
      padding: 2px 6px;
      border-radius: 5px;
      font-size: 0.82rem;
      color: var(--primary);
    }

    /* Tabs Navigation */
    .tab-nav {
      display: inline-flex;
      background: var(--surface-soft);
      border: 1px solid var(--border);
      border-radius: 11px;
      padding: 4px;
      gap: 4px;
    }
    .tab-btn {
      display: inline-flex;
      align-items: center;
      gap: 7px;
      background: transparent;
      color: var(--text-secondary);
      border: none;
      border-radius: 8px;
      padding: 8px 14px;
      font-size: 0.86rem;
      font-weight: 600;
      font-family: inherit;
      cursor: pointer;
      transition: background 0.15s, color 0.15s, box-shadow 0.15s;
    }
    .tab-btn:hover { color: var(--text); background: rgba(15, 23, 42, 0.04); }
    .tab-btn.active {
      background: var(--surface);
      color: var(--primary);
      box-shadow: var(--shadow-sm);
    }
    .tab-panel { display: none; }
    .tab-panel.active { display: block; }

    /* Filter Bar inside each tab */
    .filter-bar {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 14px 18px;
      margin-bottom: 20px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      box-shadow: var(--shadow-sm);
    }
    .filter-group {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 10px;
    }
    .text-filter {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      background: var(--surface-soft);
      border: 1px solid var(--border);
      border-radius: 9px;
      padding: 4px 6px 4px 12px;
    }
    .text-filter label {
      font-size: 0.82rem;
      font-weight: 600;
      color: var(--text-secondary);
      white-space: nowrap;
    }
    .text-filter input[type="text"] {
      border: none;
      background: var(--surface);
      color: var(--text);
      padding: 6px 10px;
      border-radius: 7px;
      font-size: 0.86rem;
      font-family: inherit;
      width: 170px;
      outline: none;
      box-shadow: var(--shadow-sm);
    }
    .text-filter input[type="text"]:focus {
      box-shadow: 0 0 0 2px rgba(37, 99, 235, 0.2);
    }
    .code-pill.clickable {
      cursor: pointer;
      border: 1px solid transparent;
      transition: background 0.15s, border-color 0.15s, color 0.15s;
    }
    .code-pill.clickable:hover {
      background: var(--primary-soft);
      border-color: #bfdbfe;
      color: var(--primary);
    }
    .prod-pill {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      background: var(--violet-bg);
      color: var(--violet);
      padding: 2px 8px;
      border-radius: 6px;
      font-size: 0.8rem;
      font-weight: 600;
    }

    /* Top Loading Progress Bar */
    .top-loader {
      position: fixed;
      top: 0;
      left: 0;
      width: 100%;
      height: 3px;
      z-index: 100;
      overflow: hidden;
      opacity: 0;
      pointer-events: none;
      transition: opacity 0.2s ease;
      background: rgba(37, 99, 235, 0.12);
    }
    .top-loader.active { opacity: 1; }
    .top-loader-bar {
      width: 45%;
      height: 100%;
      background: linear-gradient(90deg, #60a5fa, #2563eb, #60a5fa);
      border-radius: 999px;
      animation: topSlide 1s infinite ease-in-out;
    }
    @keyframes topSlide {
      0% { transform: translateX(-100%); }
      100% { transform: translateX(320%); }
    }

    /* Reload Overlay & Reveal Animation */
    .tab-content-wrap {
      position: relative;
      transition: opacity 0.22s ease, filter 0.22s ease;
    }
    .tab-content-wrap.is-loading {
      opacity: 0.35;
      filter: blur(1.2px);
      pointer-events: none;
    }
    .reload-overlay {
      display: none;
      position: fixed;
      top: 50%;
      left: 50%;
      transform: translate(-50%, -50%);
      z-index: 60;
      background: rgba(255, 255, 255, 0.96);
      border: 1px solid var(--border);
      box-shadow: 0 16px 36px rgba(15, 23, 42, 0.14);
      border-radius: 14px;
      padding: 14px 22px;
      align-items: center;
      gap: 12px;
      font-size: 0.9rem;
      font-weight: 600;
      color: var(--text);
    }
    .reload-overlay.active { display: inline-flex; animation: popIn 0.18s ease; }
    .spinner {
      width: 20px;
      height: 20px;
      border: 2.5px solid #dbeafe;
      border-top-color: var(--primary);
      border-radius: 50%;
      animation: spin 0.7s linear infinite;
    }
    @keyframes spin { to { transform: rotate(360deg); } }
    @keyframes popIn {
      from { opacity: 0; transform: translate(-50%, -46%) scale(0.96); }
      to { opacity: 1; transform: translate(-50%, -50%) scale(1); }
    }
    .tab-content-wrap.just-loaded {
      animation: contentReveal 0.36s cubic-bezier(0.22, 1, 0.36, 1);
    }
    @keyframes contentReveal {
      from { opacity: 0.35; transform: translateY(10px); }
      to { opacity: 1; transform: translateY(0); }
    }
    .tab-content-wrap.just-loaded .kpi-card {
      animation: kpiFlash 0.65s ease;
    }
    @keyframes kpiFlash {
      0% { border-color: #93c5fd; box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.14); }
      100% { border-color: var(--border); box-shadow: var(--shadow-sm); }
    }
    .btn-spin { animation: spin 0.75s linear infinite; }

    /* Custom Modern Calendar Datepicker */
    .dp-wrap {
      position: relative;
      display: inline-flex;
      align-items: center;
    }
    .dp-trigger {
      display: inline-flex;
      align-items: center;
      gap: 9px;
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border-strong);
      border-radius: 10px;
      padding: 8px 13px;
      font-size: 0.86rem;
      font-weight: 600;
      font-family: inherit;
      cursor: pointer;
      min-width: 190px;
      justify-content: space-between;
      box-shadow: var(--shadow-sm);
      transition: border-color 0.15s, box-shadow 0.15s, background 0.15s;
    }
    .dp-trigger:hover {
      border-color: #94a3b8;
      background: #fafcff;
    }
    .dp-wrap.open .dp-trigger,
    .dp-trigger:focus {
      outline: none;
      border-color: var(--primary);
      box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.14);
    }
    .dp-trigger-left {
      display: inline-flex;
      align-items: center;
      gap: 8px;
    }
    .dp-cal-icon { color: var(--primary); display: inline-flex; }
    .dp-chevron {
      color: var(--muted);
      transition: transform 0.2s ease;
      display: inline-flex;
    }
    .dp-wrap.open .dp-chevron { transform: rotate(180deg); color: var(--primary); }
    .dp-label-muted { color: var(--muted); font-weight: 500; }

    .dp-popover {
      display: none;
      position: absolute;
      top: calc(100% + 8px);
      left: 0;
      z-index: 50;
      width: 296px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 14px;
      box-shadow: 0 18px 40px rgba(15, 23, 42, 0.14), 0 4px 12px rgba(15, 23, 42, 0.06);
    }
    .dp-wrap.open .dp-popover {
      display: block;
      animation: dpOpen 0.16s cubic-bezier(0.22, 1, 0.36, 1);
    }
    @keyframes dpOpen {
      from { opacity: 0; transform: translateY(-6px) scale(0.98); }
      to { opacity: 1; transform: translateY(0) scale(1); }
    }
    .dp-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 12px;
    }
    .dp-month-title {
      font-size: 0.92rem;
      font-weight: 700;
      color: var(--text);
    }
    .dp-nav-btn {
      width: 30px;
      height: 30px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--text-secondary);
      display: inline-flex;
      align-items: center;
      justify-content: center;
      cursor: pointer;
      transition: background 0.15s, color 0.15s, border-color 0.15s;
    }
    .dp-nav-btn:hover {
      background: var(--primary-soft);
      border-color: #bfdbfe;
      color: var(--primary);
    }
    .dp-weekdays {
      display: grid;
      grid-template-columns: repeat(7, 1fr);
      text-align: center;
      font-size: 0.72rem;
      font-weight: 700;
      color: var(--muted);
      margin-bottom: 6px;
    }
    .dp-grid {
      display: grid;
      grid-template-columns: repeat(7, 1fr);
      gap: 3px;
    }
    .dp-day {
      height: 34px;
      border-radius: 9px;
      border: 1px solid transparent;
      background: transparent;
      color: var(--text);
      font-size: 0.84rem;
      font-weight: 500;
      font-family: inherit;
      cursor: pointer;
      transition: background 0.12s, color 0.12s, transform 0.1s;
    }
    .dp-day:hover {
      background: var(--primary-soft);
      color: var(--primary);
    }
    .dp-day.other-month { color: #cbd5e1; }
    .dp-day.today {
      border-color: #93c5fd;
      color: var(--primary);
      font-weight: 700;
    }
    .dp-day.selected {
      background: var(--primary);
      color: #ffffff;
      font-weight: 700;
      box-shadow: 0 3px 10px rgba(37, 99, 235, 0.35);
    }
    .dp-day.selected:hover { background: var(--primary-hover); color: #ffffff; }
    .dp-footer {
      display: flex;
      justify-content: space-between;
      gap: 6px;
      margin-top: 12px;
      padding-top: 10px;
      border-top: 1px solid var(--border);
    }
    .dp-quick-btn {
      flex: 1;
      background: var(--surface-soft);
      border: 1px solid var(--border);
      color: var(--text-secondary);
      border-radius: 8px;
      padding: 6px 8px;
      font-size: 0.76rem;
      font-weight: 600;
      font-family: inherit;
      cursor: pointer;
      transition: background 0.15s, color 0.15s, border-color 0.15s;
    }
    .dp-quick-btn:hover {
      background: var(--primary-soft);
      border-color: #bfdbfe;
      color: var(--primary);
    }

    @media (max-width: 720px) {
      .bar-row { grid-template-columns: 28px 130px 1fr 110px; gap: 8px; }
      .container { padding: 16px; }
    }
  </style>
</head>
<body>
  <div class="top-loader" id="top-loader"><div class="top-loader-bar"></div></div>
  <div class="reload-overlay" id="reload-overlay">
    <div class="spinner"></div>
    <span id="reload-overlay-text">Đang tải dữ liệu...</span>
  </div>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand">
        <div class="brand-icon" aria-hidden="true">
          <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
            <path d="M3 3v18h18"/><path d="M18 17V9"/><path d="M13 17V5"/><path d="M8 17v-3"/>
          </svg>
        </div>
        <div>
          <h1>Data Pipeline Demo Dashboard</h1>
          <div class="brand-sub">
            <span class="db-pill"><span class="live-dot"></span><span id="db-info">Đang kết nối...</span></span>
          </div>
        </div>
      </div>

      <nav class="tab-nav" role="tablist">
        <button type="button" class="tab-btn active" id="tab-btn-olap" data-tab="olap" role="tab">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">
            <path d="M3 3v18h18"/><path d="M18 17V9"/><path d="M13 17V5"/><path d="M8 17v-3"/>
          </svg>
          Báo cáo OLAP (PostgreSQL)
        </button>
        <button type="button" class="tab-btn" id="tab-btn-source" data-tab="source" role="tab">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">
            <ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14a9 3 0 0 0 18 0V5"/><path d="M3 12a9 3 0 0 0 18 0"/>
          </svg>
          Giao dịch nguồn (MySQL)
        </button>
      </nav>
    </div>
  </header>

  <main class="container">
    <!-- ==================== TAB 1: OLAP (POSTGRESQL) ==================== -->
    <div id="tab-olap" class="tab-panel active">
      <div class="filter-bar">
        <div class="filter-group">
          <div class="date-filter">
            <label>Ngày báo cáo</label>
            <div class="dp-wrap" id="olap-dp"></div>
          </div>
        </div>
        <button class="btn-primary" id="refresh-btn">
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round">
            <circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/>
          </svg>
          Xem báo cáo
        </button>
      </div>

      <div class="tab-content-wrap" id="olap-content">
      <div id="status-banner" class="banner no-data">
        <div class="banner-left">
          <div class="banner-icon" id="banner-icon">⏳</div>
          <div>
            <div class="banner-title" id="banner-title">Đang tải dữ liệu từ OLAP PostgreSQL...</div>
            <div class="banner-desc" id="banner-desc">Vui lòng chờ trong giây lát.</div>
          </div>
        </div>
        <span class="status-badge" id="status-badge">Đang kiểm tra</span>
      </div>

      <section class="kpi-grid">
        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Tổng doanh thu (VND)</span>
            <div class="kpi-icon green" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <line x1="12" y1="1" x2="12" y2="23"/><path d="M17 5H9.5a3.5 3.5 0 0 0 0 7h5a3.5 3.5 0 0 1 0 7H6"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="kpi-spending">—</div>
          <span class="kpi-sub" id="kpi-spending-sub">Chờ dữ liệu</span>
        </div>

        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Tổng đơn hàng</span>
            <div class="kpi-icon blue" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <path d="M6 2 3 6v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V6l-3-4Z"/><path d="M3 6h18"/><path d="M16 10a4 4 0 0 1-8 0"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="kpi-orders">—</div>
          <span class="kpi-sub" id="kpi-orders-sub">Chờ dữ liệu</span>
        </div>

        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Tổng số lượng sản phẩm</span>
            <div class="kpi-icon violet" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <path d="M21 16V8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16z"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="kpi-quantity">—</div>
          <span class="kpi-sub" id="kpi-quantity-sub">Chờ dữ liệu</span>
        </div>

        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Số khách hàng</span>
            <div class="kpi-icon amber" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M22 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="kpi-customers">—</div>
          <span class="kpi-sub" id="kpi-customers-sub">Chờ dữ liệu</span>
        </div>
      </section>

      <section class="panel">
        <div class="panel-header">
          <div>
            <div class="panel-title">Top 10 khách hàng theo doanh thu</div>
          </div>
          <span class="panel-meta" id="chart-meta">0 khách hàng</span>
        </div>
        <div id="chart-area"></div>
      </section>

      <section class="panel">
        <div class="panel-header">
          <div>
            <div class="panel-title">Chi tiết báo cáo OLAP</div>
            <span class="panel-meta" id="table-meta">0 bản ghi (bấm vào Mã KH để đối chiếu giao dịch nguồn)</span>
          </div>
          <input type="search" id="search-input" placeholder="Tìm theo mã hoặc tên khách hàng..." />
        </div>
        <div id="table-area"></div>
      </section>
      </div>
    </div>

    <!-- ==================== TAB 2: SOURCE TRANSACTIONS (MYSQL OLTP) ==================== -->
    <div id="tab-source" class="tab-panel">
      <div class="filter-bar">
        <div class="filter-group">
          <div class="date-filter">
            <label>Ngày giao dịch</label>
            <div class="dp-wrap" id="src-dp"></div>
          </div>
          <div class="text-filter">
            <label for="src-customer-id">Customer ID</label>
            <input type="text" id="src-customer-id" placeholder="VD: CUST-001" />
            <button type="button" class="btn-ghost" id="src-clear-cust-btn" hidden>Xóa</button>
          </div>
        </div>
        <button class="btn-primary" id="src-refresh-btn">
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round">
            <circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/>
          </svg>
          Xem giao dịch
        </button>
      </div>

      <div class="tab-content-wrap" id="source-content">
      <div id="src-status-banner" class="banner no-data">
        <div class="banner-left">
          <div class="banner-icon" id="src-banner-icon">⏳</div>
          <div>
            <div class="banner-title" id="src-banner-title">Chưa tải dữ liệu giao dịch nguồn</div>
            <div class="banner-desc" id="src-banner-desc">Chọn ngày giao dịch / Customer ID rồi bấm Xem giao dịch.</div>
          </div>
        </div>
        <span class="status-badge" id="src-status-badge">Sẵn sàng</span>
      </div>

      <section class="kpi-grid">
        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Tổng tiền giao dịch (VND)</span>
            <div class="kpi-icon green" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <line x1="12" y1="1" x2="12" y2="23"/><path d="M17 5H9.5a3.5 3.5 0 0 0 0 7h5a3.5 3.5 0 0 1 0 7H6"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="src-kpi-spending">—</div>
          <span class="kpi-sub" id="src-kpi-spending-sub">Chờ truy vấn</span>
        </div>

        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Tổng số giao dịch</span>
            <div class="kpi-icon blue" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <path d="M6 2 3 6v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V6l-3-4Z"/><path d="M3 6h18"/><path d="M16 10a4 4 0 0 1-8 0"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="src-kpi-orders">—</div>
          <span class="kpi-sub" id="src-kpi-orders-sub">Chờ truy vấn</span>
        </div>

        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Tổng số lượng sản phẩm</span>
            <div class="kpi-icon violet" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <path d="M21 16V8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16z"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="src-kpi-quantity">—</div>
          <span class="kpi-sub" id="src-kpi-quantity-sub">Chờ truy vấn</span>
        </div>

        <div class="kpi-card">
          <div class="kpi-top">
            <span class="kpi-label">Số khách hàng</span>
            <div class="kpi-icon amber" aria-hidden="true">
              <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
                <path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M22 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/>
              </svg>
            </div>
          </div>
          <div class="kpi-value" id="src-kpi-customers">—</div>
          <span class="kpi-sub" id="src-kpi-customers-sub">Chờ truy vấn</span>
        </div>
      </section>

      <section class="panel">
        <div class="panel-header">
          <div>
            <div class="panel-title">Danh sách từng giao dịch nguồn (t24.sale_transactions)</div>
            <span class="panel-meta" id="src-table-meta">0 giao dịch</span>
          </div>
        </div>
        <div id="src-table-area"></div>
      </section>
      </div>
    </div>

    <footer>
      <div id="footer-left">Nguồn dữ liệu: AWS RDS</div>
      <div id="footer-right">Lần truy vấn gần nhất: —</div>
    </footer>
  </main>

  <script>
    const fmtInt = new Intl.NumberFormat("vi-VN");
    const fmtMoney = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 0 });

    const refreshBtn = document.getElementById("refresh-btn");
    const searchInput = document.getElementById("search-input");
    const topLoader = document.getElementById("top-loader");
    const reloadOverlay = document.getElementById("reload-overlay");
    const reloadOverlayText = document.getElementById("reload-overlay-text");
    const olapContent = document.getElementById("olap-content");
    const sourceContent = document.getElementById("source-content");

    function toIsoDate(d) {
      const y = d.getFullYear();
      const m = String(d.getMonth() + 1).padStart(2, "0");
      const day = String(d.getDate()).padStart(2, "0");
      return `${y}-${m}-${day}`;
    }

    function getTodayIso() {
      return toIsoDate(new Date());
    }

    function getYesterdayIso() {
      const d = new Date();
      d.setDate(d.getDate() - 1);
      return toIsoDate(d);
    }

    function formatDisplayDate(iso) {
      if (!iso || iso === "ALL") return "Tất cả các ngày";
      const [y, m, d] = iso.split("-");
      return `${d}/${m}/${y}`;
    }

    // ==================== CUSTOM CALENDAR DATEPICKER ====================
    const allDatePickers = [];
    function closeAllDatePickers(except = null) {
      for (const dp of allDatePickers) {
        if (dp !== except) dp.close();
      }
    }
    document.addEventListener("click", (e) => {
      if (!e.target.closest(".dp-wrap")) closeAllDatePickers();
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") closeAllDatePickers();
    });

    function createDatePicker(containerEl, initialIso) {
      let value = initialIso || "";
      const initDt = value ? new Date(value + "T00:00:00") : new Date();
      let viewYear = initDt.getFullYear();
      let viewMonth = initDt.getMonth();

      containerEl.innerHTML = `
        <button type="button" class="dp-trigger" aria-haspopup="dialog">
          <span class="dp-trigger-left">
            <span class="dp-cal-icon">
              <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">
                <rect x="3" y="4" width="18" height="18" rx="2" ry="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/>
              </svg>
            </span>
            <span class="dp-trigger-text"></span>
          </span>
          <span class="dp-chevron">
            <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">
              <polyline points="6 9 12 15 18 9"/>
            </svg>
          </span>
        </button>
        <div class="dp-popover" role="dialog">
          <div class="dp-header">
            <button type="button" class="dp-nav-btn dp-prev" title="Tháng trước">‹</button>
            <div class="dp-month-title"></div>
            <button type="button" class="dp-nav-btn dp-next" title="Tháng sau">›</button>
          </div>
          <div class="dp-weekdays">
            <span>T2</span><span>T3</span><span>T4</span><span>T5</span><span>T6</span><span>T7</span><span>CN</span>
          </div>
          <div class="dp-grid"></div>
          <div class="dp-footer">
            <button type="button" class="dp-quick-btn" data-quick="yesterday">Hôm qua</button>
            <button type="button" class="dp-quick-btn" data-quick="today">Hôm nay</button>
            <button type="button" class="dp-quick-btn" data-quick="all">Tất cả</button>
          </div>
        </div>
      `;

      const triggerBtn = containerEl.querySelector(".dp-trigger");
      const triggerText = containerEl.querySelector(".dp-trigger-text");
      const monthTitle = containerEl.querySelector(".dp-month-title");
      const gridEl = containerEl.querySelector(".dp-grid");
      const prevBtn = containerEl.querySelector(".dp-prev");
      const nextBtn = containerEl.querySelector(".dp-next");

      function updateTrigger() {
        if (!value) {
          triggerText.innerHTML = '<span class="dp-label-muted">Tất cả các ngày</span>';
        } else {
          triggerText.textContent = formatDisplayDate(value);
        }
      }

      function renderCalendar() {
        monthTitle.textContent = `Tháng ${viewMonth + 1}, ${viewYear}`;
        const firstDay = new Date(viewYear, viewMonth, 1);
        const startOffset = (firstDay.getDay() + 6) % 7; // Monday = 0
        const daysInMonth = new Date(viewYear, viewMonth + 1, 0).getDate();
        const prevMonthDays = new Date(viewYear, viewMonth, 0).getDate();
        const todayIso = getTodayIso();

        const cells = [];
        for (let i = startOffset - 1; i >= 0; i--) {
          const d = new Date(viewYear, viewMonth - 1, prevMonthDays - i);
          cells.push({ iso: toIsoDate(d), day: d.getDate(), other: true });
        }
        for (let day = 1; day <= daysInMonth; day++) {
          const d = new Date(viewYear, viewMonth, day);
          cells.push({ iso: toIsoDate(d), day, other: false });
        }
        let nextDay = 1;
        while (cells.length % 7 !== 0) {
          const d = new Date(viewYear, viewMonth + 1, nextDay++);
          cells.push({ iso: toIsoDate(d), day: d.getDate(), other: true });
        }

        gridEl.innerHTML = cells.map(c => {
          const cls = [
            "dp-day",
            c.other ? "other-month" : "",
            c.iso === todayIso ? "today" : "",
            c.iso === value ? "selected" : "",
          ].filter(Boolean).join(" ");
          return `<button type="button" class="${cls}" data-iso="${c.iso}">${c.day}</button>`;
        }).join("");
      }

      const api = {
        getValue() {
          return value || "ALL";
        },
        setValue(iso) {
          value = iso && iso !== "ALL" ? iso : "";
          if (value) {
            const dt = new Date(value + "T00:00:00");
            if (!isNaN(dt.getTime())) {
              viewYear = dt.getFullYear();
              viewMonth = dt.getMonth();
            }
          }
          updateTrigger();
          renderCalendar();
        },
        open() {
          closeAllDatePickers(api);
          renderCalendar();
          containerEl.classList.add("open");
        },
        close() {
          containerEl.classList.remove("open");
        },
      };

      triggerBtn.addEventListener("click", (e) => {
        e.stopPropagation();
        if (containerEl.classList.contains("open")) api.close();
        else api.open();
      });

      prevBtn.addEventListener("click", (e) => {
        e.stopPropagation();
        viewMonth -= 1;
        if (viewMonth < 0) { viewMonth = 11; viewYear -= 1; }
        renderCalendar();
      });

      nextBtn.addEventListener("click", (e) => {
        e.stopPropagation();
        viewMonth += 1;
        if (viewMonth > 11) { viewMonth = 0; viewYear += 1; }
        renderCalendar();
      });

      gridEl.addEventListener("click", (e) => {
        const btn = e.target.closest(".dp-day");
        if (!btn) return;
        api.setValue(btn.getAttribute("data-iso"));
        api.close();
      });

      containerEl.querySelector(".dp-footer").addEventListener("click", (e) => {
        const btn = e.target.closest("[data-quick]");
        if (!btn) return;
        const mode = btn.getAttribute("data-quick");
        if (mode === "yesterday") api.setValue(getYesterdayIso());
        else if (mode === "today") api.setValue(getTodayIso());
        else api.setValue("");
        api.close();
      });

      updateTrigger();
      renderCalendar();
      allDatePickers.push(api);
      return api;
    }

    async function runWithReloadEffect(contentEl, btnEl, loadingLabel, taskFn) {
      const idleHtml = btnEl.innerHTML;
      const startedAt = performance.now();
      btnEl.disabled = true;
      btnEl.innerHTML = `<svg class="btn-spin" width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round"><path d="M21 12a9 9 0 1 1-6.219-8.56"/></svg> Đang tải...`;
      topLoader.classList.add("active");
      reloadOverlayText.textContent = loadingLabel;
      reloadOverlay.classList.add("active");
      contentEl.classList.remove("just-loaded");
      contentEl.classList.add("is-loading");

      try {
        await taskFn();
      } finally {
        const elapsed = performance.now() - startedAt;
        const minVisualMs = 280;
        if (elapsed < minVisualMs) {
          await new Promise(r => setTimeout(r, minVisualMs - elapsed));
        }
        topLoader.classList.remove("active");
        reloadOverlay.classList.remove("active");
        contentEl.classList.remove("is-loading");
        void contentEl.offsetWidth;
        contentEl.classList.add("just-loaded");
        btnEl.disabled = false;
        btnEl.innerHTML = idleHtml;
      }
    }

    const olapDatePicker = createDatePicker(document.getElementById("olap-dp"), getYesterdayIso());
    let activeDate = olapDatePicker.getValue();
    let lastData = null;

    function esc(str) {
      return String(str ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
    }

    function setKpi(id, valueText, subText, variant = "") {
      const valEl = document.getElementById(id);
      const subEl = document.getElementById(id + "-sub");
      valEl.textContent = valueText;
      valEl.className = "kpi-value" + (variant ? " " + variant : "");
      subEl.textContent = subText;
      subEl.className = "kpi-sub" + (variant ? " " + variant : "");
    }

    function renderTable(rows, totalRowCount) {
      const tableArea = document.getElementById("table-area");
      const keyword = searchInput.value.trim().toLowerCase();
      const filtered = keyword
        ? rows.filter(r =>
            String(r.customer_id || "").toLowerCase().includes(keyword) ||
            String(r.customer_name || "").toLowerCase().includes(keyword) ||
            String(r.business_date || "").toLowerCase().includes(keyword)
          )
        : rows;

      document.getElementById("table-meta").textContent = keyword
        ? `Khớp ${filtered.length} / ${totalRowCount} bản ghi`
        : `Hiển thị ${filtered.length} / ${totalRowCount} bản ghi`;

      if (filtered.length === 0) {
        tableArea.innerHTML = '<div class="empty-box"><strong>Không tìm thấy bản ghi phù hợp</strong><p>Thử xóa từ khóa tìm kiếm hoặc chọn ngày nghiệp vụ khác.</p></div>';
        return;
      }

      tableArea.innerHTML = `
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Ngày nghiệp vụ</th>
                <th>Mã KH</th>
                <th>Tên khách hàng</th>
                <th class="num">Số đơn hàng</th>
                <th class="num">Tổng số lượng</th>
                <th class="num">Tổng doanh thu (VND)</th>
              </tr>
            </thead>
            <tbody>
              ${filtered.map(r => `
                <tr>
                  <td><span class="date-pill">${esc(r.business_date)}</span></td>
                  <td><span class="code-pill clickable" data-drill-cust="${esc(r.customer_id)}" data-drill-date="${esc(r.business_date)}" title="Bấm để xem từng giao dịch nguồn của khách hàng này">${esc(r.customer_id)}</span></td>
                  <td style="font-weight:600;color:#0f172a;">${esc(r.customer_name)}</td>
                  <td class="num">${fmtInt.format(r.total_orders ?? 0)}</td>
                  <td class="num">${fmtInt.format(r.total_quantity ?? 0)}</td>
                  <td class="num money">${fmtMoney.format(r.total_spending ?? 0)} ₫</td>
                </tr>`).join("")}
            </tbody>
          </table>
        </div>`;
    }

    function render(data) {
      lastData = data;
      document.getElementById("db-info").textContent =
        `${data.dbname} • ${data.schema}.${data.table}`;
      document.getElementById("footer-left").textContent =
        `PostgreSQL: ${data.db_host} / ${data.dbname} (${data.schema}.${data.table})`;
      document.getElementById("footer-right").textContent =
        `Cập nhật lúc: ${data.queried_at}`;

      const banner = document.getElementById("status-banner");
      const bIcon = document.getElementById("banner-icon");
      const bTitle = document.getElementById("banner-title");
      const bDesc = document.getElementById("banner-desc");
      const bBadge = document.getElementById("status-badge");
      const chartArea = document.getElementById("chart-area");
      const tableArea = document.getElementById("table-area");
      const s = data.summary;
      const dateLabel = data.selected_date === "ALL" ? "toàn bộ bảng" : `ngày ${data.selected_date}`;

      if (data.state === "TABLE_NOT_EXISTS") {
        banner.className = "banner error";
        bIcon.textContent = "⚠️";
        bTitle.textContent = "Bảng tổng hợp OLAP chưa được khởi tạo";
        bDesc.innerHTML = `Bảng <code>${esc(data.schema)}.${esc(data.table)}</code> chưa tồn tại trên RDS PostgreSQL. Hãy chạy <code>python scripts/init_olap_tables.py</code> rồi bấm Làm mới.`;
        bBadge.textContent = "Chưa có bảng";
        setKpi("kpi-spending", "—", "Bảng chưa tồn tại", "empty");
        setKpi("kpi-orders", "—", "Bảng chưa tồn tại", "empty");
        setKpi("kpi-quantity", "—", "Bảng chưa tồn tại", "empty");
        setKpi("kpi-customers", "—", "Bảng chưa tồn tại", "empty");
        chartArea.innerHTML = '<div class="empty-box"><strong>Chưa tìm thấy bảng OLAP</strong><p>Chạy <code>python scripts/init_olap_tables.py</code> để tạo bảng sẵn.</p></div>';
        tableArea.innerHTML = "";
        return;
      }

      if (data.state === "NO_DATA") {
        banner.className = "banner no-data";
        bIcon.textContent = "⏳";
        bTitle.textContent = `Chưa có dữ liệu báo cáo (${dateLabel})`;
        bDesc.textContent = "Bảng OLAP đã sẵn sàng nhưng hiện chưa có bản ghi nào (0 dòng). Các chỉ số KPI hiển thị '—' để phân biệt rõ với trường hợp đã có dữ liệu nhưng tổng hợp = 0.";
        bBadge.textContent = "Chưa có dữ liệu";
        setKpi("kpi-spending", "—", "Chưa có dữ liệu báo cáo", "empty");
        setKpi("kpi-orders", "—", "Chưa có dữ liệu báo cáo", "empty");
        setKpi("kpi-quantity", "—", "Chưa có dữ liệu báo cáo", "empty");
        setKpi("kpi-customers", "—", "Chưa có dữ liệu báo cáo", "empty");
        document.getElementById("chart-meta").textContent = "0 khách hàng";
        document.getElementById("table-meta").textContent = "0 bản ghi";
        chartArea.innerHTML = `
          <div class="empty-box">
            <div class="empty-icon">
              <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
                <circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/>
              </svg>
            </div>
            <strong>Chưa có dữ liệu báo cáo cho ${esc(dateLabel)}</strong>
            <p>Hãy kích hoạt luồng ETL (Lambda Planner → Dispatcher → Step Function → Glue), sau đó bấm <strong>Xem báo cáo</strong> để cập nhật kết quả khi Stage 03_OLAP hoàn tất.</p>
          </div>`;
        tableArea.innerHTML = '<div class="empty-box"><strong>Bảng OLAP hiện đang trống</strong><p>Chưa có dòng dữ liệu nào được ghi vào <code>mart_customer_daily_sales</code>.</p></div>';
        return;
      }

      const isZero = data.state === "HAS_DATA_ZERO";
      if (isZero) {
        banner.className = "banner has-zero";
        bIcon.textContent = "ℹ️";
        bTitle.textContent = `Đã có dữ liệu báo cáo (${s.row_count} dòng) — Kết quả tổng hợp = 0`;
        bDesc.textContent = `Pipeline đã đổ ${s.row_count} bản ghi cho ${dateLabel}, nhưng giá trị tổng doanh thu, đơn hàng và số lượng thực tế đều bằng 0.`;
        bBadge.textContent = "Có dữ liệu (= 0)";
      } else {
        banner.className = "banner hidden";
      }

      const subNote = isZero
        ? `Có ${s.row_count} dòng (giá trị thực tế = 0)`
        : `Tổng hợp từ ${s.row_count} dòng báo cáo`;

      setKpi("kpi-spending", `${fmtMoney.format(s.total_spending)} ₫`, subNote, s.total_spending === 0 ? "zero" : "");
      setKpi("kpi-orders", fmtInt.format(s.total_orders), subNote, s.total_orders === 0 ? "zero" : "");
      setKpi("kpi-quantity", fmtInt.format(s.total_quantity), subNote, s.total_quantity === 0 ? "zero" : "");
      setKpi("kpi-customers", fmtInt.format(s.customer_count), "Khách hàng phát sinh giao dịch", isZero ? "zero" : "");

      // Chart: gộp theo customer_id nếu xem ALL dates
      const byCustomer = new Map();
      let sumAllSpend = 0;
      for (const r of data.rows) {
        const key = r.customer_id;
        const val = Number(r.total_spending || 0);
        sumAllSpend += val;
        const cur = byCustomer.get(key) || {
          customer_id: r.customer_id,
          customer_name: r.customer_name || r.customer_id,
          total_spending: 0,
        };
        cur.total_spending += val;
        byCustomer.set(key, cur);
      }
      const topCustomers = Array.from(byCustomer.values())
        .sort((a, b) => b.total_spending - a.total_spending)
        .slice(0, 10);
      const maxSpend = Math.max(...topCustomers.map(c => c.total_spending), 0);

      document.getElementById("chart-meta").textContent = `Top ${topCustomers.length} khách hàng`;
      chartArea.innerHTML = `<div class="bar-list">${topCustomers.map((c, idx) => {
        const pct = maxSpend > 0 ? Math.max((c.total_spending / maxSpend) * 100, 1.5) : 0;
        const share = sumAllSpend > 0 ? ((c.total_spending / sumAllSpend) * 100).toFixed(1) : "0.0";
        const rankCls = idx === 0 ? "top1" : idx === 1 ? "top2" : idx === 2 ? "top3" : "";
        return `
          <div class="bar-row">
            <div class="rank-badge ${rankCls}">#${idx + 1}</div>
            <div class="bar-name" title="${esc(c.customer_name)} (${esc(c.customer_id)})">
              ${esc(c.customer_name)}
              <small>${esc(c.customer_id)}</small>
            </div>
            <div class="bar-track"><div class="bar-fill" style="width:${pct.toFixed(1)}%"></div></div>
            <div class="bar-val">
              ${fmtMoney.format(c.total_spending)} ₫
              <small>${share}% tổng doanh thu</small>
            </div>
          </div>`;
      }).join("")}</div>`;

      renderTable(data.rows, s.row_count);
    }

    async function loadData() {
      await runWithReloadEffect(olapContent, refreshBtn, "Đang tải báo cáo OLAP...", async () => {
        try {
          const qs = activeDate && activeDate !== "ALL"
            ? `?business_date=${encodeURIComponent(activeDate)}`
            : "";
          const resp = await fetch("/api/dashboard" + qs, { cache: "no-store" });
          const payload = await resp.json();
          if (!resp.ok) throw new Error(payload.error || "Lỗi truy vấn API");
          render(payload);
        } catch (err) {
          const banner = document.getElementById("status-banner");
          banner.className = "banner error";
          document.getElementById("banner-icon").textContent = "❌";
          document.getElementById("banner-title").textContent = "Lỗi kết nối OLAP PostgreSQL";
          document.getElementById("banner-desc").textContent = err.message;
          document.getElementById("status-badge").textContent = "Lỗi kết nối";
        }
      });
    }

    searchInput.addEventListener("input", () => {
      if (lastData && lastData.state !== "NO_DATA" && lastData.state !== "TABLE_NOT_EXISTS") {
        renderTable(lastData.rows, lastData.summary.row_count);
      }
    });

    refreshBtn.addEventListener("click", () => {
      activeDate = olapDatePicker.getValue();
      loadData();
    });

    // ==================== TAB SWITCHING & SOURCE TRANSACTIONS (MYSQL) ====================
    const tabBtns = document.querySelectorAll(".tab-btn");
    const tabPanels = {
      olap: document.getElementById("tab-olap"),
      source: document.getElementById("tab-source"),
    };
    const srcDatePicker = createDatePicker(document.getElementById("src-dp"), getYesterdayIso());
    const srcCustInput = document.getElementById("src-customer-id");
    const srcClearCustBtn = document.getElementById("src-clear-cust-btn");
    const srcRefreshBtn = document.getElementById("src-refresh-btn");

    let activeTab = "olap";
    let srcDate = srcDatePicker.getValue();
    let srcCustomerId = "";
    let srcLoadedOnce = false;

    function switchTab(tabName) {
      activeTab = tabName;
      tabBtns.forEach(btn => btn.classList.toggle("active", btn.dataset.tab === tabName));
      Object.entries(tabPanels).forEach(([k, panel]) => panel.classList.toggle("active", k === tabName));
      if (tabName === "source" && !srcLoadedOnce) {
        loadSourceData();
      }
    }

    tabBtns.forEach(btn => {
      btn.addEventListener("click", () => switchTab(btn.dataset.tab));
    });

    // Click vào Mã KH ở bảng OLAP để nhảy thẳng sang tab Giao dịch nguồn đối chiếu
    document.getElementById("table-area").addEventListener("click", (e) => {
      const target = e.target.closest("[data-drill-cust]");
      if (!target) return;
      const cust = target.getAttribute("data-drill-cust") || "";
      const dt = target.getAttribute("data-drill-date") || "";
      srcCustInput.value = cust;
      srcCustomerId = cust;
      srcClearCustBtn.hidden = !cust;
      if (dt) {
        srcDatePicker.setValue(dt);
        srcDate = dt;
      }
      srcLoadedOnce = true;
      switchTab("source");
      loadSourceData();
    });

    function fmtDateTime(isoStr) {
      if (!isoStr) return "—";
      return String(isoStr).replace("T", " ").slice(0, 19);
    }

    function renderSource(data) {
      if (activeTab === "source") {
        document.getElementById("db-info").textContent =
          `${data.dbname} • ${data.schema}.${data.table}`;
        document.getElementById("footer-left").textContent =
          `MySQL Source: ${data.db_host} / ${data.dbname} (${data.schema}.${data.table})`;
        document.getElementById("footer-right").textContent =
          `Cập nhật lúc: ${data.queried_at}`;
      }

      const banner = document.getElementById("src-status-banner");
      const bIcon = document.getElementById("src-banner-icon");
      const bTitle = document.getElementById("src-banner-title");
      const bDesc = document.getElementById("src-banner-desc");
      const bBadge = document.getElementById("src-status-badge");
      const tableArea = document.getElementById("src-table-area");
      const s = data.summary;

      const filterParts = [];
      if (data.selected_date && data.selected_date !== "ALL") filterParts.push(`ngày ${data.selected_date}`);
      else filterParts.push("tất cả các ngày");
      if (data.customer_id) filterParts.push(`customer_id chứa "${data.customer_id}"`);
      const filterDesc = filterParts.join(", ");

      if (data.state === "TABLE_NOT_EXISTS") {
        banner.className = "banner error";
        bIcon.textContent = "⚠️";
        bTitle.textContent = "Bảng giao dịch nguồn chưa tồn tại";
        bDesc.innerHTML = `Bảng <code>${esc(data.schema)}.${esc(data.table)}</code> chưa có trên MySQL. Hãy chạy <code>python scripts/seed_rds_mysql.py</code>.`;
        bBadge.textContent = "Chưa có bảng";
        setKpi("src-kpi-spending", "—", "Bảng chưa tồn tại", "empty");
        setKpi("src-kpi-orders", "—", "Bảng chưa tồn tại", "empty");
        setKpi("src-kpi-quantity", "—", "Bảng chưa tồn tại", "empty");
        setKpi("src-kpi-customers", "—", "Bảng chưa tồn tại", "empty");
        document.getElementById("src-table-meta").textContent = "0 giao dịch";
        tableArea.innerHTML = '<div class="empty-box"><strong>Chưa tìm thấy bảng nguồn</strong><p>Chạy <code>python scripts/seed_rds_mysql.py</code> để tạo bảng và seed dữ liệu mẫu.</p></div>';
        return;
      }

      if (data.state === "NO_DATA") {
        banner.className = "banner no-data";
        bIcon.textContent = "⏳";
        bTitle.textContent = `Không có giao dịch nguồn (${filterDesc})`;
        bDesc.textContent = "Không tìm thấy bản ghi giao dịch nào khớp điều kiện lọc trong hệ thống nguồn MySQL.";
        bBadge.textContent = "Không có dữ liệu";
        setKpi("src-kpi-spending", "—", "Chưa có giao dịch", "empty");
        setKpi("src-kpi-orders", "—", "Chưa có giao dịch", "empty");
        setKpi("src-kpi-quantity", "—", "Chưa có giao dịch", "empty");
        setKpi("src-kpi-customers", "—", "Chưa có giao dịch", "empty");
        document.getElementById("src-table-meta").textContent = "0 giao dịch";
        tableArea.innerHTML = `<div class="empty-box"><strong>Không có giao dịch cho ${esc(filterDesc)}</strong><p>Thử đổi ngày giao dịch hoặc xóa bộ lọc Customer ID rồi bấm <strong>Xem giao dịch</strong>.</p></div>`;
        return;
      }

      const isZero = data.state === "HAS_DATA_ZERO";
      if (isZero) {
        banner.className = "banner has-zero";
        bIcon.textContent = "ℹ️";
        bTitle.textContent = `Đã có ${s.row_count} giao dịch — Tổng giá trị = 0`;
        bDesc.textContent = `Hệ thống nguồn có ${s.row_count} bản ghi khớp ${filterDesc}, nhưng tổng tiền và số lượng thực tế bằng 0.`;
        bBadge.textContent = "Có dữ liệu (= 0)";
      } else {
        banner.className = "banner hidden";
      }

      const subNote = isZero
        ? `Có ${s.row_count} giao dịch (giá trị = 0)`
        : `Tổng hợp trực tiếp từ ${s.row_count} giao dịch nguồn`;

      setKpi("src-kpi-spending", `${fmtMoney.format(s.total_spending)} ₫`, subNote, s.total_spending === 0 ? "zero" : "");
      setKpi("src-kpi-orders", fmtInt.format(s.total_orders), subNote, s.total_orders === 0 ? "zero" : "");
      setKpi("src-kpi-quantity", fmtInt.format(s.total_quantity), subNote, s.total_quantity === 0 ? "zero" : "");
      setKpi("src-kpi-customers", fmtInt.format(s.customer_count), "Khách hàng khớp bộ lọc", isZero ? "zero" : "");

      document.getElementById("src-table-meta").textContent =
        `Hiển thị ${data.rows.length} / ${s.row_count} giao dịch (${filterDesc})`;

      tableArea.innerHTML = `
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>ID</th>
                <th>Thời gian GD</th>
                <th>Mã KH</th>
                <th>Tên khách hàng</th>
                <th>Mã sản phẩm</th>
                <th class="num">Số lượng</th>
                <th class="num">Thành tiền (VND)</th>
              </tr>
            </thead>
            <tbody>
              ${data.rows.map(r => `
                <tr>
                  <td><span class="code-pill">#${esc(r.id)}</span></td>
                  <td><span class="date-pill">${esc(fmtDateTime(r.transaction_time))}</span></td>
                  <td><span class="code-pill">${esc(r.customer_id)}</span></td>
                  <td style="font-weight:600;color:#0f172a;">${esc(r.customer_name)}</td>
                  <td><span class="prod-pill">${esc(r.product_code)}</span></td>
                  <td class="num">${fmtInt.format(r.quantity ?? 0)}</td>
                  <td class="num money">${fmtMoney.format(r.total ?? 0)} ₫</td>
                </tr>`).join("")}
            </tbody>
          </table>
        </div>`;
    }

    async function loadSourceData() {
      srcLoadedOnce = true;
      await runWithReloadEffect(sourceContent, srcRefreshBtn, "Đang tải giao dịch từ MySQL...", async () => {
        try {
          const params = new URLSearchParams();
          if (srcDate && srcDate !== "ALL") params.set("business_date", srcDate);
          if (srcCustomerId) params.set("customer_id", srcCustomerId);
          const qs = params.toString() ? `?${params.toString()}` : "";
          const resp = await fetch("/api/source-transactions" + qs, { cache: "no-store" });
          const payload = await resp.json();
          if (!resp.ok) throw new Error(payload.error || "Lỗi truy vấn MySQL");
          renderSource(payload);
        } catch (err) {
          const banner = document.getElementById("src-status-banner");
          banner.className = "banner error";
          document.getElementById("src-banner-icon").textContent = "❌";
          document.getElementById("src-banner-title").textContent = "Lỗi kết nối MySQL nguồn";
          document.getElementById("src-banner-desc").textContent = err.message;
          document.getElementById("src-status-badge").textContent = "Lỗi kết nối";
        }
      });
    }

    srcCustInput.addEventListener("input", () => {
      srcClearCustBtn.hidden = !srcCustInput.value.trim();
    });

    srcCustInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        srcDate = srcDatePicker.getValue();
        srcCustomerId = srcCustInput.value.trim();
        srcClearCustBtn.hidden = !srcCustomerId;
        loadSourceData();
      }
    });

    srcClearCustBtn.addEventListener("click", () => {
      srcCustInput.value = "";
      srcClearCustBtn.hidden = true;
      srcCustomerId = "";
      loadSourceData();
    });

    srcRefreshBtn.addEventListener("click", () => {
      srcDate = srcDatePicker.getValue();
      srcCustomerId = srcCustInput.value.trim();
      srcClearCustBtn.hidden = !srcCustomerId;
      loadSourceData();
    });

    loadData();
  </script>
</body>
</html>
"""


def _parse_optional_date(raw_date: str | None) -> str | None:
    if not raw_date:
        return None
    cleaned = raw_date.replace("-", "")
    return datetime.strptime(cleaned, "%Y%m%d").date().isoformat()


def make_handler(
    olap_secret: dict | None,
    olap_schema: str,
    olap_table: str,
    src_secret: dict | None,
    src_schema: str,
    src_table: str,
):
    class DashboardHandler(BaseHTTPRequestHandler):
        def _send_bytes(self, status: int, content_type: str, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, status: int, data: dict) -> None:
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, "application/json; charset=utf-8", body)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path in ("/", "/index.html"):
                self._send_bytes(
                    200, "text/html; charset=utf-8", DASHBOARD_HTML.encode("utf-8")
                )
                return

            if parsed.path == "/api/dashboard":
                if not olap_secret:
                    self._send_json(500, {"error": "Chưa lấy được credentials OLAP PostgreSQL từ Secrets Manager."})
                    return

                qs = parse_qs(parsed.query)
                raw_date = qs.get("business_date", [None])[0]
                try:
                    selected_date = _parse_optional_date(raw_date)
                except ValueError:
                    self._send_json(400, {"error": f"business_date không hợp lệ: {raw_date}"})
                    return

                try:
                    payload = fetch_dashboard_payload(
                        secret=olap_secret,
                        schema=olap_schema,
                        table=olap_table,
                        selected_date=selected_date,
                    )
                    self._send_json(200, payload)
                except Exception as exc:
                    self._send_json(500, {"error": str(exc)})
                return

            if parsed.path == "/api/source-transactions":
                if not src_secret:
                    self._send_json(500, {"error": "Chưa lấy được credentials nguồn MySQL từ Secrets Manager."})
                    return

                qs = parse_qs(parsed.query)
                raw_date = qs.get("business_date", [None])[0]
                customer_id = qs.get("customer_id", [None])[0]
                try:
                    selected_date = _parse_optional_date(raw_date)
                except ValueError:
                    self._send_json(400, {"error": f"business_date không hợp lệ: {raw_date}"})
                    return

                try:
                    payload = fetch_source_transactions_payload(
                        secret=src_secret,
                        schema=src_schema,
                        table=src_table,
                        selected_date=selected_date,
                        customer_id=customer_id,
                    )
                    self._send_json(200, payload)
                except Exception as exc:
                    self._send_json(500, {"error": str(exc)})
                return

            self._send_bytes(404, "text/plain; charset=utf-8", b"Not Found")

        def log_message(self, format: str, *args) -> None:
            return

    return DashboardHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="Run OLAP & Source Transactions Web Dashboard")
    parser.add_argument("--secret-name", default="dev/olap/dwh_postgres")
    parser.add_argument("--region", default="ap-southeast-1")
    parser.add_argument("--schema", default="public")
    parser.add_argument("--table", default="mart_customer_daily_sales")
    parser.add_argument("--src-secret-name", default="dev/src/t24_mysql")
    parser.add_argument("--src-schema", default="t24")
    parser.add_argument("--src-table", default="sale_transactions")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8501)
    parser.add_argument(
        "--no-browser",
        action="store_true",
        help="Không tự động mở trình duyệt khi khởi động",
    )
    args = parser.parse_args()

    olap_secret = None
    src_secret = None

    try:
        print(f"Đang lấy credentials OLAP từ Secrets Manager: {args.secret_name} ...")
        olap_secret = get_db_secret(args.secret_name, args.region)
        print(
            f"  [OK] OLAP PostgreSQL: {olap_secret['host']}:{olap_secret.get('port', 5432)}/"
            f"{olap_secret.get('dbname', 'dwh')} ({args.schema}.{args.table})"
        )
    except Exception as exc:
        print(f"  [WARN] Không lấy được OLAP secret ({args.secret_name}): {exc}", file=sys.stderr)

    try:
        print(f"Đang lấy credentials nguồn từ Secrets Manager: {args.src_secret_name} ...")
        src_secret = get_db_secret(args.src_secret_name, args.region)
        print(
            f"  [OK] Source MySQL: {src_secret['host']}:{src_secret.get('port', 3306)}/"
            f"{args.src_schema or src_secret.get('dbname', 't24')} ({args.src_table})"
        )
    except Exception as exc:
        print(f"  [WARN] Không lấy được Source secret ({args.src_secret_name}): {exc}", file=sys.stderr)

    if not olap_secret and not src_secret:
        raise SystemExit("Không lấy được credentials của cả OLAP lẫn Source từ Secrets Manager.")

    server = ThreadingHTTPServer(
        (args.host, args.port),
        make_handler(
            olap_secret=olap_secret,
            olap_schema=args.schema,
            olap_table=args.table,
            src_secret=src_secret,
            src_schema=args.src_schema,
            src_table=args.src_table,
        ),
    )
    url = f"http://{args.host}:{args.port}"
    print(f"\nDashboard đang chạy tại: {url}")
    print("Nhấn Ctrl+C để dừng.\n")

    if not args.no_browser:
        webbrowser.open(url)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nĐã dừng Dashboard.")
    finally:
        server.server_close()


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        print(f"[ERROR] {err}", file=sys.stderr)
        sys.exit(1)
