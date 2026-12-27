"""Lambda Planner — Quét bảng etl_pipelines, kiểm tra lịch cron & cờ sẵn sàng ở MySQL, rồi đẩy QUEUED vào etl_job_log.

Hỗ trợ 2 chế độ gọi:
1. Chạy tự động theo EventBridge Schedule (event = {}):
   - Tính business_date = Today(timezone) - date_offset_days
   - So sánh giờ hiện tại với schedule_cron (VD: "0 1 * * *" = 01:00 sáng)
   - Kiểm tra cờ sẵn sàng trên MySQL theo ready_check_key
2. Chạy thủ công / Backfill (event = {"business_date": "20261226", "force_schedule": true, "pipeline_id": "..."}):
   - Dùng chính xác business_date được truyền vào
   - Nếu force_schedule=true thì bỏ qua kiểm tra giờ schedule_cron (vẫn check ready_check_key trừ khi skip_ready_check=true)
"""

import json
import logging
import os
import ssl
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import boto3
import pymysql
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

AWS_REGION = os.environ.get("AWS_REGION", "ap-southeast-1")
PIPELINES_TABLE = os.environ["PIPELINES_TABLE"]
JOB_LOG_TABLE = os.environ["JOB_LOG_TABLE"]
DEFAULT_READY_SECRET = os.environ.get("DEFAULT_READY_SECRET", "dev/src/t24_mysql")
DEFAULT_READY_SCHEMA = os.environ.get("DEFAULT_READY_SCHEMA", "t24")
DEFAULT_READY_TABLE = os.environ.get("DEFAULT_READY_TABLE", "etl_source_ready_flags")
LOG_TTL_DAYS = int(os.environ.get("LOG_TTL_DAYS", "90"))

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
secrets_client = boto3.client("secretsmanager", region_name=AWS_REGION)

_secret_cache: dict[str, dict] = {}


def _convert_decimals(obj):
    if isinstance(obj, list):
        return [_convert_decimals(i) for i in obj]
    if isinstance(obj, dict):
        return {k: _convert_decimals(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def _parse_cron_field(field: str, min_val: int, max_val: int) -> set[int]:
    """Parse 1 trường của biểu thức cron 5-field (hỗ trợ *, số, danh sách a,b, khoảng a-b, bước */n)."""
    values: set[int] = set()
    for part in field.split(","):
        part = part.strip()
        if "/" in part:
            base, step_str = part.split("/", 1)
            step = int(step_str)
        else:
            base, step = part, 1

        if base == "*":
            start, end = min_val, max_val
        elif "-" in base:
            s_str, e_str = base.split("-", 1)
            start, end = int(s_str), int(e_str)
        else:
            start = end = int(base)

        values.update(range(start, end + 1, step))
    return values


def is_schedule_due(schedule_cron: str, now_local: datetime) -> bool:
    """Kiểm tra ngày hôm nay có nằm trong lịch cron và giờ hiện tại đã >= mốc giờ chạy gần nhất trong ngày chưa.

    VD: schedule_cron = "0 1 * * *" (01:00 hàng ngày):
        - now = 00:45 -> False (chưa tới 01:00)
        - now = 01:05 -> True  (đã qua 01:00)
        - now = 02:30 -> True  (vẫn cho phép check nếu trước đó nguồn chưa ready; idempotency trên etl_job_log sẽ chặn chạy trùng)
    """
    if not schedule_cron:
        return True

    parts = schedule_cron.strip().split()
    if len(parts) != 5:
        raise ValueError(f"schedule_cron không hợp lệ (cần đúng 5 trường): '{schedule_cron}'")

    min_f, hour_f, dom_f, month_f, dow_f = parts
    minutes = _parse_cron_field(min_f, 0, 59)
    hours = _parse_cron_field(hour_f, 0, 23)
    doms = _parse_cron_field(dom_f, 1, 31)
    months = _parse_cron_field(month_f, 1, 12)
    # Cron dow: 0 hoặc 7 = Chủ Nhật, 1 = Thứ 2 ... 6 = Thứ 7
    dows = _parse_cron_field(dow_f, 0, 7)
    if 7 in dows:
        dows.add(0)

    # Python weekday(): Monday=0..Sunday=6 -> chuyển sang cron dow (Sunday=0, Monday=1..Saturday=6)
    cron_today_dow = (now_local.weekday() + 1) % 7

    if now_local.month not in months:
        return False
    if now_local.day not in doms:
        return False
    if cron_today_dow not in dows:
        return False

    now_total_minutes = now_local.hour * 60 + now_local.minute
    earliest_due_minutes = min(h * 60 + m for h in hours for m in minutes)
    return now_total_minutes >= earliest_due_minutes


def get_db_secret(secret_name: str) -> dict:
    if secret_name not in _secret_cache:
        resp = secrets_client.get_secret_value(SecretId=secret_name)
        _secret_cache[secret_name] = json.loads(resp["SecretString"])
    return _secret_cache[secret_name]


def is_source_ready_in_mysql(
    ready_check_key: str,
    business_date: str,
    secret_name: str,
    schema_name: str,
    ready_table: str,
) -> bool:
    """Truy vấn bảng cờ sẵn sàng trên MySQL RDS.

    Bảng giả lập trên MySQL:
        test_db.etl_source_ready_flags (ready_key, business_date, is_ready, updated_at)
    """
    secret = get_db_secret(secret_name)

    # Dùng TLS để tương thích MySQL 8.0 caching_sha2_password mà không cần C-extension cryptography
    tls_ctx = ssl.create_default_context()
    tls_ctx.check_hostname = False
    tls_ctx.verify_mode = ssl.CERT_NONE

    conn = pymysql.connect(
        host=secret["host"],
        port=int(secret.get("port", 3306)),
        user=secret["username"],
        password=secret["password"],
        database=schema_name or secret.get("dbname"),
        connect_timeout=10,
        read_timeout=10,
        ssl=tls_ctx,
    )
    try:
        with conn.cursor() as cur:
            sql = (
                f"SELECT is_ready FROM `{ready_table}` "
                f"WHERE ready_key = %s AND business_date = %s LIMIT 1"
            )
            cur.execute(sql, (ready_check_key, business_date))
            row = cur.fetchone()
            return bool(row and int(row[0]) == 1)
    finally:
        conn.close()


def scan_all_pipelines() -> list[dict]:
    table = dynamodb.Table(PIPELINES_TABLE)
    items: list[dict] = []
    resp = table.scan()
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
        items.extend(resp.get("Items", []))
    return [_convert_decimals(item) for item in items]


def enqueue_pipeline_run(
    pipeline_id: str,
    business_date: str,
    trigger_type: str,
    pipe: dict,
) -> bool:
    """Chèn item QUEUED vào etl_job_log. Trả về True nếu tạo mới, False nếu run_id đã tồn tại."""
    log_table = dynamodb.Table(JOB_LOG_TABLE)
    run_id = f"{pipeline_id}#{business_date}"
    now_epoch_ms = int(time.time() * 1000)
    now_iso = datetime.now(timezone(timedelta(hours=7))).isoformat()
    expire_at = int(time.time()) + LOG_TTL_DAYS * 86400

    item = {
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "business_date": business_date,
        "env": pipe.get("env", "dev"),
        "source_system": pipe.get("source_system", ""),
        "frequency": pipe.get("frequency", "DAILY"),
        "status": "QUEUED",
        "active_status": "QUEUED",
        "enqueued_at": now_epoch_ms,
        "enqueued_at_iso": now_iso,
        "trigger_type": trigger_type,
        "expire_at": expire_at,
    }

    try:
        log_table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(run_id)",
        )
        logger.info("[ENQUEUED] run_id=%s (enqueued_at=%d)", run_id, now_epoch_ms)
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            logger.info("[SKIP] run_id=%s đã tồn tại trong etl_job_log.", run_id)
            return False
        raise


def handler(event, context):
    logger.info("Planner triggered with event: %s", json.dumps(event))

    manual_business_date = event.get("business_date") or event.get("Business_Date")
    target_pipeline_id = event.get("pipeline_id") or event.get("Pipeline_ID")
    force_schedule = bool(event.get("force_schedule", False))
    skip_ready_check = bool(event.get("skip_ready_check", False))
    trigger_type = "MANUAL" if manual_business_date else "SCHEDULE"

    pipelines = scan_all_pipelines()
    logger.info("Đã quét %d pipeline từ bảng %s", len(pipelines), PIPELINES_TABLE)

    summary = {"enqueued": [], "skipped": [], "not_ready": [], "errors": []}

    for pipe in pipelines:
        pipeline_id = pipe["pipeline_id"]

        if target_pipeline_id and pipeline_id != target_pipeline_id:
            continue

        if not pipe.get("is_active", True):
            summary["skipped"].append({"pipeline_id": pipeline_id, "reason": "is_active=false"})
            continue

        try:
            tz_name = pipe.get("timezone", "Asia/Ho_Chi_Minh")
            now_local = datetime.now(ZoneInfo(tz_name))

            # 1. Xác định business_date (truyền tay -> lấy chính xác; tự động -> Today - date_offset_days)
            if manual_business_date:
                business_date = str(manual_business_date).replace("-", "")
            else:
                raw_offset = pipe.get("date_offset_days")
                offset_days = int(raw_offset) if raw_offset not in (None, "") else 1
                business_date = (now_local.date() - timedelta(days=offset_days)).strftime("%Y%m%d")

            # 2. Kiểm tra điều kiện thời gian theo schedule_cron (VD: "0 1 * * *")
            schedule_cron = pipe.get("schedule_cron")
            if not force_schedule and schedule_cron:
                if not is_schedule_due(schedule_cron, now_local):
                    logger.info(
                        "[NOT_DUE] %s: now=%s chưa đến mốc cron '%s'",
                        pipeline_id,
                        now_local.strftime("%Y-%m-%d %H:%M"),
                        schedule_cron,
                    )
                    summary["skipped"].append({"pipeline_id": pipeline_id, "reason": "schedule_not_due"})
                    continue

            # 3. Kiểm tra nhanh xem run_id đã tồn tại chưa trước khi mở kết nối MySQL
            run_id = f"{pipeline_id}#{business_date}"
            existing = dynamodb.Table(JOB_LOG_TABLE).get_item(Key={"run_id": run_id}).get("Item")
            if existing:
                logger.info(
                    "[ALREADY_EXISTS] run_id=%s (status=%s) -> bỏ qua.",
                    run_id,
                    existing.get("status"),
                )
                summary["skipped"].append({"pipeline_id": pipeline_id, "reason": f"exists:{existing.get('status')}"})
                continue

            # 4. Kiểm tra cờ sẵn sàng ở MySQL theo ready_check_key
            ready_check_key = pipe.get("ready_check_key")
            if ready_check_key and not skip_ready_check:
                ready_secret = pipe.get("ready_check_secret", DEFAULT_READY_SECRET)
                ready_schema = pipe.get("ready_check_schema", DEFAULT_READY_SCHEMA)
                ready_table = pipe.get("ready_check_table", DEFAULT_READY_TABLE)

                ready = is_source_ready_in_mysql(
                    ready_check_key=ready_check_key,
                    business_date=business_date,
                    secret_name=ready_secret,
                    schema_name=ready_schema,
                    ready_table=ready_table,
                )
                if not ready:
                    logger.info(
                        "[NOT_READY] %s: ready_check_key='%s', business_date=%s chưa sẵn sàng.",
                        pipeline_id,
                        ready_check_key,
                        business_date,
                    )
                    summary["not_ready"].append({"pipeline_id": pipeline_id, "business_date": business_date})
                    continue

            # 5. Đủ điều kiện -> Insert QUEUED vào etl_job_log
            if enqueue_pipeline_run(pipeline_id, business_date, trigger_type, pipe):
                summary["enqueued"].append({"run_id": run_id, "business_date": business_date})

        except Exception as exc:
            logger.exception("Lỗi khi xử lý pipeline %s", pipeline_id)
            summary["errors"].append({"pipeline_id": pipeline_id, "error": str(exc)})

    logger.info("Planner hoàn tất: %s", json.dumps(summary))
    return summary
