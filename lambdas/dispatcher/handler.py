"""Lambda Dispatcher — Bốc tối đa MAX_CONCURRENCY job đang QUEUED từ etl_job_log (FIFO theo enqueued_at)
và kích hoạt Child Step Function.

Được gọi trong 2 tình huống:
1. EventBridge bắt sự kiện Child Step Function vừa kết thúc (SUCCEEDED / FAILED / TIMED_OUT / ABORTED):
   - Cập nhật status cuối cùng lên etl_job_log và XÓA active_status (giải phóng 1 slot trên Sparse GSI)
   - Lập tức bốc job tiếp theo đang QUEUED vào chạy
2. EventBridge Schedule (định kỳ 2-5 phút) hoặc gọi tay:
   - Kiểm tra free_slots = MAX_CONCURRENCY - count(active_status == "RUNNING")
   - Bốc đúng free_slots item đang QUEUED theo thứ tự enqueued_at tăng dần (FIFO)
"""

import json
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

AWS_REGION = os.environ.get("AWS_REGION", "ap-southeast-1")
JOB_LOG_TABLE = os.environ["JOB_LOG_TABLE"]
ACTIVE_QUEUE_GSI = os.environ.get("ACTIVE_QUEUE_GSI", "active-queue-index")
CHILD_SFN_ARN = os.environ["CHILD_SFN_ARN"]
MAX_CONCURRENCY = int(os.environ.get("MAX_CONCURRENCY", "3"))

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
sfn_client = boto3.client("stepfunctions", region_name=AWS_REGION)

VN_TZ = timezone(timedelta(hours=7))


def handle_sfn_completion_event(event: dict) -> None:
    """Cập nhật trạng thái cuối cùng & giải phóng slot khi Child Step Function kết thúc."""
    detail = event.get("detail", {})
    final_status = detail.get("status", "UNKNOWN")
    execution_arn = detail.get("executionArn", "")
    raw_input = detail.get("input", "{}")

    try:
        sfn_input = json.loads(raw_input) if isinstance(raw_input, str) else raw_input
    except json.JSONDecodeError:
        logger.warning("Không parse được detail.input: %s", raw_input)
        return

    run_id = sfn_input.get("run_id")
    if not run_id:
        logger.warning("Không thấy run_id trong Step Function input: %s", sfn_input)
        return

    now_iso = datetime.now(VN_TZ).isoformat()
    table = dynamodb.Table(JOB_LOG_TABLE)

    logger.info(
        "[SFN_DONE] run_id=%s -> status=%s (execution=%s)",
        run_id,
        final_status,
        execution_arn,
    )
    table.update_item(
        Key={"run_id": run_id},
        UpdateExpression="SET #st = :st, finished_at = :fin REMOVE active_status",
        ExpressionAttributeNames={"#st": "status"},
        ExpressionAttributeValues={
            ":st": final_status,
            ":fin": now_iso,
        },
    )


def count_running_jobs() -> int:
    table = dynamodb.Table(JOB_LOG_TABLE)
    resp = table.query(
        IndexName=ACTIVE_QUEUE_GSI,
        KeyConditionExpression=Key("active_status").eq("RUNNING"),
        Select="COUNT",
    )
    return int(resp.get("Count", 0))


def fetch_queued_jobs(limit: int) -> list[dict]:
    table = dynamodb.Table(JOB_LOG_TABLE)
    resp = table.query(
        IndexName=ACTIVE_QUEUE_GSI,
        KeyConditionExpression=Key("active_status").eq("QUEUED"),
        ScanIndexForward=True,  # FIFO theo enqueued_at (epoch time tăng dần)
        Limit=limit,
    )
    return resp.get("Items", [])


def sanitize_execution_name(run_id: str) -> str:
    """Tên execution của Step Functions chỉ cho phép [a-zA-Z0-9-_] và tối đa 80 ký tự."""
    clean = re.sub(r"[^a-zA-Z0-9-_]", "-", run_id)
    suffix = str(int(time.time()))[-6:]
    return f"{clean[:68]}-{suffix}"


def claim_and_start_job(item: dict) -> dict | None:
    run_id = item["run_id"]
    pipeline_id = item["pipeline_id"]
    business_date = item["business_date"]
    now_iso = datetime.now(VN_TZ).isoformat()
    table = dynamodb.Table(JOB_LOG_TABLE)

    # Atomic Conditional Update: chống race condition nếu 2 Dispatcher chạy đồng thời
    try:
        table.update_item(
            Key={"run_id": run_id},
            UpdateExpression="SET #st = :running, active_status = :running, started_at = :started",
            ConditionExpression="active_status = :queued",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":running": "RUNNING",
                ":queued": "QUEUED",
                ":started": now_iso,
            },
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            logger.info("[RACE_SKIP] run_id=%s đã được tiến trình khác bốc trước.", run_id)
            return None
        raise

    # Kích hoạt Child Step Function chạy tuần tự các stage của pipeline này
    sfn_payload = {
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "business_date": business_date,
    }
    exec_name = sanitize_execution_name(run_id)
    resp = sfn_client.start_execution(
        stateMachineArn=CHILD_SFN_ARN,
        name=exec_name,
        input=json.dumps(sfn_payload),
    )
    execution_arn = resp["executionArn"]

    table.update_item(
        Key={"run_id": run_id},
        UpdateExpression="SET execution_arn = :arn",
        ExpressionAttributeValues={":arn": execution_arn},
    )
    logger.info("[STARTED] run_id=%s -> execution_arn=%s", run_id, execution_arn)
    return {"run_id": run_id, "execution_arn": execution_arn}


def handler(event, context):
    logger.info("Dispatcher triggered with event: %s", json.dumps(event))

    # 1. Nếu được gọi do Child Step Function vừa chạy xong -> cập nhật trạng thái & giải phóng slot
    if event.get("source") == "aws.states":
        handle_sfn_completion_event(event)

    # 2. Tính số slot trống và bốc thêm job từ Queue
    running_count = count_running_jobs()
    free_slots = MAX_CONCURRENCY - running_count
    logger.info(
        "Concurrency status: running=%d / max=%d -> free_slots=%d",
        running_count,
        MAX_CONCURRENCY,
        free_slots,
    )

    started = []
    if free_slots > 0:
        queued_items = fetch_queued_jobs(limit=free_slots)
        logger.info("Tìm thấy %d item QUEUED để đẩy chạy.", len(queued_items))
        for item in queued_items:
            res = claim_and_start_job(item)
            if res:
                started.append(res)

    return {
        "running_before": running_count,
        "free_slots": free_slots,
        "started": started,
    }
