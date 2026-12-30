"""AWS Glue Spark Job — Stage 01_RAW: Trích xuất dữ liệu động từ RDS -> S3 RAW (Parquet).

Tham số truyền vào Glue Job (đọc trực tiếp qua getResolvedOptions):
    --Pipeline_ID    : mã pipeline trong DynamoDB (VD: PIPE|CORE_T24|SALE_TRANSACTION)
    --Business_Date  : ngày chạy định dạng YYYYMMDD (VD: 20261227)
    --Stage_key      : mặc định "01_RAW" (đã cấu hình trong default_arguments của Glue Job)
    --CONFIG_TABLE   : mặc định "etl_job_config"
    --AWS_REGION     : mặc định "ap-southeast-1"
"""

import json
import logging
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("glue-rds-to-raw")


# ---------------------------------------------------------------------------
# 1. Đọc cấu hình từ DynamoDB & credentials từ AWS Secrets Manager
# ---------------------------------------------------------------------------
def convert_decimals(obj):
    if isinstance(obj, list):
        return [convert_decimals(i) for i in obj]
    if isinstance(obj, dict):
        return {k: convert_decimals(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def get_job_config(table_name: str, pipeline_id: str, stage_key: str, region: str) -> dict:
    dynamodb = boto3.resource("dynamodb", region_name=region)
    table = dynamodb.Table(table_name)
    resp = table.get_item(Key={"pipeline_id": pipeline_id, "stage_key": stage_key})

    item = resp.get("Item")
    if not item:
        raise ValueError(
            f"Không tìm thấy config trong '{table_name}' cho "
            f"pipeline_id='{pipeline_id}', stage_key='{stage_key}'"
        )
    return convert_decimals(item)


def get_db_secret(secret_name: str, region: str) -> dict:
    client = boto3.client("secretsmanager", region_name=region)
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


# ---------------------------------------------------------------------------
# 2. Dựng JDBC URL & câu SQL WHERE động theo source.condition (T-1)
# ---------------------------------------------------------------------------
def build_jdbc_info(secret: dict, source_cfg: dict) -> tuple[str, str]:
    engine = (source_cfg.get("type") or secret.get("engine", "mysql")).lower()
    host = secret["host"]
    port = secret.get("port", 3306 if engine == "mysql" else 5432)
    dbname = source_cfg.get("schemaName") or secret.get("dbname")

    if engine == "mysql":
        jdbc_url = (
            f"jdbc:mysql://{host}:{port}/{dbname}"
            f"?useSSL=true&requireSSL=false&serverTimezone=Asia/Ho_Chi_Minh"
        )
        driver = "com.mysql.cj.jdbc.Driver"
    elif engine in ("postgres", "postgresql"):
        jdbc_url = f"jdbc:postgresql://{host}:{port}/{dbname}"
        driver = "org.postgresql.Driver"
    else:
        raise ValueError(f"Chưa hỗ trợ engine DB: {engine}")

    return jdbc_url, driver


def build_extract_query(source_cfg: dict, business_dt: date) -> str:
    schema = source_cfg.get("schemaName")
    table = source_cfg["tableName"]
    full_table = f"{schema}.{table}" if schema else table

    condition = source_cfg.get("condition") or {}
    col_where = condition.get("columnWhere")

    if not col_where:
        logger.info("Không có source.condition.columnWhere -> kéo full bảng %s", full_table)
        return f"SELECT * FROM {full_table}"

    next_date = business_dt + timedelta(days=1)
    col_type = (condition.get("type") or "datetime").lower()
    if col_type in ("datetime", "timestamp"):
        # Dùng >= và < để giữ nguyên hiệu quả Index trên DB nguồn
        where_expr = (
            f"{col_where} >= '{business_dt.isoformat()} 00:00:00' "
            f"AND {col_where} < '{next_date.isoformat()} 00:00:00'"
        )
    elif col_type in ("date", "string_yyyy_mm_dd"):
        where_expr = f"{col_where} = '{business_dt.isoformat()}'"
    elif col_type == "string_yyyymmdd":
        where_expr = f"{col_where} = '{business_dt.strftime('%Y%m%d')}'"
    else:
        raise ValueError(f"Chưa hỗ trợ source.condition.type: {col_type}")

    return f"SELECT * FROM {full_table} WHERE {where_expr}"


# ---------------------------------------------------------------------------
# 3. Dựng đường dẫn S3 RAW theo partition year=/month=/day=
# ---------------------------------------------------------------------------
def build_target_s3_path(
    cfg: dict,
    business_dt: date,
) -> str:
    source_cfg = cfg["source"]
    target_cfg = cfg["target"]

    env_prefix = (cfg.get("env") or "").strip()
    bucket_name = target_cfg["bucket"].strip("/")
    actual_bucket = f"{env_prefix}-{bucket_name}" if env_prefix else bucket_name

    sys_name = source_cfg.get("sysName", "default").strip("/")
    table_name = target_cfg["tableName"].strip("/")

    return (
        f"s3://{actual_bucket}/{sys_name}/{table_name}/"
        f"year={business_dt.strftime('%Y')}/"
        f"month={business_dt.strftime('%m')}/"
        f"day={business_dt.strftime('%d')}/"
    )


def main() -> None:
    # Đọc tham số trực tiếp bằng getResolvedOptions của AWS Glue
    # (--Stage_key mặc định "01_RAW" đã được khai báo trong default_arguments của Glue Job)
    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "Pipeline_ID",
            "Business_Date",
            "Stage_key",
            "CONFIG_TABLE",
            "AWS_REGION",
        ],
    )

    pipeline_id = args["Pipeline_ID"]
    stage_key = args["Stage_key"] or "01_RAW"
    business_date_str = args["Business_Date"]
    config_table = args["CONFIG_TABLE"]
    region = args["AWS_REGION"]

    logger.info(
        "Bắt đầu Job: Pipeline_ID=%s | Stage_key=%s | Business_Date=%s",
        pipeline_id,
        stage_key,
        business_date_str,
    )

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    try:
        # 1. Lấy cấu hình từ DynamoDB
        cfg = get_job_config(config_table, pipeline_id, stage_key, region)
        source_cfg = cfg["source"]
        target_cfg = cfg["target"]

        # 2. Lấy credentials từ AWS Secrets Manager
        secret_name = source_cfg["secretName"]
        logger.info("Đang lấy credentials từ Secrets Manager: %s", secret_name)
        secret = get_db_secret(secret_name, region)
        jdbc_url, driver = build_jdbc_info(secret, source_cfg)

        # 3. Dựng câu SQL lọc động theo đúng Business_Date và source.condition
        business_dt = datetime.strptime(business_date_str, "%Y%m%d").date()
        query = build_extract_query(source_cfg, business_dt)
        fetchsize = str(source_cfg.get("fetchsize", 1000))

        logger.info("Business_Date=%s | Executing JDBC SQL: %s (fetchsize=%s)", business_dt, query, fetchsize)

        # 4. Đọc dữ liệu từ RDS qua Spark JDBC
        df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("driver", driver)
            .option("user", secret["username"])
            .option("password", secret["password"])
            .option("dbtable", f"({query}) AS src_data")
            .option("fetchsize", fetchsize)
            .load()
        )

        row_count = df.count()
        logger.info("Số bản ghi đọc được từ RDS: %d", row_count)

        # 5. Ghi dữ liệu ra S3 RAW theo partition year=/month=/day= ngày kéo dữ liệu
        output_path = build_target_s3_path(cfg, business_dt)
        output_format = target_cfg.get("format", "parquet")
        write_mode = target_cfg.get("mode", "overwrite")

        logger.info("Đang ghi %s (mode=%s) vào: %s", output_format, write_mode, output_path)
        (
            df.write.mode(write_mode)
            .format(output_format)
            .option("compression", "snappy")
            .save(output_path)
        )

        logger.info(
            "Hoàn tất Stage %s cho pipeline '%s' (%d dòng).",
            stage_key,
            pipeline_id,
            row_count,
        )
        job.commit()
    except Exception:
        logger.exception("Job thất bại cho Pipeline_ID=%s, Stage_key=%s", pipeline_id, stage_key)
        raise


if __name__ == "__main__":
    main()
