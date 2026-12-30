"""AWS Glue Spark Job — Stage 02_STAGING: Đọc Parquet từ S3 RAW -> ghi Apache Iceberg ở S3 STAGING.

Tham số truyền vào Glue Job (đọc trực tiếp qua getResolvedOptions):
    --Pipeline_ID    : mã pipeline trong DynamoDB (VD: PIPE|CORE_T24|SALE_TRANSACTION)
    --Business_Date  : ngày chạy định dạng YYYYMMDD (VD: 20261227)
    --Stage_key      : mặc định "02_STAGING" (đã cấu hình trong default_arguments của Glue Job)
    --CONFIG_TABLE   : mặc định "etl_job_config"
    --AWS_REGION     : mặc định "ap-southeast-1"
"""

import logging
import sys
from datetime import date, datetime
from decimal import Decimal

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, Window, functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("glue-raw-to-iceberg")


# ---------------------------------------------------------------------------
# 1. Đọc cấu hình động từ DynamoDB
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


# ---------------------------------------------------------------------------
# 2. Dựng đường dẫn S3 RAW nguồn & S3 STAGING đích (tự ghép prefix `env`)
# ---------------------------------------------------------------------------
def resolve_bucket_name(env_prefix: str, bucket_name: str) -> str:
    env_clean = (env_prefix or "").strip()
    bucket_clean = bucket_name.strip("/")
    return f"{env_clean}-{bucket_clean}" if env_clean else bucket_clean


def build_raw_input_path(cfg: dict, business_dt: date) -> str:
    source_cfg = cfg["source"]
    actual_bucket = resolve_bucket_name(cfg.get("env", ""), source_cfg["bucket"])
    sys_name = source_cfg.get("sysName", "default").strip("/")
    table_name = source_cfg["tableName"].strip("/")

    return (
        f"s3://{actual_bucket}/{sys_name}/{table_name}/"
        f"year={business_dt.strftime('%Y')}/"
        f"month={business_dt.strftime('%m')}/"
        f"day={business_dt.strftime('%d')}/"
    )


def build_iceberg_location(cfg: dict) -> str:
    target_cfg = cfg["target"]
    actual_bucket = resolve_bucket_name(cfg.get("env", ""), target_cfg["bucket"])
    sys_name = target_cfg.get("sysName", cfg["source"].get("sysName", "default")).strip("/")
    table_name = target_cfg["tableName"].strip("/")
    return f"s3://{actual_bucket}/{sys_name}/{table_name}/"


# ---------------------------------------------------------------------------
# 3. Khử trùng lặp dữ liệu nguồn trước khi MERGE INTO Iceberg
# ---------------------------------------------------------------------------
def deduplicate_df(df: DataFrame, merge_keys: list[str], dedup_order_by: str | None) -> DataFrame:
    if not merge_keys:
        return df

    if not dedup_order_by:
        return df.dropDuplicates(merge_keys)

    order_exprs = []
    for part in dedup_order_by.split(","):
        tokens = part.strip().split()
        if not tokens:
            continue
        col_name = tokens[0]
        direction = tokens[1].upper() if len(tokens) > 1 else "DESC"
        order_exprs.append(F.col(col_name).desc_nulls_last() if direction == "DESC" else F.col(col_name).asc_nulls_last())

    if not order_exprs:
        return df.dropDuplicates(merge_keys)

    window_spec = Window.partitionBy(*merge_keys).orderBy(*order_exprs)
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


# ---------------------------------------------------------------------------
# 4. Tạo bảng Iceberg lần đầu (tự suy schema + Hidden Partitioning) & Ghi dữ liệu
# ---------------------------------------------------------------------------
def create_iceberg_table_if_not_exists(
    spark,
    df: DataFrame,
    catalog: str,
    database: str,
    table_name: str,
    location: str,
    partition_by: list[str],
) -> bool:
    """Trả về True nếu bảng mới được tạo lần đầu, False nếu đã tồn tại."""
    full_table = f"{catalog}.{database}.{table_name}"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog}.{database}")

    if spark.catalog.tableExists(full_table):
        return False

    cols_ddl = ",\n  ".join(f"`{field.name}` {field.dataType.simpleString()}" for field in df.schema.fields)
    partition_clause = f"PARTITIONED BY ({', '.join(partition_by)})" if partition_by else ""

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {full_table} (
      {cols_ddl}
    )
    USING iceberg
    {partition_clause}
    LOCATION '{location}'
    TBLPROPERTIES (
      'format-version' = '2',
      'write.parquet.compression-codec' = 'snappy'
    )
    """
    logger.info("Bảng chưa tồn tại -> tạo mới Iceberg table:\n%s", create_sql)
    spark.sql(create_sql)
    return True


def write_to_iceberg(spark, df: DataFrame, cfg: dict) -> None:
    target_cfg = cfg["target"]
    catalog = target_cfg.get("catalog", "glue_catalog")
    database = target_cfg["database"]
    table_name = target_cfg["tableName"]
    full_table = f"{catalog}.{database}.{table_name}"
    location = build_iceberg_location(cfg)

    mode = (target_cfg.get("mode") or "merge").lower()
    merge_keys = target_cfg.get("mergeKeys") or []
    dedup_order_by = target_cfg.get("dedupOrderBy")
    partition_by = target_cfg.get("partitionBy") or []

    # Khử trùng lặp khi chạy MERGE để tránh lỗi multiple source matches
    if mode == "merge":
        if not merge_keys:
            raise ValueError("target.mode='merge' bắt buộc phải khai báo target.mergeKeys")
        before_cnt = df.count()
        df = deduplicate_df(df, merge_keys, dedup_order_by)
        after_cnt = df.count()
        if after_cnt < before_cnt:
            logger.info("Đã khử trùng lặp theo %s: %d -> %d dòng", merge_keys, before_cnt, after_cnt)

    created_new = create_iceberg_table_if_not_exists(
        spark=spark,
        df=df,
        catalog=catalog,
        database=database,
        table_name=table_name,
        location=location,
        partition_by=partition_by,
    )

    if created_new or mode == "append":
        logger.info("Đang ghi dữ liệu (append) vào Iceberg table: %s", full_table)
        df.writeTo(full_table).append()
    elif mode == "merge":
        df.createOrReplaceTempView("src_updates")
        on_clause = " AND ".join(f"t.`{k}` = s.`{k}`" for k in merge_keys)
        merge_sql = f"""
        MERGE INTO {full_table} AS t
        USING src_updates AS s
        ON {on_clause}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
        logger.info("Đang chạy Iceberg MERGE INTO:\n%s", merge_sql)
        spark.sql(merge_sql)
    elif mode == "overwrite":
        df.createOrReplaceTempView("src_updates")
        logger.info("Đang ghi đè (INSERT OVERWRITE) vào Iceberg table: %s", full_table)
        spark.sql(f"INSERT OVERWRITE {full_table} SELECT * FROM src_updates")
    else:
        raise ValueError(f"Chưa hỗ trợ target.mode: {mode}")

    total_after = spark.table(full_table).count()
    logger.info("Hoàn tất ghi Iceberg! Tổng số dòng hiện có trong %s: %d", full_table, total_after)


def main() -> None:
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
    stage_key = args["Stage_key"] or "02_STAGING"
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
        # 1. Lấy config từ DynamoDB
        cfg = get_job_config(config_table, pipeline_id, stage_key, region)

        # 2. Đọc file Parquet từ S3 RAW đúng partition Business_Date
        business_dt = datetime.strptime(business_date_str, "%Y%m%d").date()
        input_path = build_raw_input_path(cfg, business_dt)
        input_format = cfg["source"].get("format", "parquet")

        logger.info("Đang đọc %s từ: %s", input_format, input_path)
        df = spark.read.format(input_format).load(input_path)

        row_count = df.count()
        logger.info("Số bản ghi đọc được từ RAW: %d", row_count)

        if row_count == 0:
            logger.warning("Không có dữ liệu mới tại %s -> bỏ qua ghi Iceberg.", input_path)
            job.commit()
            return

        # 3. Ghi / MERGE sang bảng Apache Iceberg ở tầng STAGING
        write_to_iceberg(spark, df, cfg)

        logger.info("Hoàn tất Stage %s cho pipeline '%s'.", stage_key, pipeline_id)
        job.commit()
    except Exception:
        logger.exception("Job thất bại cho Pipeline_ID=%s, Stage_key=%s", pipeline_id, stage_key)
        raise


if __name__ == "__main__":
    main()
