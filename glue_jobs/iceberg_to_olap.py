"""AWS Glue Spark Job — Stage 03_OLAP: Đọc từ Apache Iceberg (STAGING) -> đẩy vào OLAP PostgreSQL.

Tham số truyền vào Glue Job (đọc trực tiếp qua getResolvedOptions):
    --Pipeline_ID    : mã pipeline trong DynamoDB (VD: PIPE|CORE_T24|SALE_TRANSACTION)
    --Business_Date  : ngày chạy định dạng YYYYMMDD (VD: 20261227)
    --Stage_key      : mặc định "03_OLAP" (đã cấu hình trong default_arguments của Glue Job)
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
logger = logging.getLogger("glue-iceberg-to-olap")


# ---------------------------------------------------------------------------
# 1. Đọc cấu hình từ DynamoDB & credentials OLAP từ AWS Secrets Manager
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
# 2. Đọc dữ liệu từ bảng Apache Iceberg (hỗ trợ customSql động hoặc condition)
# ---------------------------------------------------------------------------
def read_from_iceberg(spark, source_cfg: dict, business_dt: date):
    catalog = source_cfg.get("catalog", "glue_catalog")
    database = source_cfg.get("database", "staging_db")
    table_name = source_cfg.get("tableName", "")
    full_table = f"{catalog}.{database}.{table_name}" if table_name else ""

    next_date = business_dt + timedelta(days=1)

    # Ưu tiên 1: Nếu có customSql trong DynamoDB -> thay thế biến động và chạy Spark SQL
    custom_sql = source_cfg.get("customSql")
    if custom_sql:
        rendered_sql = custom_sql.format(
            catalog=catalog,
            database=database,
            source_table=full_table,
            business_date=business_dt.isoformat(),
            next_date=next_date.isoformat(),
            business_date_yyyymmdd=business_dt.strftime("%Y%m%d"),
        )
        logger.info("Executing Custom Spark SQL:\n%s", rendered_sql)
        return spark.sql(rendered_sql)

    # Ưu tiên 2: Không có customSql -> tự dựng câu SELECT * kèm source.condition
    condition = source_cfg.get("condition") or {}
    col_where = condition.get("columnWhere")

    if not col_where:
        sql = f"SELECT * FROM {full_table}"
        logger.info("Không có source.condition -> đọc toàn bộ bảng Iceberg: %s", sql)
        return spark.sql(sql)

    col_type = (condition.get("type") or "datetime").lower()
    if col_type in ("datetime", "timestamp"):
        where_expr = (
            f"{col_where} >= TIMESTAMP '{business_dt.isoformat()} 00:00:00' "
            f"AND {col_where} < TIMESTAMP '{next_date.isoformat()} 00:00:00'"
        )
    elif col_type == "date":
        where_expr = f"{col_where} = DATE '{business_dt.isoformat()}'"
    elif col_type == "string_yyyy_mm_dd":
        where_expr = f"{col_where} = '{business_dt.isoformat()}'"
    elif col_type == "string_yyyymmdd":
        where_expr = f"{col_where} = '{business_dt.strftime('%Y%m%d')}'"
    else:
        raise ValueError(f"Chưa hỗ trợ source.condition.type: {col_type}")

    sql = f"SELECT * FROM {full_table} WHERE {where_expr}"
    logger.info("Executing Iceberg SQL: %s", sql)
    return spark.sql(sql)


# ---------------------------------------------------------------------------
# 3. Thực thi SQL trên PostgreSQL bằng JVM JDBC DriverManager (không cần psycopg2)
# ---------------------------------------------------------------------------
def execute_postgres_statements(
    sc: SparkContext,
    jdbc_url: str,
    user: str,
    password: str,
    statements: list[str],
) -> None:
    jvm = sc._jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")
    conn = jvm.java.sql.DriverManager.getConnection(jdbc_url, user, password)
    conn.setAutoCommit(False)
    stmt = conn.createStatement()
    try:
        for sql in statements:
            logger.info("Executing OLAP SQL: %s", sql)
            stmt.execute(sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        stmt.close()
        conn.close()


def write_to_postgres(sc: SparkContext, df, target_cfg: dict, secret: dict) -> None:
    host = secret["host"]
    port = secret.get("port", 5432)
    dbname = secret.get("dbname", "dwh")
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{dbname}"
    user = secret["username"]
    password = secret["password"]

    schema = target_cfg.get("schemaName", "public")
    table = target_cfg["tableName"]
    full_target = f'"{schema}"."{table}"'
    mode = (target_cfg.get("mode") or "upsert").lower()
    primary_keys = target_cfg.get("primaryKeys") or []

    # Đảm bảo schema tồn tại
    execute_postgres_statements(
        sc, jdbc_url, user, password, [f'CREATE SCHEMA IF NOT EXISTS "{schema}"']
    )

    if mode in ("overwrite", "append"):
        logger.info("Đang ghi trực tiếp vào %s (mode=%s)...", full_target, mode)
        (
            df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("driver", "org.postgresql.Driver")
            .option("dbtable", f"{schema}.{table}")
            .option("user", user)
            .option("password", password)
            .option("batchsize", "5000")
            .mode(mode)
            .save()
        )
        return

    if mode != "upsert":
        raise ValueError(f"Chưa hỗ trợ target.mode: {mode}")

    if not primary_keys:
        raise ValueError("target.mode='upsert' bắt buộc phải khai báo target.primaryKeys")

    # Bước 1: Ghi batch vào bảng tạm staging bằng Spark JDBC (tự tạo đúng kiểu cột)
    stg_table_name = f"_stg_{table}"
    full_stg = f'"{schema}"."{stg_table_name}"'
    logger.info("Đang ghi batch vào bảng tạm %s ...", full_stg)
    (
        df.write.format("jdbc")
        .option("url", jdbc_url)
        .option("driver", "org.postgresql.Driver")
        .option("dbtable", f"{schema}.{stg_table_name}")
        .option("user", user)
        .option("password", password)
        .option("batchsize", "5000")
        .mode("overwrite")
        .save()
    )

    # Bước 2: Tự tạo bảng đích + Unique Index trên primaryKeys (lần đầu) + UPSERT atomic
    all_cols = df.columns
    quoted_all = ", ".join(f'"{c}"' for c in all_cols)
    quoted_pks = ", ".join(f'"{k}"' for k in primary_keys)
    non_pk_cols = [c for c in all_cols if c not in primary_keys]

    if non_pk_cols:
        update_set = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in non_pk_cols)
        conflict_action = f"DO UPDATE SET {update_set}"
    else:
        conflict_action = "DO NOTHING"

    uq_index_name = f"uq_{table}_pk"
    upsert_statements = [
        f"CREATE TABLE IF NOT EXISTS {full_target} (LIKE {full_stg});",
        f'CREATE UNIQUE INDEX IF NOT EXISTS "{uq_index_name}" ON {full_target} ({quoted_pks});',
        (
            f"INSERT INTO {full_target} ({quoted_all}) "
            f"SELECT {quoted_all} FROM {full_stg} "
            f"ON CONFLICT ({quoted_pks}) {conflict_action};"
        ),
        f"DROP TABLE IF EXISTS {full_stg};",
    ]
    execute_postgres_statements(sc, jdbc_url, user, password, upsert_statements)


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
    stage_key = args["Stage_key"] or "03_OLAP"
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

        # 2. Đọc dữ liệu từ bảng Apache Iceberg (STAGING)
        business_dt = datetime.strptime(business_date_str, "%Y%m%d").date()
        df = read_from_iceberg(spark, source_cfg, business_dt)
        row_count = df.count()
        logger.info("Số bản ghi đọc được từ Iceberg: %d", row_count)

        if row_count == 0:
            logger.warning("Không có dữ liệu từ Iceberg -> bỏ qua ghi OLAP.")
            job.commit()
            return

        # 3. Lấy credentials OLAP từ Secrets Manager & đẩy sang PostgreSQL
        secret_name = target_cfg["secretName"]
        logger.info("Đang lấy credentials OLAP từ Secrets Manager: %s", secret_name)
        secret = get_db_secret(secret_name, region)

        write_to_postgres(sc, df, target_cfg, secret)

        logger.info(
            "Hoàn tất Stage %s cho pipeline '%s' (%d dòng -> %s.%s).",
            stage_key,
            pipeline_id,
            row_count,
            target_cfg.get("schemaName", "public"),
            target_cfg["tableName"],
        )
        job.commit()
    except Exception:
        logger.exception("Job thất bại cho Pipeline_ID=%s, Stage_key=%s", pipeline_id, stage_key)
        raise


if __name__ == "__main__":
    main()
