from aws_cdk import (
    CfnOutput,
    RemovalPolicy,
    Stack,
    aws_dynamodb as dynamodb,
)
from constructs import Construct


class DynamoDbStack(Stack):
    """3 bảng DynamoDB cho Metadata-Driven ETL Pipeline:
    - etl_pipelines: định nghĩa pipeline & lịch chạy
    - etl_job_config: cấu hình động theo từng stage (quan hệ 1-N với etl_pipelines)
    - etl_job_log: hàng đợi (Queue) + lịch sử chạy từng lần thực thi
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        project_name: str,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ------------------------------------------------------------------
        # 1. Bảng etl_pipelines (Bảng Cha - demo sẽ Scan full bảng này)
        # ------------------------------------------------------------------
        self.pipelines_table = dynamodb.Table(
            self,
            "EtlPipelinesTable",
            table_name="etl_pipelines",
            partition_key=dynamodb.Attribute(
                name="pipeline_id",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # ------------------------------------------------------------------
        # 2. Bảng etl_job_config (Bảng Con — 1-N với etl_pipelines)
        # ------------------------------------------------------------------
        self.job_config_table = dynamodb.Table(
            self,
            "EtlJobConfigTable",
            table_name="etl_job_config",
            partition_key=dynamodb.Attribute(
                name="pipeline_id",
                type=dynamodb.AttributeType.STRING,
            ),
            sort_key=dynamodb.Attribute(
                name="stage_key",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # ------------------------------------------------------------------
        # 3. Bảng etl_job_log (Hàng đợi Queue + Lịch sử chạy)
        # PK = run_id (format: "<pipeline_id>#<business_date>", VD: "orders#2026-12-25")
        # ------------------------------------------------------------------
        self.job_log_table = dynamodb.Table(
            self,
            "EtlJobLogTable",
            table_name="etl_job_log",
            partition_key=dynamodb.Attribute(
                name="run_id",
                type=dynamodb.AttributeType.STRING,
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expire_at",
            removal_policy=RemovalPolicy.DESTROY,
        )

        # Sparse GSI cho hàng đợi: chỉ giữ các item có active_status ("QUEUED" / "RUNNING")
        # Sort theo enqueued_at (epoch time, NUMBER) -> thuần FIFO, vào trước chạy trước
        # Khi job xong (SUCCEEDED / FAILED), xóa thuộc tính active_status -> tự rời khỏi GSI
        self.job_log_table.add_global_secondary_index(
            index_name="active-queue-index",
            partition_key=dynamodb.Attribute(
                name="active_status",
                type=dynamodb.AttributeType.STRING,
            ),
            sort_key=dynamodb.Attribute(
                name="enqueued_at",
                type=dynamodb.AttributeType.NUMBER,
            ),
            projection_type=dynamodb.ProjectionType.ALL,
        )

        CfnOutput(self, "PipelinesTableName", value=self.pipelines_table.table_name)
        CfnOutput(self, "JobConfigTableName", value=self.job_config_table.table_name)
        CfnOutput(self, "JobLogTableName", value=self.job_log_table.table_name)
