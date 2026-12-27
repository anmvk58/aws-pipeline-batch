from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Stack,
    aws_dynamodb as dynamodb,
    aws_ec2 as ec2,
    aws_glue as glue,
    aws_iam as iam,
    aws_s3 as s3,
    aws_s3_assets as s3_assets,
)
from constructs import Construct


class GlueStack(Stack):
    """Tạo hạ tầng AWS Glue Spark Job (Stage 01_RAW: RDS -> S3 Parquet):
    - Upload script glue_jobs/rds_to_raw.py lên S3 Assets tự động
    - IAM Role cho Glue (đọc DynamoDB, Secrets Manager, đọc/ghi S3 RAW & STAGING)
    - Glue Network Connection + Security Group nối vào RDS MySQL (3306)
    - Secrets Manager Interface VPC Endpoint (1 AZ) để Glue gọi Secrets Manager không cần NAT Gateway
    - Glue Job `glue-rds-to-raw` (Glue 4.0, Spark, MaxConcurrentRuns = 5)
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        project_name: str,
        deploy_env: str,
        vpc: ec2.IVpc,
        rds_sg: ec2.ISecurityGroup,
        olap_sg: ec2.ISecurityGroup,
        raw_bucket: s3.IBucket,
        staging_bucket: s3.IBucket,
        job_config_table: dynamodb.ITable,
        job_log_table: dynamodb.ITable,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ------------------------------------------------------------------
        # 1. Tự động đóng gói & upload scripts PySpark lên S3 Assets của CDK
        # ------------------------------------------------------------------
        glue_jobs_dir = Path(__file__).resolve().parents[2] / "glue_jobs"
        rds_to_raw_script = s3_assets.Asset(
            self,
            "RdsToRawScriptAsset",
            path=str(glue_jobs_dir / "rds_to_raw.py"),
        )
        raw_to_iceberg_script = s3_assets.Asset(
            self,
            "RawToIcebergScriptAsset",
            path=str(glue_jobs_dir / "raw_to_iceberg.py"),
        )
        iceberg_to_olap_script = s3_assets.Asset(
            self,
            "IcebergToOlapScriptAsset",
            path=str(glue_jobs_dir / "iceberg_to_olap.py"),
        )

        # ------------------------------------------------------------------
        # 2. IAM Role cho AWS Glue Jobs
        # ------------------------------------------------------------------
        self.glue_role = iam.Role(
            self,
            "GlueEtlJobRole",
            role_name=f"{deploy_env}-{project_name}-glue-role",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSGlueServiceRole"
                )
            ],
        )

        raw_bucket.grant_read_write(self.glue_role)
        staging_bucket.grant_read_write(self.glue_role)
        rds_to_raw_script.grant_read(self.glue_role)
        raw_to_iceberg_script.grant_read(self.glue_role)
        iceberg_to_olap_script.grant_read(self.glue_role)
        job_config_table.grant_read_data(self.glue_role)
        job_log_table.grant_read_write_data(self.glue_role)

        # Cấp quyền đọc các secret thuộc prefix {deploy_env}/* (VD: dev/src/t24_mysql)
        self.glue_role.add_to_policy(
            iam.PolicyStatement(
                actions=["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"],
                resources=[
                    f"arn:aws:secretsmanager:{self.region}:{self.account}:secret:{deploy_env}/*"
                ],
            )
        )

        # ------------------------------------------------------------------
        # 3. Networking: Security Group + VPC Endpoint Secrets Manager + Glue Connection
        # ------------------------------------------------------------------
        self.glue_sg = ec2.SecurityGroup(
            self,
            "GlueJobSg",
            vpc=vpc,
            security_group_name=f"{deploy_env}-{project_name}-glue-sg",
            description="Security group for AWS Glue Spark jobs",
            allow_all_outbound=True,
        )

        # Bắt buộc đối với AWS Glue: tự mở all-traffic nội bộ để Spark driver & executor nói chuyện
        self.glue_sg.add_ingress_rule(
            peer=self.glue_sg,
            connection=ec2.Port.all_traffic(),
            description="Required self-referencing rule for AWS Glue Spark workers",
        )

        # Mở port 3306 trên RDS Security Group cho phép Glue nối vào MySQL
        ec2.CfnSecurityGroupIngress(
            self,
            "AllowGlueToRdsMysql",
            group_id=rds_sg.security_group_id,
            source_security_group_id=self.glue_sg.security_group_id,
            ip_protocol="tcp",
            from_port=3306,
            to_port=3306,
            description="Allow AWS Glue jobs to connect to RDS MySQL",
        )

        # Mở port 5432 trên OLAP Security Group cho phép Glue nối vào PostgreSQL
        ec2.CfnSecurityGroupIngress(
            self,
            "AllowGlueToOlapPostgres",
            group_id=olap_sg.security_group_id,
            source_security_group_id=self.glue_sg.security_group_id,
            ip_protocol="tcp",
            from_port=5432,
            to_port=5432,
            description="Allow AWS Glue jobs to connect to OLAP PostgreSQL",
        )

        # Chọn 1 subnet đầu tiên để đặt cả Glue Connection & Secrets Manager Endpoint (tiết kiệm phí)
        target_subnet = vpc.public_subnets[0]

        # Vì VPC không có NAT Gateway ($0), Glue chạy trong VPC cần Interface Endpoint để gọi
        # Secrets Manager và AWS Glue Data Catalog (Iceberg GlueCatalog gọi API glue.<region>.amazonaws.com).
        # (S3 & DynamoDB đã có Gateway Endpoint miễn phí trong NetworkStack)
        self.secrets_manager_endpoint = ec2.InterfaceVpcEndpoint(
            self,
            "SecretsManagerVpcEndpoint",
            vpc=vpc,
            service=ec2.InterfaceVpcEndpointAwsService.SECRETS_MANAGER,
            subnets=ec2.SubnetSelection(subnets=[target_subnet]),
            security_groups=[self.glue_sg],
            private_dns_enabled=True,
        )

        self.glue_vpc_endpoint = ec2.InterfaceVpcEndpoint(
            self,
            "GlueApiVpcEndpoint",
            vpc=vpc,
            service=ec2.InterfaceVpcEndpointAwsService.GLUE,
            subnets=ec2.SubnetSelection(subnets=[target_subnet]),
            security_groups=[self.glue_sg],
            private_dns_enabled=True,
        )

        connection_name = f"{deploy_env}-{project_name}-vpc-conn"
        self.glue_connection = glue.CfnConnection(
            self,
            "GlueVpcConnection",
            catalog_id=self.account,
            connection_input=glue.CfnConnection.ConnectionInputProperty(
                name=connection_name,
                connection_type="NETWORK",
                description="VPC Network connection for Glue jobs to reach RDS and Secrets Manager",
                physical_connection_requirements=glue.CfnConnection.PhysicalConnectionRequirementsProperty(
                    availability_zone=target_subnet.availability_zone,
                    subnet_id=target_subnet.subnet_id,
                    security_group_id_list=[self.glue_sg.security_group_id],
                ),
            ),
        )

        # ------------------------------------------------------------------
        # 4. AWS Glue Spark Job: Stage 01_RAW (RDS -> S3 Parquet)
        # ------------------------------------------------------------------
        self.rds_to_raw_job = glue.CfnJob(
            self,
            "GlueRdsToRawJob",
            name="glue-rds-to-raw",
            description="Stage 01_RAW: Dynamic metadata-driven extract from RDS to S3 Parquet",
            role=self.glue_role.role_arn,
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=60,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=5,
            ),
            connections=glue.CfnJob.ConnectionsListProperty(
                connections=[connection_name],
            ),
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=rds_to_raw_script.s3_object_url,
            ),
            default_arguments={
                "--job-language": "python",
                "--enable-metrics": "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "false",
                "--Stage_key": "01_RAW",
                "--CONFIG_TABLE": job_config_table.table_name,
                "--AWS_REGION": self.region,
                "--Pipeline_ID": "",
                "--Business_Date": "",

            },
        )
        self.rds_to_raw_job.node.add_dependency(self.glue_connection)
        self.rds_to_raw_job.node.add_dependency(self.secrets_manager_endpoint)

        # ------------------------------------------------------------------
        # 5. AWS Glue Spark Job: Stage 02_STAGING (S3 RAW Parquet -> S3 Iceberg)
        # Không cần gắn VPC Connection vì chỉ giao tiếp với S3, DynamoDB, Glue Catalog
        # ------------------------------------------------------------------
        iceberg_spark_conf = " ".join(
            [
                "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
                "--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
                f"--conf spark.sql.catalog.glue_catalog.warehouse=s3://{staging_bucket.bucket_name}/",
                "--conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
                "--conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
            ]
        )

        self.raw_to_iceberg_job = glue.CfnJob(
            self,
            "GlueRawToIcebergJob",
            name="glue-raw-to-iceberg",
            description="Stage 02_STAGING: Dynamic metadata-driven RAW Parquet to Apache Iceberg",
            role=self.glue_role.role_arn,
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=60,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=5,
            ),
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=raw_to_iceberg_script.s3_object_url,
            ),
            default_arguments={
                "--job-language": "python",
                "--datalake-formats": "iceberg",
                "--conf": iceberg_spark_conf,
                "--enable-metrics": "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "false",
                "--Stage_key": "02_STAGING",
                "--CONFIG_TABLE": job_config_table.table_name,
                "--AWS_REGION": self.region,
                "--Pipeline_ID": "",
                "--Business_Date": "",
            },
        )

        # ------------------------------------------------------------------
        # 6. AWS Glue Spark Job: Stage 03_OLAP (S3 Iceberg -> OLAP PostgreSQL)
        # Cần cả cấu hình Iceberg lẫn VPC Connection (để nối tới OLAP Postgres + Secrets Manager)
        # ------------------------------------------------------------------
        self.iceberg_to_olap_job = glue.CfnJob(
            self,
            "GlueIcebergToOlapJob",
            name="glue-iceberg-to-olap",
            description="Stage 03_OLAP: Dynamic metadata-driven Apache Iceberg to OLAP PostgreSQL",
            role=self.glue_role.role_arn,
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=2,
            timeout=60,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=5,
            ),
            connections=glue.CfnJob.ConnectionsListProperty(
                connections=[connection_name],
            ),
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=iceberg_to_olap_script.s3_object_url,
            ),
            default_arguments={
                "--job-language": "python",
                "--datalake-formats": "iceberg",
                "--conf": iceberg_spark_conf,
                "--enable-metrics": "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-spark-ui": "false",
                "--Stage_key": "03_OLAP",
                "--CONFIG_TABLE": job_config_table.table_name,
                "--AWS_REGION": self.region,
                "--Pipeline_ID": "",
                "--Business_Date": "",
            },
        )
        self.iceberg_to_olap_job.node.add_dependency(self.glue_connection)
        self.iceberg_to_olap_job.node.add_dependency(self.secrets_manager_endpoint)
        self.iceberg_to_olap_job.node.add_dependency(self.glue_vpc_endpoint)

        CfnOutput(self, "GlueRdsToRawJobName", value=self.rds_to_raw_job.name)
        CfnOutput(self, "GlueRawToIcebergJobName", value=self.raw_to_iceberg_job.name)
        CfnOutput(self, "GlueIcebergToOlapJobName", value=self.iceberg_to_olap_job.name)
        CfnOutput(self, "GlueConnectionName", value=connection_name)
        CfnOutput(self, "GlueScriptS3Uri", value=rds_to_raw_script.s3_object_url)
        CfnOutput(self, "GlueIcebergScriptS3Uri", value=raw_to_iceberg_script.s3_object_url)
        CfnOutput(self, "GlueOlapScriptS3Uri", value=iceberg_to_olap_script.s3_object_url)
        CfnOutput(self, "GlueRoleArn", value=self.glue_role.role_arn)
