import json
from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    Stack,
    aws_dynamodb as dynamodb,
    aws_ec2 as ec2,
    aws_events as events,
    aws_events_targets as targets,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_stepfunctions as sfn,
)
from constructs import Construct


class OrchestrationStack(Stack):
    """Tầng điều phối tự động (Metadata-Driven Orchestration):
    1. Child Step Function: Đọc etl_job_config -> chạy tuần tự các stage (01_RAW -> 02_STAGING -> 03_OLAP)
    2. Lambda Planner (trong VPC): Quét etl_pipelines -> check schedule_cron & ready_check_key ở MySQL -> đẩy QUEUED vào etl_job_log
    3. Lambda Dispatcher: Đếm slot RUNNING, bốc tối đa MAX_CONCURRENCY item QUEUED (FIFO) -> gọi Child Step Function
    4. EventBridge Rules:
       - Bắt sự kiện Child Step Function hoàn thành -> gọi Dispatcher giải phóng slot & bốc job tiếp
       - Lịch định kỳ gọi Planner & Dispatcher
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        project_name: str,
        deploy_env: str,
        vpc: ec2.IVpc,
        glue_sg: ec2.ISecurityGroup,
        pipelines_table: dynamodb.ITable,
        job_config_table: dynamodb.ITable,
        job_log_table: dynamodb.ITable,
        max_concurrency: int = 3,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        repo_root = Path(__file__).resolve().parents[2]
        lambdas_dir = repo_root / "lambdas"

        # ------------------------------------------------------------------
        # 1. Child Step Function (chạy tuần tự các stage cho 1 pipeline)
        # ------------------------------------------------------------------
        sfn_role = iam.Role(
            self,
            "ChildPipelineSfnRole",
            role_name=f"{deploy_env}-{project_name}-child-sfn-role",
            assumed_by=iam.ServicePrincipal("states.amazonaws.com"),
        )
        job_config_table.grant_read_data(sfn_role)
        sfn_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "glue:StartJobRun",
                    "glue:GetJobRun",
                    "glue:GetJobRuns",
                    "glue:BatchStopJobRun",
                ],
                resources=["*"],
            )
        )

        # ASL definition: Query etl_job_config (sorted by stage_key) -> Map MaxConcurrency=1 -> glue:startJobRun.sync
        sfn_definition = {
            "Comment": "Metadata-driven sequential Glue pipeline runner per table",
            "StartAt": "GetPipelineStages",
            "States": {
                "GetPipelineStages": {
                    "Type": "Task",
                    "Resource": "arn:aws:states:::aws-sdk:dynamodb:query",
                    "Parameters": {
                        "TableName": job_config_table.table_name,
                        "KeyConditionExpression": "pipeline_id = :pid",
                        "ExpressionAttributeValues": {
                            ":pid": {"S.$": "$.pipeline_id"}
                        },
                        "ScanIndexForward": True,
                    },
                    "ResultPath": "$.stages_result",
                    "Next": "HasStages",
                },
                "HasStages": {
                    "Type": "Choice",
                    "Choices": [
                        {
                            "Variable": "$.stages_result.Count",
                            "NumericGreaterThan": 0,
                            "Next": "RunStagesSequentially",
                        }
                    ],
                    "Default": "NoStagesFound",
                },
                "NoStagesFound": {"Type": "Succeed"},
                "RunStagesSequentially": {
                    "Type": "Map",
                    "ItemsPath": "$.stages_result.Items",
                    "MaxConcurrency": 1,
                    "ItemSelector": {
                        "stage.$": "$$.Map.Item.Value",
                        "pipeline_id.$": "$.pipeline_id",
                        "business_date.$": "$.business_date",
                        "run_id.$": "$.run_id",
                    },
                    "ItemProcessor": {
                        "ProcessorConfig": {"Mode": "INLINE"},
                        "StartAt": "RunGlueStage",
                        "States": {
                            "RunGlueStage": {
                                "Type": "Task",
                                "Resource": "arn:aws:states:::glue:startJobRun.sync",
                                "Parameters": {
                                    "JobName.$": "$.stage.glue_job_name.S",
                                    "Arguments": {
                                        "--Pipeline_ID.$": "$.pipeline_id",
                                        "--Stage_key.$": "$.stage.stage_key.S",
                                        "--Business_Date.$": "$.business_date",
                                    },
                                },
                                "Retry": [
                                    {
                                        "ErrorEquals": [
                                            "Glue.ConcurrentRunsExceededException",
                                            "Glue.AWSGlueException",
                                        ],
                                        "IntervalSeconds": 30,
                                        "MaxAttempts": 3,
                                        "BackoffRate": 2.0,
                                    }
                                ],
                                "End": True,
                            }
                        },
                    },
                    "End": True,
                },
            },
        }

        self.child_sfn = sfn.StateMachine(
            self,
            "ChildPipelineStateMachine",
            state_machine_name=f"{deploy_env}-{project_name}-runner-sfn",
            definition_body=sfn.DefinitionBody.from_string(json.dumps(sfn_definition)),
            role=sfn_role,
            timeout=Duration.hours(4),
        )

        # ------------------------------------------------------------------
        # 2. Lambda Layer chứa pymysql (thuần Python) cho Lambda Planner
        # ------------------------------------------------------------------
        pymysql_layer_dir = lambdas_dir / "layers" / "pymysql"
        pymysql_layer = lambda_.LayerVersion(
            self,
            "PyMysqlLayer",
            layer_version_name=f"{deploy_env}-{project_name}-pymysql",
            code=lambda_.Code.from_asset(str(pymysql_layer_dir)),
            compatible_runtimes=[lambda_.Runtime.PYTHON_3_11],
            description="Pure-Python PyMySQL driver for Lambda Planner ready-check",
        )

        # ------------------------------------------------------------------
        # 3. Lambda Planner (chạy trong VPC dùng chung glue_sg -> nối sẵn MySQL 3306,
        #    DynamoDB Gateway Endpoint & Secrets Manager Interface Endpoint)
        # ------------------------------------------------------------------
        self.planner_fn = lambda_.Function(
            self,
            "EtlPlannerLambda",
            function_name=f"{deploy_env}-{project_name}-planner",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="handler.handler",
            code=lambda_.Code.from_asset(str(lambdas_dir / "planner")),
            layers=[pymysql_layer],
            timeout=Duration.seconds(60),
            memory_size=256,
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnets=[vpc.public_subnets[0]]),
            allow_public_subnet=True,
            security_groups=[glue_sg],
            environment={
                "PIPELINES_TABLE": pipelines_table.table_name,
                "JOB_LOG_TABLE": job_log_table.table_name,
                "DEFAULT_READY_SECRET": f"{deploy_env}/src/t24_mysql",
                "DEFAULT_READY_SCHEMA": "t24",
                "DEFAULT_READY_TABLE": "etl_source_ready_flags",
                "LOG_TTL_DAYS": "90",
            },
        )
        pipelines_table.grant_read_data(self.planner_fn)
        job_log_table.grant_read_write_data(self.planner_fn)
        self.planner_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"],
                resources=[
                    f"arn:aws:secretsmanager:{self.region}:{self.account}:secret:{deploy_env}/*"
                ],
            )
        )

        # ------------------------------------------------------------------
        # 4. Lambda Dispatcher (chạy ngoài VPC -> nhanh, không tốn ENI)
        # ------------------------------------------------------------------
        self.dispatcher_fn = lambda_.Function(
            self,
            "EtlDispatcherLambda",
            function_name=f"{deploy_env}-{project_name}-dispatcher",
            runtime=lambda_.Runtime.PYTHON_3_11,
            handler="handler.handler",
            code=lambda_.Code.from_asset(str(lambdas_dir / "dispatcher")),
            timeout=Duration.seconds(60),
            memory_size=256,
            environment={
                "JOB_LOG_TABLE": job_log_table.table_name,
                "ACTIVE_QUEUE_GSI": "active-queue-index",
                "CHILD_SFN_ARN": self.child_sfn.state_machine_arn,
                "MAX_CONCURRENCY": str(max_concurrency),
            },
        )
        job_log_table.grant_read_write_data(self.dispatcher_fn)
        self.child_sfn.grant_start_execution(self.dispatcher_fn)

        # ------------------------------------------------------------------
        # 5. EventBridge Rules
        # ------------------------------------------------------------------
        # Rule A: Khi Child Step Function hoàn thành -> gọi ngay Dispatcher giải phóng slot & bốc job mới
        events.Rule(
            self,
            "OnChildSfnStatusChangeRule",
            rule_name=f"{deploy_env}-{project_name}-on-sfn-done",
            event_pattern=events.EventPattern(
                source=["aws.states"],
                detail_type=["Step Functions Execution Status Change"],
                detail={
                    "stateMachineArn": [self.child_sfn.state_machine_arn],
                    "status": ["SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"],
                },
            ),
            targets=[targets.LambdaFunction(self.dispatcher_fn)],
        )

        # Rule B: Lịch chạy định kỳ gọi Planner (mỗi 15 phút) — tắt sẵn enabled=False cho demo đỡ chạy ngầm
        # Khi muốn bật tự động hoàn toàn, đổi enabled=True rồi cdk deploy!
        events.Rule(
            self,
            "PlannerScheduleRule",
            rule_name=f"{deploy_env}-{project_name}-planner-schedule",
            schedule=events.Schedule.rate(Duration.minutes(15)),
            enabled=False,
            targets=[targets.LambdaFunction(self.planner_fn)],
        )

        # Rule C: Lịch chạy định kỳ gọi Dispatcher (mỗi 5 phút) — tắt sẵn enabled=False cho demo
        events.Rule(
            self,
            "DispatcherScheduleRule",
            rule_name=f"{deploy_env}-{project_name}-dispatcher-schedule",
            schedule=events.Schedule.rate(Duration.minutes(5)),
            enabled=False,
            targets=[targets.LambdaFunction(self.dispatcher_fn)],
        )

        CfnOutput(self, "ChildStateMachineArn", value=self.child_sfn.state_machine_arn)
        CfnOutput(self, "PlannerLambdaName", value=self.planner_fn.function_name)
        CfnOutput(self, "DispatcherLambdaName", value=self.dispatcher_fn.function_name)
