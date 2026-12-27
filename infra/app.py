#!/usr/bin/env python3
import os
import aws_cdk as cdk

from stacks.network_stack import NetworkStack
from stacks.rds_stack import RdsStack
from stacks.olap_rds_stack import OlapRdsStack
from stacks.dynamodb_stack import DynamoDbStack
from stacks.s3_stack import S3Stack
from stacks.glue_stack import GlueStack
from stacks.orchestration_stack import OrchestrationStack


app = cdk.App()

project_name = app.node.try_get_context("project_name") or "pipeline-data-aws"
my_ip = app.node.try_get_context("my_ip") or ""
deploy_env = app.node.try_get_context("deploy_env") or "dev"

env = cdk.Environment(
    account=os.getenv("CDK_DEFAULT_ACCOUNT"),
    region=os.getenv("CDK_DEFAULT_REGION", "ap-southeast-1"),
)

network_stack = NetworkStack(
    app,
    f"{project_name}-network-stack",
    project_name=project_name,
    env=env,
)

rds_stack = RdsStack(
    app,
    f"{project_name}-rds-stack",
    project_name=project_name,
    vpc=network_stack.vpc,
    allowed_cidr=my_ip,
    deploy_env=deploy_env,
    env=env,
)

olap_stack = OlapRdsStack(
    app,
    f"{project_name}-olap-stack",
    project_name=project_name,
    vpc=network_stack.vpc,
    allowed_cidr=my_ip,
    deploy_env=deploy_env,
    env=env,
)

dynamodb_stack = DynamoDbStack(
    app,
    f"{project_name}-dynamodb-stack",
    project_name=project_name,
    env=env,
)

s3_stack = S3Stack(
    app,
    f"{project_name}-s3-stack",
    project_name=project_name,
    deploy_env=deploy_env,
    env=env,
)

glue_stack = GlueStack(
    app,
    f"{project_name}-glue-stack",
    project_name=project_name,
    deploy_env=deploy_env,
    vpc=network_stack.vpc,
    rds_sg=rds_stack.rds_sg,
    olap_sg=olap_stack.olap_sg,
    raw_bucket=s3_stack.raw_bucket,
    staging_bucket=s3_stack.staging_bucket,
    job_config_table=dynamodb_stack.job_config_table,
    job_log_table=dynamodb_stack.job_log_table,
    env=env,
)

orchestration_stack = OrchestrationStack(
    app,
    f"{project_name}-orchestration-stack",
    project_name=project_name,
    deploy_env=deploy_env,
    vpc=network_stack.vpc,
    glue_sg=glue_stack.glue_sg,
    pipelines_table=dynamodb_stack.pipelines_table,
    job_config_table=dynamodb_stack.job_config_table,
    job_log_table=dynamodb_stack.job_log_table,
    max_concurrency=3,
    env=env,
)

# Tag chung cho toàn bộ resource để dễ theo dõi chi phí trên AWS Billing
cdk.Tags.of(app).add("Project", project_name)
cdk.Tags.of(app).add("Environment", "dev")
cdk.Tags.of(app).add("ManagedBy", "aws-cdk")

app.synth()
