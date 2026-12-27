from aws_cdk import (
    CfnOutput,
    RemovalPolicy,
    Stack,
    aws_s3 as s3,
)
from constructs import Construct


class S3Stack(Stack):
    """Tạo 2 S3 Buckets cho tầng RAW (Parquet) và STAGING (Apache Iceberg)."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        project_name: str,
        deploy_env: str,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.raw_bucket = s3.Bucket(
            self,
            "RawBucket",
            bucket_name=f"{deploy_env}-{project_name}-raw",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        self.staging_bucket = s3.Bucket(
            self,
            "StagingBucket",
            bucket_name=f"{deploy_env}-{project_name}-staging",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        CfnOutput(self, "RawBucketName", value=self.raw_bucket.bucket_name)
        CfnOutput(self, "StagingBucketName", value=self.staging_bucket.bucket_name)
