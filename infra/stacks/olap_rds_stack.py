from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
    aws_ec2 as ec2,
    aws_rds as rds,
)
from constructs import Construct


class OlapRdsStack(Stack):
    """RDS PostgreSQL sizing thấp nhất (db.t4g.micro, 20GB, Single-AZ) giả lập OLAP DWH + Secrets Manager."""

    DATABASE = "dwh"

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        project_name: str,
        vpc: ec2.IVpc,
        allowed_cidr: str,
        deploy_env: str,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.olap_sg = ec2.SecurityGroup(
            self,
            "OlapPostgresSg",
            vpc=vpc,
            security_group_name=f"{project_name}-olap-postgres-sg",
            description="Allow PostgreSQL (5432) access from developer IP and Glue SG",
            allow_all_outbound=True,
        )

        if allowed_cidr:
            self.olap_sg.add_ingress_rule(
                peer=ec2.Peer.ipv4(allowed_cidr),
                connection=ec2.Port.tcp(5432),
                description="Allow PostgreSQL access from developer machine",
            )

        self.postgres_instance = rds.DatabaseInstance(
            self,
            "OlapPostgresDb",
            instance_identifier=f"{deploy_env}-olap-postgres",
            engine=rds.DatabaseInstanceEngine.postgres(
                version=rds.PostgresEngineVersion.VER_16
            ),
            # db.t4g.micro: sizing thấp nhất, rẻ nhất & thuộc AWS Free Tier
            instance_type=ec2.InstanceType.of(
                ec2.InstanceClass.BURSTABLE4_GRAVITON,
                ec2.InstanceSize.MICRO,
            ),
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            security_groups=[self.olap_sg],
            publicly_accessible=True,
            credentials=rds.Credentials.from_generated_secret(
                username="postgres",
                secret_name=f"{deploy_env}/olap/dwh_postgres",
            ),
            database_name=self.DATABASE,
            port=5432,
            allocated_storage=20,
            storage_type=rds.StorageType.GP2,
            storage_encrypted=True,
            multi_az=False,
            backup_retention=Duration.days(0),
            delete_automated_backups=True,
            deletion_protection=False,
            removal_policy=RemovalPolicy.DESTROY,
        )

        CfnOutput(
            self,
            "OlapEndpoint",
            value=self.postgres_instance.db_instance_endpoint_address,
            description="OLAP PostgreSQL Hostname",
        )
        CfnOutput(
            self,
            "OlapPort",
            value=self.postgres_instance.db_instance_endpoint_port,
            description="OLAP PostgreSQL Port",
        )
        CfnOutput(
            self,
            "OlapDatabaseName",
            value=self.DATABASE,
            description="OLAP Database Name",
        )
        CfnOutput(
            self,
            "OlapSecretName",
            value=self.postgres_instance.secret.secret_name,
            description="AWS Secrets Manager secret name for OLAP PostgreSQL",
        )
        CfnOutput(
            self,
            "OlapSecretArn",
            value=self.postgres_instance.secret.secret_arn,
            description="AWS Secrets Manager secret ARN for OLAP PostgreSQL",
        )
