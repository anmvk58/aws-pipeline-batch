from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
    aws_ec2 as ec2,
    aws_rds as rds,
)
from constructs import Construct


class RdsStack(Stack):
    """RDS MySQL sizing thấp nhất (db.t4g.micro, 20GB, Single-AZ) + Secrets Manager."""

    DATABASE = 't24'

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

        # Security Group cho RDS MySQL
        self.rds_sg = ec2.SecurityGroup(
            self,
            "SourceMysqlSg",
            vpc=vpc,
            security_group_name=f"{project_name}-source-mysql-sg",
            description="Allow MySQL (3306) access from developer IP and future Glue SG",
            allow_all_outbound=True,
        )

        # Chỉ mở port 3306 cho đúng IP máy cá nhân nếu người dùng truyền vào
        if allowed_cidr:
            self.rds_sg.add_ingress_rule(
                peer=ec2.Peer.ipv4(allowed_cidr),
                connection=ec2.Port.tcp(3306),
                description="Allow MySQL access from developer machine",
            )

        # Tạo RDS MySQL sizing thấp nhất (Free Tier eligible)
        # Tự động tạo Secret trên AWS Secrets Manager chứa host/port/username/password/dbname
        self.mysql_instance = rds.DatabaseInstance(
            self,
            "SourceMysqlDb",
            instance_identifier=f"{deploy_env}-source-mysql",
            engine=rds.DatabaseInstanceEngine.mysql(
                version=rds.MysqlEngineVersion.VER_8_0
            ),
            # db.t4g.micro: sizing thấp nhất, rẻ nhất & thuộc AWS Free Tier (750h/tháng)
            instance_type=ec2.InstanceType.of(
                ec2.InstanceClass.BURSTABLE4_GRAVITON,
                ec2.InstanceSize.MICRO,
            ),
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            security_groups=[self.rds_sg],
            publicly_accessible=True,
            credentials=rds.Credentials.from_generated_secret(
                username="admin",
                secret_name=f"{deploy_env}/src/t24_mysql",
            ),
            database_name=self.DATABASE,
            port=3306,
            # Dung lượng tối thiểu của RDS là 20 GB (thuộc Free Tier)
            allocated_storage=20,
            storage_type=rds.StorageType.GP2,
            storage_encrypted=True,
            # Tối ưu chi phí cho môi trường demo/dev
            multi_az=False,
            backup_retention=Duration.days(0),
            delete_automated_backups=True,
            deletion_protection=False,
            removal_policy=RemovalPolicy.DESTROY,
        )

        CfnOutput(
            self,
            "RdsEndpoint",
            value=self.mysql_instance.db_instance_endpoint_address,
            description="RDS MySQL Hostname",
        )
        CfnOutput(
            self,
            "RdsPort",
            value=self.mysql_instance.db_instance_endpoint_port,
            description="RDS MySQL Port",
        )
        CfnOutput(
            self,
            "RdsDatabaseName",
            value=self.DATABASE,
            description="Default Database Name",
        )
        CfnOutput(
            self,
            "RdsSecretName",
            value=self.mysql_instance.secret.secret_name,
            description="AWS Secrets Manager secret name for RDS credentials",
        )
        CfnOutput(
            self,
            "RdsSecretArn",
            value=self.mysql_instance.secret.secret_arn,
            description="AWS Secrets Manager secret ARN",
        )
