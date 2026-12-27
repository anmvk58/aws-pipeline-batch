from aws_cdk import (
    CfnOutput,
    Stack,
    aws_ec2 as ec2,
)
from constructs import Construct


class NetworkStack(Stack):
    """VPC tối giản chi phí $0 (không NAT Gateway) cho demo pipeline."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        project_name: str,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # RDS bắt buộc cần ít nhất 2 AZs (kể cả Single-AZ).
        # nat_gateways=0 giúp tiết kiệm ~$32/tháng.
        self.vpc = ec2.Vpc(
            self,
            "PipelineVpc",
            vpc_name=f"{project_name}-vpc",
            ip_addresses=ec2.IpAddresses.cidr("10.0.0.0/16"),
            max_azs=2,
            nat_gateways=0,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24,
                )
            ],
        )

        # Gateway Endpoints cho S3 và DynamoDB hoàn toàn MIỄN PHÍ ($0),
        # chuẩn bị sẵn cho AWS Glue chạy trong VPC ở các bước sau.
        self.vpc.add_gateway_endpoint(
            "S3GatewayEndpoint",
            service=ec2.GatewayVpcEndpointAwsService.S3,
        )
        self.vpc.add_gateway_endpoint(
            "DynamoDbGatewayEndpoint",
            service=ec2.GatewayVpcEndpointAwsService.DYNAMODB,
        )

        CfnOutput(self, "VpcId", value=self.vpc.vpc_id)
