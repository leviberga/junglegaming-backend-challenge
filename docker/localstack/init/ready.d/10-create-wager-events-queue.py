import os

import boto3

sqs = boto3.client(
    "sqs",
    endpoint_url="http://localhost:4566",
    region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
    aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
)
sqs.create_queue(
    QueueName="wager-events.fifo",
    Attributes={
        "FifoQueue": "true",
        "ContentBasedDeduplication": "false",
    },
)
