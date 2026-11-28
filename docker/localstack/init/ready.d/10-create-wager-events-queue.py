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

dlq_url = sqs.create_queue(
    QueueName="wager-transactions-dlq.fifo",
    Attributes={
        "FifoQueue": "true",
        "ContentBasedDeduplication": "false",
    },
)["QueueUrl"]
dlq_arn = sqs.get_queue_attributes(
    QueueUrl=dlq_url,
    AttributeNames=["QueueArn"],
)["Attributes"]["QueueArn"]

max_receive_count = int(os.environ.get("SQS_CONSUMER_MAX_RECEIVE_COUNT", "5"))
if max_receive_count < 1:
    raise ValueError("SQS_CONSUMER_MAX_RECEIVE_COUNT must be positive")

try:
    transaction_queue_url = sqs.get_queue_url(QueueName="wager-transactions.fifo")["QueueUrl"]
except sqs.exceptions.QueueDoesNotExist:
    transaction_queue_url = sqs.create_queue(
        QueueName="wager-transactions.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "false"},
    )["QueueUrl"]

sqs.set_queue_attributes(
    QueueUrl=transaction_queue_url,
    Attributes={
        "RedrivePolicy": __import__("json").dumps({
            "deadLetterTargetArn": dlq_arn,
            "maxReceiveCount": max_receive_count,
        })
    },
)
