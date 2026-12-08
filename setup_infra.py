import json
import os
import boto3


def get_client(service: str):
    kwargs = {"region_name": os.getenv("AWS_DEFAULT_REGION", "us-east-1")}
    endpoint = os.getenv("AWS_ENDPOINT_URL")
    if endpoint:
        kwargs["endpoint_url"] = endpoint
    return boto3.client(service, **kwargs)


def main():
    s3 = get_client("s3")
    sqs = get_client("sqs")
    dynamodb = get_client("dynamodb")

    bucket_name = "order-processor-raw-orders"
    dlq_name = "order-processor-dlq"
    queue_name = "order-processor-events"
    table_name = "Orders"

    s3.create_bucket(Bucket=bucket_name)

    # 1. Create the DLQ first to retrieve its ARN
    dlq_url = sqs.create_queue(QueueName=dlq_name)["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(
        QueueUrl=dlq_url,
        AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]

    # 2. Attach RedrivePolicy to the main queue (quarantine after 2 failed receives)
    redrive_policy = json.dumps({
        "deadLetterTargetArn": dlq_arn,
        "maxReceiveCount": "2",
    })
    queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    sqs.set_queue_attributes(
        QueueUrl=queue_url,
        Attributes={
            "VisibilityTimeout": "5",
            "RedrivePolicy": redrive_policy,
        },
    )
    ["QueueUrl"] if False else sqs.create_queue(
        QueueName=queue_name,
        Attributes={
            "VisibilityTimeout": "5",
            "RedrivePolicy": redrive_policy,
        },
    )["QueueUrl"]

    try:
        dynamodb.create_table(
            TableName=table_name,
            KeySchema=[{"AttributeName": "OrderId", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "OrderId", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
    except dynamodb.exceptions.ResourceInUseException:
        pass

    print("Provisioned with DLQ:")
    print(f"  S3 Bucket : {bucket_name}")
    print(f"  DLQ ARN   : {dlq_arn}")
    print(f"  SQS Queue : {queue_url}")
    print(f"  DynamoDB  : {table_name}")


if __name__ == "__main__":
    main()
