import json
import os
import time
import boto3
from botocore.exceptions import ClientError


def get_client(service: str):
    kwargs = {"region_name": os.getenv("AWS_DEFAULT_REGION", "us-east-1")}
    endpoint = os.getenv("AWS_ENDPOINT_URL")
    if endpoint:
        kwargs["endpoint_url"] = endpoint
    return boto3.client(service, **kwargs)


def process_message(s3, dynamodb, body: dict):
    bucket = body["bucket"]
    key = body["key"]

    obj = s3.get_object(Bucket=bucket, Key=key)
    order = json.loads(obj["Body"].read().decode("utf-8"))

    # Schema validation: reject negative or missing amounts
    if order.get("amount_usd", 0) <= 0:
        raise ValueError(f"Invalid order amount: {order.get('amount_usd')}")

    try:
        dynamodb.put_item(
            TableName="Orders",
            Item={
                "OrderId": {"S": order["order_id"]},
                "CustomerId": {"S": order["customer_id"]},
                "Item": {"S": order["item"]},
                "AmountUsd": {"N": str(order["amount_usd"])},
                "Status": {"S": "PROCESSED"},
            },
            ConditionExpression="attribute_not_exists(OrderId)",
        )
        print(f"[OK] Stored order {order['order_id']} in DynamoDB")
    except ClientError as err:
        if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
            print(f"[SKIP] Duplicate order {order['order_id']} already processed")
        else:
            raise


def main():
    s3 = get_client("s3")
    sqs = get_client("sqs")
    dynamodb = get_client("dynamodb")

    queue_url = sqs.get_queue_url(QueueName="order-processor-events")["QueueUrl"]

    print("Hardened consumer listening... Press Ctrl+C to stop.")
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=5,
            WaitTimeSeconds=2,
            AttributeNames=["ApproximateReceiveCount"],
        )
        messages = resp.get("Messages", [])
        if not messages:
            time.sleep(1)
            continue

        for msg in messages:
            attempt = msg.get("Attributes", {}).get("ApproximateReceiveCount", "1")
            try:
                body = json.loads(msg["Body"])
                process_message(s3, dynamodb, body)
                sqs.delete_message(
                    QueueUrl=queue_url,
                    ReceiptHandle=msg["ReceiptHandle"],
                )
            except Exception as exc:
                print(f"[FAIL attempt {attempt}] Message {msg.get('MessageId')}: {exc}")


if __name__ == "__main__":
    main()
