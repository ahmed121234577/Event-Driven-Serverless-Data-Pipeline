import json
import os
import uuid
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

    bucket_name = "order-processor-raw-orders"
    queue_name = "order-processor-events"
    queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]

    order_id = f"ord-{uuid.uuid4().hex[:8]}"
    order_payload = {
        "order_id": order_id,
        "customer_id": "cust-101",
        "item": "cloud-architect-course",
        "amount_usd": 49,
        "status": "CREATED",
    }

    object_key = f"orders/{order_id}.json"
    s3.put_object(
        Bucket=bucket_name,
        Key=object_key,
        Body=json.dumps(order_payload).encode("utf-8"),
        ContentType="application/json",
    )

    event = {
        "bucket": bucket_name,
        "key": object_key,
        "order_id": order_id,
    }
    sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(event))
    print(f"Published order {order_id} -> s3://{bucket_name}/{object_key}")


if __name__ == "__main__":
    main()
