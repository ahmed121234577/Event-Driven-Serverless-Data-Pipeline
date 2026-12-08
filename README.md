# Event-Driven Order Processor (S3 → SQS → DynamoDB)

A resilient, decoupled event-driven order ingestion pipeline built in Python (`boto3`) and tested locally against `aws-emulator` and StackPort.

## Architecture

```text
+-------------+       1. PutObject        +-----------------------------------+
|             | ------------------------> | S3: order-processor-raw-orders    |
| producer.py |                           +-----------------------------------+
|             |       2. SendMessage      +-----------------------------------+
|             | ------------------------> | SQS: order-processor-events       |
+-------------+                           +-----------------------------------+
                                                   |                  |
                                       3. Receive  |                  | RedrivePolicy
                                          Message  v                  | (maxReceiveCount = 2)
                                          +-------------+             v
                                          | consumer.py |   +---------------------------+
                                          +-------------+   | SQS: order-processor-dlq  |
                                                   |        +---------------------------+
                                       4. PutItem  |
                                       (Idempotent)|
                                                   v
                                          +-------------------+
                                          | DynamoDB: Orders  |
                                          +-------------------+
```

## Key Engineering Patterns Implemented

* **Asynchronous Decoupling (`S3` + `SQS`):** Raw payloads are stored in S3 while lightweight event pointers travel over SQS, allowing the producer and consumer to scale and fail independently.
* **Poison-Pill Isolation (`DLQ` + `RedrivePolicy`):** Messages that fail schema validation or JSON parsing are left unacknowledged (`VisibilityTimeout = 5s`). After 2 failed receives, SQS automatically routes them to `order-processor-dlq` so bad payloads never block healthy traffic.
* **Idempotent Writes (`ConditionExpression`):** DynamoDB `PutItem` uses `attribute_not_exists(OrderId)` to safely ignore duplicate SQS deliveries (`at-least-once` delivery guarantee) without overwriting existing records.
* **Least-Privilege IAM Policy (`iam-consumer-policy.json`):** Restricts the consumer role to `s3:GetObject` on `orders/*`, queue consumption actions on `order-processor-events`, and `dynamodb:PutItem` on `Orders`.

## Project Structure

```text
order-processor/
├── setup_infra.py            # Provisions S3 bucket, SQS queue + DLQ redrive policy, and DynamoDB table
├── producer.py               # Uploads JSON orders to S3 and publishes event references to SQS
├── consumer.py               # Polls SQS, validates payloads, writes idempotently to DynamoDB
├── iam-consumer-policy.json  # Production least-privilege IAM permissions for the consumer
└── README.md
```

## Local Setup & Execution

1. Start `aws-emulator` and load environment variables:

```bash
source ~/emulator-env.sh
```

2. Install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install boto3
```

3. Provision local AWS resources:

```bash
python3 setup_infra.py
```

4. Run the consumer and publish orders:

```bash
# Terminal A
python3 consumer.py

# Terminal B
python3 producer.py
```