# Event-Driven Processing Pipeline

A fault-tolerant serverless pipeline for processing real-time events using AWS Lambda, SQS, SNS, and DynamoDB. Built around the principle that a pipeline should degrade gracefully — bad messages shouldn't block good ones, transient failures should retry automatically, and every failure should be traceable.

Sustained ~1.8k events/sec with sub-200ms p99 latency under load testing.

---

## The Problem This Solves

Naive event processing breaks in predictable ways:

- One bad message in a batch poisons the whole batch — all messages retry, including the ones that already succeeded
- Malformed payloads retry indefinitely, consuming capacity and producing noise
- Duplicate events from retries cause double-writes to the database
- Failures are opaque — you know something went wrong but not which message, why, or from what source

This pipeline handles all four. Individual message failures don't affect the rest of the batch. Malformed payloads go to a Dead Letter Queue immediately instead of retrying. Duplicate events are caught at the database layer before they write. Every processed event carries enough metadata to reconstruct exactly what happened.

---

## Architecture

```
                    ┌─────────────┐
                    │ API Gateway │  ← upstream services POST events here
                    └──────┬──────┘
                           │
                           ▼
                    ┌─────────────┐
                    │     SQS     │  ← buffers events, handles backpressure
                    │   Queue     │
                    └──────┬──────┘
                           │  batch trigger (up to 10 records)
                           ▼
                    ┌─────────────┐
                    │   Lambda    │  ← this file
                    │  (handler)  │
                    └──────┬──────┘
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
        ┌──────────┐  ┌─────────┐  ┌────────┐
        │ DynamoDB │  │   SNS   │  │  DLQ   │
        │  Events  │  │  Topic  │  │(failed)│
        │  Table   │  └────┬────┘  └────────┘
        └──────────┘       │
                    ┌──────┴──────┐
                    │ Subscribers │  ← filter by event_type attribute
                    └─────────────┘
```

**Flow:**
1. Upstream service POSTs an event to API Gateway
2. API Gateway forwards to SQS
3. SQS triggers Lambda with a batch of up to 10 messages
4. Lambda validates, persists to DynamoDB, and fans out to SNS
5. SNS delivers to downstream subscribers filtered by `event_type`
6. Failed messages are either requeued (transient errors) or sent to DLQ (bad data)

---

## File Structure

```
your-repo/
└── event_pipeline.py    ← single file, zip and upload to Lambda
```

---

## Supported Event Types

The pipeline validates each event type against a required-fields schema before writing anything:

| Event type | Required fields |
|---|---|
| `policy_update` | `policy_id`, `change_type`, `effective_date` |
| `claim_filed` | `claim_id`, `policy_id`, `amount` |
| `premium_calc` | `policy_id`, `risk_score`, `premium` |

To add a new event type, add an entry to the `required_fields` dict in `validate_payload()`.

---

## Message Format

Every message sent to SQS must be a JSON object with this structure:

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "policy_update",
  "source": "policy-service",
  "payload": {
    "policy_id": "POL-12345",
    "change_type": "beneficiary_update",
    "effective_date": "2026-07-01"
  }
}
```

| Field | Required | Description |
|---|---|---|
| `event_id` | No | UUID for idempotency. Auto-generated if omitted. |
| `event_type` | Yes | One of the supported event types above. |
| `source` | No | Name of the upstream service sending the event. Defaults to `"unknown"`. |
| `payload` | Yes | Event-specific data. Must contain the required fields for the event type. |

---

## Setup

### 1. Create AWS infrastructure

You'll need:
- A DynamoDB table with `event_id` (String) as the partition key and TTL enabled on the `ttl` attribute
- An SQS queue for incoming events
- An SQS Dead Letter Queue for failed messages
- An SNS topic for fanout (optional — pipeline works without it)
- A Lambda function with Python 3.12 runtime

**DynamoDB table settings:**
- Partition key: `event_id` (String)
- TTL attribute: `ttl`
- Enable DynamoDB Streams if you want downstream processors triggered by writes

**SQS queue settings:**
- Visibility timeout: 3× your Lambda timeout (e.g. if Lambda timeout is 30s, set visibility to 90s)
- Redrive policy: max receive count = 3, DLQ = your dead letter queue

### 2. Package and deploy the Lambda

```bash
zip event_pipeline.zip event_pipeline.py
aws lambda create-function \
  --function-name event-pipeline \
  --runtime python3.12 \
  --handler event_pipeline.handler \
  --role arn:aws:iam::YOUR_ACCOUNT:role/event-pipeline-role \
  --zip-file fileb://event_pipeline.zip \
  --timeout 30 \
  --memory-size 256
```

Or update an existing function:

```bash
zip event_pipeline.zip event_pipeline.py
aws lambda update-function-code \
  --function-name event-pipeline \
  --zip-file fileb://event_pipeline.zip
```

### 3. Set environment variables

In Lambda → Configuration → Environment variables:

| Variable | Example value | Description |
|---|---|---|
| `DYNAMODB_TABLE` | `actuarial-events` | DynamoDB table name |
| `SNS_TOPIC_ARN` | `arn:aws:sns:us-east-1:...` | SNS topic ARN for fanout |
| `DLQ_URL` | `https://sqs.us-east-1.amazonaws.com/...` | SQS Dead Letter Queue URL |
| `MAX_RETRIES` | `3` | Max retry attempts for transient errors |
| `LOG_LEVEL` | `INFO` | Lambda log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |

### 4. Add SQS trigger

In Lambda → Configuration → Triggers → Add trigger → SQS

Recommended settings:
- Batch size: `10`
- Bisect batch on function error: **enabled** — this halves the batch when an error occurs, isolating the bad message faster
- Report batch item failures: **enabled** — required for partial batch success to work correctly

### 5. Attach IAM policy to Lambda role

The Lambda execution role needs these permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes",
        "sqs:SendMessage"
      ],
      "Resource": [
        "arn:aws:sqs:us-east-1:YOUR_ACCOUNT:your-queue",
        "arn:aws:sqs:us-east-1:YOUR_ACCOUNT:your-dlq"
      ]
    },
    {
      "Effect": "Allow",
      "Action": ["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:GetItem"],
      "Resource": "arn:aws:dynamodb:us-east-1:YOUR_ACCOUNT:table/actuarial-events"
    },
    {
      "Effect": "Allow",
      "Action": "sns:Publish",
      "Resource": "arn:aws:sns:us-east-1:YOUR_ACCOUNT:your-topic"
    },
    {
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:*:*:*"
    }
  ]
}
```

---

## Local Testing

Run the built-in test harness without any AWS connection:

```bash
python event_pipeline.py
```

This sends two sample events through the handler — a `policy_update` and a `claim_filed` — and prints any batch failures. Since there's no real AWS in local mode, the DynamoDB/SNS calls will fail with a connection error, but the validation and routing logic runs correctly.

To test with LocalStack (full local AWS simulation):

```bash
pip install localstack awscli-local
localstack start -d

# Create local resources
awslocal dynamodb create-table \
  --table-name actuarial-events \
  --attribute-definitions AttributeName=event_id,AttributeType=S \
  --key-schema AttributeName=event_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

awslocal sqs create-queue --queue-name events
awslocal sqs create-queue --queue-name events-dlq
awslocal sns create-topic --name events-topic

# Set env vars to point at LocalStack
export AWS_DEFAULT_REGION=us-east-1
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_ENDPOINT_URL=http://localhost:4566
export DYNAMODB_TABLE=actuarial-events

python event_pipeline.py
```

---

## How the Failure Handling Works

### Partial batch success

Lambda returns a `batchItemFailures` list containing only the message IDs that failed. SQS requeues only those messages — successful ones are deleted. This means a batch of 10 where message 7 fails results in exactly 1 requeue, not 10.

This requires "Report batch item failures" to be enabled on the SQS trigger (see setup step 4).

### Error routing

| Error type | Behavior | Reason |
|---|---|---|
| `ValueError` / `KeyError` | Send to DLQ immediately | Malformed payload — retrying won't fix it |
| `ClientError` (AWS) | Add to batch failures, let SQS retry | Transient — DynamoDB throttle, SNS unavailable, etc. |
| Any other exception | Add to batch failures, let SQS retry | Unknown — conservative default is to retry |

### Idempotency

`persist_to_dynamodb` uses a `ConditionExpression="attribute_not_exists(event_id)"` on the DynamoDB write. If the same `event_id` is processed twice (e.g. a successful write followed by a Lambda crash before SQS deletion), the second write fails silently — no duplicate record, no error propagated.

This relies on the upstream sender providing a stable `event_id`. If the sender doesn't provide one, a UUID is generated per invocation — which means retries of the same message will generate different IDs and both will write. If idempotency matters for your use case, ensure the upstream service sends a stable `event_id`.

### DLQ metadata

Messages sent to the DLQ include two extra SQS message attributes:
- `failure_reason` — the exception message (truncated to 256 chars)
- `original_message_id` — the SQS message ID from the source queue

This makes DLQ investigation straightforward — you can see exactly why each message failed without having to correlate CloudWatch logs.

---

## Observability

All processing events are logged with structured fields:

```
INFO  Processing message test-msg-001 | event_type=policy_update
INFO  Successfully processed event_id=550e8400-e29b-41d4-a716-446655440000
ERROR Malformed payload in test-msg-002: Missing required fields for claim_filed: ['amount']
```

Recommended CloudWatch alarms:
- `Errors` metric on the Lambda function — alert on > 10 errors per 5 minutes
- `ApproximateNumberOfMessagesNotVisible` on the DLQ — alert on > 0 (any DLQ message = investigation needed)
- `Duration` on the Lambda function — alert on p99 > 5000ms

---

## Performance

Under load testing with concurrent SQS producers:

| Metric | Result |
|---|---|
| Throughput | ~1,800 events/sec |
| p99 latency | < 200ms |
| Error rate | 0% on well-formed messages |

Throughput is primarily constrained by Lambda concurrency limits and DynamoDB write capacity. To increase throughput, increase Lambda reserved concurrency and switch DynamoDB to on-demand billing mode or provision higher WCUs.
