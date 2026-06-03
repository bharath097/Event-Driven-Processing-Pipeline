"""
event_pipeline.py
─────────────────
Fault-tolerant event-driven pipeline for real-time actuarial events.
Architecture: API Gateway → SQS → Lambda (this file) → DynamoDB + SNS fanout

To deploy:
  1. Zip this file and upload as a Lambda function (Python 3.12 runtime)
  2. Set the env vars below in Lambda configuration
  3. Add SQS as a trigger (batch size: 10, bisect on error: enabled)
  4. Attach the DLQ to the SQS queue for failed messages

Required IAM permissions for the Lambda role:
  - sqs:DeleteMessage, sqs:GetQueueAttributes, sqs:ReceiveMessage
  - dynamodb:PutItem, dynamodb:UpdateItem, dynamodb:GetItem
  - sns:Publish
  - logs:CreateLogGroup, logs:CreateLogStream, logs:PutLogEvents
"""

import json
import os
import time
import uuid
import logging
import boto3
from botocore.exceptions import ClientError
from datetime import datetime, timezone
from typing import Any

# ── Config (set as Lambda env vars) ─────────────────────────────────────────
TABLE_NAME   = os.environ.get("DYNAMODB_TABLE", "actuarial-events")
SNS_TOPIC    = os.environ.get("SNS_TOPIC_ARN", "")
DLQ_URL      = os.environ.get("DLQ_URL", "")
MAX_RETRIES  = int(os.environ.get("MAX_RETRIES", "3"))
LOG_LEVEL    = os.environ.get("LOG_LEVEL", "INFO")

logging.basicConfig(level=getattr(logging, LOG_LEVEL))
logger = logging.getLogger(__name__)

dynamodb = boto3.resource("dynamodb")
sns      = boto3.client("sns")
sqs      = boto3.client("sqs")
table    = dynamodb.Table(TABLE_NAME)


# ── Main handler ─────────────────────────────────────────────────────────────
def handler(event: dict, context: Any) -> dict:
    """
    SQS trigger handler. Processes records in batch.
    Returning failed message IDs tells SQS to requeue only those —
    successful messages are deleted automatically.
    """
    batch_item_failures = []

    for record in event.get("Records", []):
        message_id = record["messageId"]
        try:
            body = json.loads(record["body"])
            logger.info("Processing message %s | event_type=%s",
                        message_id, body.get("event_type"))

            process_event(body, message_id)

        except (ValueError, KeyError) as e:
            # Malformed payload — send to DLQ immediately, don't retry
            logger.error("Malformed payload in %s: %s", message_id, e)
            send_to_dlq(record, reason=str(e))

        except ClientError as e:
            # Transient AWS error — let SQS retry up to MAX_RETRIES
            logger.warning("AWS error on %s: %s", message_id, e)
            batch_item_failures.append({"itemIdentifier": message_id})

        except Exception as e:
            logger.error("Unexpected error on %s: %s", message_id, e, exc_info=True)
            batch_item_failures.append({"itemIdentifier": message_id})

    return {"batchItemFailures": batch_item_failures}


# ── Event processor ──────────────────────────────────────────────────────────
def process_event(body: dict, message_id: str) -> None:
    """Validate → persist → fanout."""
    event_type  = body["event_type"]           # e.g. "policy_update", "claim_filed"
    payload     = body["payload"]
    source      = body.get("source", "unknown")
    received_at = datetime.now(timezone.utc).isoformat()
    event_id    = body.get("event_id", str(uuid.uuid4()))

    validate_payload(event_type, payload)
    persist_to_dynamodb(event_id, event_type, payload, source, received_at, message_id)
    fanout_to_sns(event_id, event_type, payload, received_at)
    logger.info("Successfully processed event_id=%s", event_id)


def validate_payload(event_type: str, payload: dict) -> None:
    """Lightweight schema check — raises ValueError on bad data."""
    required_fields = {
        "policy_update": ["policy_id", "change_type", "effective_date"],
        "claim_filed":   ["claim_id", "policy_id", "amount"],
        "premium_calc":  ["policy_id", "risk_score", "premium"],
    }
    fields = required_fields.get(event_type)
    if fields is None:
        raise ValueError(f"Unknown event_type: {event_type}")
    missing = [f for f in fields if f not in payload]
    if missing:
        raise ValueError(f"Missing required fields for {event_type}: {missing}")


def persist_to_dynamodb(event_id, event_type, payload,
                         source, received_at, message_id) -> None:
    """
    Write event to DynamoDB.
    PK: event_id (UUID)  |  TTL: 90 days for audit retention
    DynamoDB Streams on this table trigger downstream processors.
    """
    ttl = int(time.time()) + (90 * 24 * 60 * 60)   # 90-day retention

    table.put_item(
        Item={
            "event_id":    event_id,
            "event_type":  event_type,
            "payload":     payload,
            "source":      source,
            "received_at": received_at,
            "message_id":  message_id,
            "status":      "processed",
            "ttl":         ttl,
        },
        ConditionExpression="attribute_not_exists(event_id)",  # idempotency guard
    )


def fanout_to_sns(event_id, event_type, payload, received_at) -> None:
    """Publish to SNS topic — subscribers filter by event_type attribute."""
    if not SNS_TOPIC:
        logger.debug("SNS_TOPIC_ARN not set — skipping fanout")
        return

    sns.publish(
        TopicArn=SNS_TOPIC,
        Message=json.dumps({
            "event_id":    event_id,
            "event_type":  event_type,
            "payload":     payload,
            "received_at": received_at,
        }),
        Subject=f"ActuarialEvent:{event_type}",
        MessageAttributes={
            "event_type": {
                "DataType":    "String",
                "StringValue": event_type,
            }
        },
    )


def send_to_dlq(record: dict, reason: str) -> None:
    """Manually route malformed messages to DLQ with failure metadata."""
    if not DLQ_URL:
        logger.warning("DLQ_URL not set — dropping malformed message")
        return

    sqs.send_message(
        QueueUrl=DLQ_URL,
        MessageBody=record["body"],
        MessageAttributes={
            "failure_reason": {
                "DataType":    "String",
                "StringValue": reason[:256],
            },
            "original_message_id": {
                "DataType":    "String",
                "StringValue": record["messageId"],
            },
        },
    )
    logger.info("Sent message %s to DLQ — reason: %s", record["messageId"], reason)


# ── Local test harness ───────────────────────────────────────────────────────
if __name__ == "__main__":
    import json

    sample_event = {
        "Records": [
            {
                "messageId": "test-msg-001",
                "body": json.dumps({
                    "event_id":   str(uuid.uuid4()),
                    "event_type": "policy_update",
                    "source":     "policy-service",
                    "payload": {
                        "policy_id":      "POL-12345",
                        "change_type":    "beneficiary_update",
                        "effective_date": "2026-07-01",
                    },
                }),
            },
            {
                "messageId": "test-msg-002",
                "body": json.dumps({
                    "event_id":   str(uuid.uuid4()),
                    "event_type": "claim_filed",
                    "source":     "claims-service",
                    "payload": {
                        "claim_id":  "CLM-99887",
                        "policy_id": "POL-12345",
                        "amount":    15000.00,
                    },
                }),
            },
        ]
    }

    result = handler(sample_event, None)
    print("Batch failures:", result["batchItemFailures"])
