"""
Processor — consumes messages from SQS, processes them, writes to DynamoDB and RDS.
Runs as a long-polling worker (not HTTP server) but exposes /health for K8s probes.
"""
import json
import os
import sys
import time
import logging
import threading
from datetime import datetime

import boto3
import psycopg2
from flask import Flask, jsonify

app = Flask(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("processor")

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
SQS_QUEUE_URL = os.environ.get("SQS_QUEUE_URL", "")
DYNAMODB_TABLE = os.environ.get("DYNAMODB_TABLE", "pharma-pipeline-cache")
RDS_HOST = os.environ.get("RDS_HOST", "")
RDS_PORT = int(os.environ.get("RDS_PORT", "5432"))
RDS_DB = os.environ.get("RDS_DB", "pharmapipeline")
RDS_USER = os.environ.get("RDS_USER", "")
RDS_PASSWORD = os.environ.get("RDS_PASSWORD", "")

# FAULT INJECTION: memory leak
ENABLE_MEMORY_LEAK = os.environ.get("ENABLE_MEMORY_LEAK", "false").lower() == "true"
LEAK_RATE_MB = int(os.environ.get("LEAK_RATE_MB_PER_MIN", "0"))
_leak_storage = []

sqs = boto3.client("sqs", region_name=AWS_REGION)
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
ddb_table = dynamodb.Table(DYNAMODB_TABLE)

processing_stats = {"processed": 0, "errors": 0, "last_processed": None}


def get_db_conn():
    return psycopg2.connect(
        host=RDS_HOST, port=RDS_PORT, dbname=RDS_DB,
        user=RDS_USER, password=RDS_PASSWORD, connect_timeout=5,
    )


def ensure_rds_table():
    """Create the submissions table if it doesn't exist."""
    try:
        conn = get_db_conn()
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS submissions (
                id SERIAL PRIMARY KEY,
                submission_id VARCHAR(64) UNIQUE NOT NULL,
                trial_code VARCHAR(32),
                patient_code VARCHAR(32),
                data_type VARCHAR(32),
                payload JSONB,
                processed_at TIMESTAMP DEFAULT NOW()
            )
        """)
        conn.commit()
        cur.close()
        conn.close()
        logger.info("RDS submissions table ready")
    except Exception as e:
        logger.warning(f"Could not ensure RDS table: {e}")


def process_message(message):
    """Process a single SQS message — write to DynamoDB cache and RDS."""
    body = message["Body"]

    # Parse JSON — this is where bad payloads from the fault injection fail
    try:
        submission = json.loads(body)
    except json.JSONDecodeError as e:
        logger.error(f"MALFORMED MESSAGE — cannot parse JSON: {e} | body={body[:200]}")
        processing_stats["errors"] += 1
        raise ValueError(f"Malformed message body: {e}")

    submission_id = submission.get("submission_id", "unknown")
    trial_code = submission.get("trial_code", "UNKNOWN")

    # Write to DynamoDB cache
    try:
        ddb_table.put_item(Item={
            "pk": f"TRIAL#{trial_code}",
            "sk": f"SUB#{submission_id}",
            "submission_id": submission_id,
            "patient_code": submission.get("patient_code", ""),
            "data_type": submission.get("data_type", ""),
            "processed_at": datetime.utcnow().isoformat(),
        })
    except Exception as e:
        logger.error(f"DynamoDB write failed for {submission_id}: {e}")
        processing_stats["errors"] += 1
        raise

    # Write to RDS
    try:
        conn = get_db_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO submissions (submission_id, trial_code, patient_code, data_type, payload) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (submission_id) DO NOTHING",
            (submission_id, trial_code, submission.get("patient_code"), submission.get("data_type"), json.dumps(submission.get("payload", {}))),
        )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.error(f"RDS write failed for {submission_id}: {e}")
        processing_stats["errors"] += 1
        raise

    processing_stats["processed"] += 1
    processing_stats["last_processed"] = datetime.utcnow().isoformat()
    logger.info(f"Processed submission {submission_id} for trial {trial_code}")


def poll_sqs():
    """Long-poll SQS and process messages."""
    logger.info(f"Starting SQS poller — queue: {SQS_QUEUE_URL}")
    ensure_rds_table()

    while True:
        # Memory leak injection
        if ENABLE_MEMORY_LEAK and LEAK_RATE_MB > 0:
            _leak_storage.append(bytearray(LEAK_RATE_MB * 1024 * 1024 // 60))  # leak per second
            if len(_leak_storage) % 60 == 0:
                total_mb = sum(len(b) for b in _leak_storage) / (1024 * 1024)
                logger.warning(f"MEMORY LEAK: holding {total_mb:.0f}MB in leaked allocations")

        try:
            resp = sqs.receive_message(
                QueueUrl=SQS_QUEUE_URL,
                MaxNumberOfMessages=10,
                WaitTimeSeconds=5,
                MessageAttributeNames=["All"],
            )

            messages = resp.get("Messages", [])
            for msg in messages:
                try:
                    process_message(msg)
                    sqs.delete_message(QueueUrl=SQS_QUEUE_URL, ReceiptHandle=msg["ReceiptHandle"])
                except Exception as e:
                    logger.error(f"Failed to process message {msg['MessageId']}: {e}")

            if not messages:
                time.sleep(1)

        except Exception as e:
            logger.error(f"SQS poll error: {e}")
            time.sleep(5)


# Health endpoint for K8s probes
@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "status": "healthy",
        "service": "processor",
        "stats": processing_stats,
        "memory_leak_enabled": ENABLE_MEMORY_LEAK,
        "timestamp": datetime.utcnow().isoformat(),
    })


# Start SQS poller in background thread
poller_thread = threading.Thread(target=poll_sqs, daemon=True)
poller_thread.start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)
