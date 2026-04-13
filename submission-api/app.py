"""
Submission API — receives trial data submissions, sends to SQS for processing.
"""
import json
import os
import uuid
import time
import logging
from datetime import datetime

import boto3
from flask import Flask, request, jsonify

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("submission-api")

SQS_QUEUE_URL = os.environ.get("SQS_QUEUE_URL", "")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
PAYLOAD_FORMAT = os.environ.get("PAYLOAD_FORMAT", "JSON")  # Fault injection target

sqs = boto3.client("sqs", region_name=AWS_REGION)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy", "service": "submission-api", "timestamp": datetime.utcnow().isoformat()})


@app.route("/api/submissions", methods=["POST"])
def create_submission():
    data = request.get_json(silent=True) or {}

    submission = {
        "submission_id": str(uuid.uuid4()),
        "trial_code": data.get("trial_code", "UNKNOWN"),
        "patient_code": data.get("patient_code", "UNKNOWN"),
        "data_type": data.get("data_type", "observation"),
        "payload": data.get("payload", {}),
        "submitted_at": datetime.utcnow().isoformat(),
    }

    # FAULT INJECTION POINT: When PAYLOAD_FORMAT is set to something invalid,
    # the message body is malformed, causing downstream processor failures.
    if PAYLOAD_FORMAT == "JSON":
        message_body = json.dumps(submission)
    else:
        # Bad format — processor expects JSON but gets garbage
        message_body = f"INVALID_FORMAT:{PAYLOAD_FORMAT}|{submission['submission_id']}"
        logger.warning(f"Using non-standard payload format: {PAYLOAD_FORMAT}")

    try:
        resp = sqs.send_message(
            QueueUrl=SQS_QUEUE_URL,
            MessageBody=message_body,
            MessageAttributes={
                "SubmissionId": {"StringValue": submission["submission_id"], "DataType": "String"},
                "TrialCode": {"StringValue": submission["trial_code"], "DataType": "String"},
            },
        )
        logger.info(f"Submission {submission['submission_id']} sent to SQS: {resp['MessageId']}")
        return jsonify({"submission_id": submission["submission_id"], "status": "queued", "sqs_message_id": resp["MessageId"]}), 202
    except Exception as e:
        logger.error(f"Failed to send to SQS: {e}")
        return jsonify({"error": str(e)}), 500


@app.route("/api/submissions", methods=["GET"])
def list_submissions():
    # Returns queue depth as a proxy for pending submissions
    try:
        attrs = sqs.get_queue_attributes(
            QueueUrl=SQS_QUEUE_URL,
            AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
        )["Attributes"]
        return jsonify({
            "pending": int(attrs.get("ApproximateNumberOfMessages", 0)),
            "in_flight": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=True)
