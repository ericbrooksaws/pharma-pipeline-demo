"""
Query API — reads processed data from DynamoDB cache and RDS.
"""
import os
import json
import logging
from datetime import datetime

import boto3
import psycopg2
from flask import Flask, request, jsonify

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("query-api")

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
DYNAMODB_TABLE = os.environ.get("DYNAMODB_TABLE", "pharma-pipeline-cache")
RDS_HOST = os.environ.get("RDS_HOST", "")
RDS_PORT = int(os.environ.get("RDS_PORT", "5432"))
RDS_DB = os.environ.get("RDS_DB", "pharmapipeline")
RDS_USER = os.environ.get("RDS_USER", "")
RDS_PASSWORD = os.environ.get("RDS_PASSWORD", "")

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
table = dynamodb.Table(DYNAMODB_TABLE)


def get_db_conn():
    return psycopg2.connect(
        host=RDS_HOST, port=RDS_PORT, dbname=RDS_DB,
        user=RDS_USER, password=RDS_PASSWORD, connect_timeout=5,
    )


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy", "service": "query-api", "timestamp": datetime.utcnow().isoformat()})


@app.route("/api/results/<trial_code>", methods=["GET"])
def get_results(trial_code):
    """Query processed results from DynamoDB cache."""
    try:
        resp = table.query(
            KeyConditionExpression=boto3.dynamodb.conditions.Key("pk").eq(f"TRIAL#{trial_code}"),
            Limit=50,
        )
        return jsonify({"trial_code": trial_code, "results": resp.get("Items", []), "count": resp.get("Count", 0)})
    except Exception as e:
        logger.error(f"DynamoDB query failed: {e}")
        return jsonify({"error": str(e)}), 500


@app.route("/api/stats", methods=["GET"])
def get_stats():
    """Query aggregate stats from RDS."""
    try:
        conn = get_db_conn()
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM submissions")
        count = cur.fetchone()[0]
        cur.close()
        conn.close()
        return jsonify({"total_submissions": count, "timestamp": datetime.utcnow().isoformat()})
    except psycopg2.OperationalError as e:
        logger.error(f"RDS connection failed: {e}")
        return jsonify({"error": "database connection failed", "detail": str(e)}), 503
    except psycopg2.ProgrammingError:
        # Table doesn't exist yet — that's fine for a fresh deploy
        return jsonify({"total_submissions": 0, "note": "table not yet created", "timestamp": datetime.utcnow().isoformat()})


@app.route("/api/health/deep", methods=["GET"])
def deep_health():
    """Deep health check — tests DynamoDB and RDS connectivity."""
    checks = {}
    try:
        table.scan(Limit=1)
        checks["dynamodb"] = "healthy"
    except Exception as e:
        checks["dynamodb"] = f"unhealthy: {e}"

    try:
        conn = get_db_conn()
        conn.close()
        checks["rds"] = "healthy"
    except Exception as e:
        checks["rds"] = f"unhealthy: {e}"

    overall = "healthy" if all("healthy" == v for v in checks.values()) else "degraded"
    return jsonify({"status": overall, "checks": checks}), 200 if overall == "healthy" else 503


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=True)
