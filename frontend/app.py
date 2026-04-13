"""
Frontend API Gateway — routes requests to submission-api and query-api.
Provides the ALB ingress point for the topology.
"""
import os
import logging
from datetime import datetime

import requests as http_requests
from flask import Flask, request, jsonify

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("frontend")

SUBMISSION_API_URL = os.environ.get("SUBMISSION_API_URL", "http://submission-api:8080")
QUERY_API_URL = os.environ.get("QUERY_API_URL", "http://query-api:8080")


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy", "service": "frontend", "timestamp": datetime.utcnow().isoformat()})


@app.route("/", methods=["GET"])
def index():
    return jsonify({
        "service": "PharmaPipeline Frontend",
        "version": "1.0.0",
        "endpoints": {
            "POST /api/submissions": "Submit trial data",
            "GET /api/submissions": "Check queue status",
            "GET /api/results/<trial_code>": "Get processed results",
            "GET /api/stats": "Get aggregate statistics",
            "GET /api/health/all": "Deep health check of all services",
        },
    })


@app.route("/api/submissions", methods=["POST"])
def proxy_submit():
    try:
        resp = http_requests.post(f"{SUBMISSION_API_URL}/api/submissions", json=request.get_json(), timeout=10)
        return jsonify(resp.json()), resp.status_code
    except Exception as e:
        logger.error(f"submission-api call failed: {e}")
        return jsonify({"error": "submission-api unavailable", "detail": str(e)}), 502


@app.route("/api/submissions", methods=["GET"])
def proxy_queue_status():
    try:
        resp = http_requests.get(f"{SUBMISSION_API_URL}/api/submissions", timeout=5)
        return jsonify(resp.json()), resp.status_code
    except Exception as e:
        return jsonify({"error": "submission-api unavailable", "detail": str(e)}), 502


@app.route("/api/results/<trial_code>", methods=["GET"])
def proxy_results(trial_code):
    try:
        resp = http_requests.get(f"{QUERY_API_URL}/api/results/{trial_code}", timeout=10)
        return jsonify(resp.json()), resp.status_code
    except Exception as e:
        return jsonify({"error": "query-api unavailable", "detail": str(e)}), 502


@app.route("/api/stats", methods=["GET"])
def proxy_stats():
    try:
        resp = http_requests.get(f"{QUERY_API_URL}/api/stats", timeout=10)
        return jsonify(resp.json()), resp.status_code
    except Exception as e:
        return jsonify({"error": "query-api unavailable", "detail": str(e)}), 502


@app.route("/api/health/all", methods=["GET"])
def deep_health():
    checks = {"frontend": "healthy"}
    for name, url in [("submission-api", SUBMISSION_API_URL), ("query-api", QUERY_API_URL)]:
        try:
            r = http_requests.get(f"{url}/health", timeout=3)
            checks[name] = "healthy" if r.status_code == 200 else f"unhealthy ({r.status_code})"
        except Exception as e:
            checks[name] = f"unreachable: {e}"

    overall = "healthy" if all(v == "healthy" for v in checks.values()) else "degraded"
    return jsonify({"status": overall, "services": checks}), 200 if overall == "healthy" else 503


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=True)
