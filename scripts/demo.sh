#!/usr/bin/env bash
# submits the sample batch + csv, then polls jobs to completion
set -e

BASE=http://localhost:8000

echo "== submit batch =="
BATCH_KEY="demo-batch-$(date +%s)"
RESP=$(curl -s -X POST "$BASE/v1/ingest/batch" \
  -H "Idempotency-Key: $BATCH_KEY" \
  -H "Content-Type: application/json" \
  -d @sample_data/batch.json)
echo "$RESP"
BATCH_JOB=$(echo "$RESP" | python -c "import sys, json; print(json.load(sys.stdin)['job_id'])")

echo "== replay the same request (expect 200 + Idempotent-Replay) =="
curl -s -i -X POST "$BASE/v1/ingest/batch" \
  -H "Idempotency-Key: $BATCH_KEY" \
  -H "Content-Type: application/json" \
  -d @sample_data/batch.json | grep -E "HTTP/|Idempotent-Replay"

echo "== upload csv with some bad rows =="
CSV_KEY="demo-csv-$(date +%s)"
RESP=$(curl -s -X POST "$BASE/v1/ingest/csv" \
  -H "Idempotency-Key: $CSV_KEY" \
  -F "file=@sample_data/mixed_errors.csv;type=text/csv")
echo "$RESP"
CSV_JOB=$(echo "$RESP" | python -c "import sys, json; print(json.load(sys.stdin)['job_id'])")

poll() {
  for _ in $(seq 1 30); do
    STATUS=$(curl -s "$BASE/v1/jobs/$1" | python -c "import sys, json; print(json.load(sys.stdin)['status'])")
    case "$STATUS" in
      completed|completed_with_errors|failed) echo "$STATUS"; return;;
    esac
    sleep 0.5
  done
  echo "timeout"
}

echo "== batch job: $(poll $BATCH_JOB) =="
curl -s "$BASE/v1/jobs/$BATCH_JOB" | python -m json.tool

echo "== csv job: $(poll $CSV_JOB) =="
curl -s "$BASE/v1/jobs/$CSV_JOB" | python -m json.tool

echo "== records =="
curl -s "$BASE/v1/records?page=1&page_size=5" | python -m json.tool
