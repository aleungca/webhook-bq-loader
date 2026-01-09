from fastapi import FastAPI, Request, HTTPException
from google.cloud import bigquery
import os
import base64
import json
import datetime

app = FastAPI()

# Required env vars
BQ_PROJECT_ID = os.environ["BQ_PROJECT_ID"]   # e.g. "my-gcp-project"
BQ_DATASET_ID = os.environ["BQ_DATASET_ID"]   # e.g. "webhooks_raw"
BQ_TABLE_ID = os.environ["BQ_TABLE_ID"]       # e.g. "raw_events"

bq = bigquery.Client(project=BQ_PROJECT_ID)
table_ref = f"{BQ_PROJECT_ID}.{BQ_DATASET_ID}.{BQ_TABLE_ID}"


def decode_pubsub_push(body: dict) -> tuple[dict, dict]:
    """
    Decode Pub/Sub push wrapper and return (envelope, meta).
    Pub/Sub push body looks like: {"message": {"data": "base64..." , "attributes": {...}}, "subscription": "...", ...}
    """
    if "message" not in body or "data" not in body["message"]:
        raise ValueError("Invalid Pub/Sub push payload")

    msg = body["message"]
    decoded = base64.b64decode(msg["data"]).decode("utf-8")
    envelope = json.loads(decoded)

    meta = {
        "pubsub_message_id": msg.get("messageId") or msg.get("message_id"),
        "pubsub_publish_time": msg.get("publishTime") or msg.get("publish_time"),
        "delivery_attempt": body.get("deliveryAttempt"),
        "subscription": body.get("subscription"),
        "attributes": msg.get("attributes", {}),
    }
    return envelope, meta


def dumps(v):
    return json.dumps(v, ensure_ascii=False, separators=(",", ":")) if v is not None else None


@app.post("/pubsub")
async def pubsub_handler(request: Request):
    try:
        body = await request.json()
        envelope, meta = decode_pubsub_push(body)

        row = {
            "received_at": envelope.get("received_at"),
            "request_id": envelope.get("request_id"),
            "source": envelope.get("source"),
            "method": envelope.get("method"),
            "path": envelope.get("path"),
            "content_type": envelope.get("content_type"),
            "remote_ip": envelope.get("remote_ip"),
            "user_agent": envelope.get("user_agent"),
            "headers_json": dumps(envelope.get("headers")),
            "query_json": dumps(envelope.get("query")),
            "body_text": envelope.get("body_text"),
            "body_is_base64": envelope.get("body_is_base64"),
            "body_json": dumps(envelope.get("body_json")),
            "pubsub_message_id": meta.get("pubsub_message_id"),
            "pubsub_publish_time": meta.get("pubsub_publish_time"),
            "delivery_attempt": meta.get("delivery_attempt"),
            "subscription": meta.get("subscription"),
            "pubsub_attributes_json": dumps(meta.get("attributes")),
            "ingested_at": datetime.datetime.utcnow().isoformat(timespec="milliseconds") + "Z",
        }

        # Dedupe/retry safety: use Pub/Sub message id as insertId if present
        insert_id = meta.get("pubsub_message_id") or envelope.get("request_id")

        errors = bq.insert_rows_json(table_ref, [row], row_ids=[insert_id])

        if errors:
            # Non-2xx triggers Pub/Sub retry and eventually DLQ
            raise HTTPException(status_code=500, detail={"bq_errors": errors})

        return {"status": "ok"}

    except HTTPException:
        raise
    except Exception as e:
        # Non-2xx triggers retry; keep 400 for bad payloads
        raise HTTPException(status_code=400, detail=str(e))
