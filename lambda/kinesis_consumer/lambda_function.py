"""Day 3: Lambda consumer for the mkt-bars Kinesis stream.

Triggered by Kinesis with a batch of records. It decodes each record, logs a
summary, and writes the batch to S3 as JSON lines.

Environment variable:
    RAW_BUCKET = msy-mkt-raw
Permissions the function's role needs:
    AWSLambdaKinesisExecutionRole (managed policy) + s3:PutObject on the bucket
"""
import base64
import datetime as dt
import json
import os

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["RAW_BUCKET"]


def lambda_handler(event, context):
    rows = []
    for rec in event["Records"]:
        payload = base64.b64decode(rec["kinesis"]["data"])
        row = json.loads(payload)
        row["_shard"] = rec["eventID"].split(":")[0]
        row["_sequence"] = rec["kinesis"]["sequenceNumber"]
        row["_arrived"] = dt.datetime.fromtimestamp(
            rec["kinesis"]["approximateArrivalTimestamp"], dt.timezone.utc).isoformat()
        rows.append(row)

    tickers = sorted({r["ticker"] for r in rows})
    print(json.dumps({"records": len(rows), "tickers": tickers}))

    today = dt.date.today().isoformat()
    key = f"source=kinesis/dataset=daily_bars/ingest_date={today}/batch-{context.aws_request_id}.jsonl"
    s3.put_object(Bucket=BUCKET, Key=key,
                  Body="\n".join(json.dumps(r) for r in rows).encode(),
                  ContentType="application/json")
    return {"records": len(rows), "s3_key": key}
