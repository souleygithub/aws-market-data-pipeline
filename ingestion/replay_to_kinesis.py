"""Day 3: replay recent daily bars from S3 into a Kinesis data stream.

Each bar becomes one record, with the ticker as the partition key, so all
records for one ticker land on the same shard in order.

Usage (in CloudShell, inside the project's venv):
    export RAW_BUCKET=msy-mkt-raw
    python ingestion/replay_to_kinesis.py                      # last 5 trading days, 20 tickers
    python ingestion/replay_to_kinesis.py --days 1 --delay 0.2 # slower, "live" feel
    python ingestion/replay_to_kinesis.py --stream mkt-bars --tickers AAPL JPM
"""
import argparse
import datetime as dt
import json
import logging
import os
import time

import boto3

PREFIX = "source=massive/dataset=daily_bars/"
BATCH_SIZE = 500                      # PutRecords maximum per call

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("replay_to_kinesis")


def latest_ingest_date(s3, bucket):
    """Find the most recent ingest_date=YYYY-MM-DD folder under the bars prefix."""
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=PREFIX, Delimiter="/")
    dates = [p["Prefix"].split("ingest_date=")[1].rstrip("/")
             for p in resp.get("CommonPrefixes", [])]
    if not dates:
        raise SystemExit(f"No ingest_date folders under s3://{bucket}/{PREFIX}. Run ingest_prices.py first.")
    return max(dates)


def load_bars(s3, bucket, ingest_date, tickers, days):
    """Read each ticker's JSON file and keep its last `days` bars."""
    records = []
    prefix = f"{PREFIX}ingest_date={ingest_date}/"
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])]
    for key in sorted(keys):
        ticker = key.rsplit("/", 1)[1].removesuffix(".json")
        if tickers and ticker not in tickers:
            continue
        body = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
        for bar in body.get("results", [])[-days:]:
            records.append({
                "ticker": ticker,
                "trade_date": dt.datetime.fromtimestamp(bar["t"] / 1000, dt.timezone.utc).date().isoformat(),
                "open": bar["o"], "high": bar["h"], "low": bar["l"],
                "close": bar["c"], "volume": bar["v"],
                "replayed_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            })
    records.sort(key=lambda r: (r["trade_date"], r["ticker"]))
    return records


def send(kinesis, stream, records, delay):
    """Send records; one at a time with a delay, or in batches when delay is 0."""
    sent = failed = 0
    if delay > 0:
        for r in records:
            kinesis.put_record(StreamName=stream, Data=json.dumps(r).encode(),
                               PartitionKey=r["ticker"])
            sent += 1
            time.sleep(delay)
        return sent, failed

    for i in range(0, len(records), BATCH_SIZE):
        batch = records[i:i + BATCH_SIZE]
        entries = [{"Data": json.dumps(r).encode(), "PartitionKey": r["ticker"]} for r in batch]
        resp = kinesis.put_records(StreamName=stream, Records=entries)
        failed += resp["FailedRecordCount"]
        sent += len(batch) - resp["FailedRecordCount"]
        if resp["FailedRecordCount"]:
            # A real producer would retry only the failed entries with backoff.
            log.warning("%d records failed in this batch (throttling?)", resp["FailedRecordCount"])
    return sent, failed


def main():
    parser = argparse.ArgumentParser(description="Replay daily bars into Kinesis")
    parser.add_argument("--stream", default="mkt-bars")
    parser.add_argument("--days", type=int, default=5, help="last N trading days per ticker")
    parser.add_argument("--tickers", nargs="*", default=None)
    parser.add_argument("--delay", type=float, default=0.0, help="seconds between records")
    args = parser.parse_args()

    bucket = os.environ["RAW_BUCKET"]
    s3 = boto3.client("s3")
    kinesis = boto3.client("kinesis")

    ingest_date = latest_ingest_date(s3, bucket)
    records = load_bars(s3, bucket, ingest_date, args.tickers, args.days)
    log.info("Loaded %d bars from ingest_date=%s", len(records), ingest_date)

    sent, failed = send(kinesis, args.stream, records, args.delay)
    log.info("Done: %d records sent to stream '%s', %d failed", sent, args.stream, failed)


if __name__ == "__main__":
    main()
