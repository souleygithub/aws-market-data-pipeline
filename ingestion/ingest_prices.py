"""Day 2: pull daily price bars from Massive and land them in S3 untouched.

Usage (in CloudShell, inside the project's venv):
    export MASSIVE_API_KEY=...        # never commit this
    export RAW_BUCKET=msy-mkt-raw
    python ingestion/ingest_prices.py                 # backfill the last 2 years
    python ingestion/ingest_prices.py --start 2026-12-01 --end 2026-12-19
    python ingestion/ingest_prices.py --tickers AAPL MSFT   # quick test
"""
import argparse
import datetime as dt
import json
import logging
import os
import time

import boto3
import requests

BASE_URL = "https://api.massive.com"
CALLS_PER_MINUTE = 5            # free plan limit
PAUSE_SECONDS = 60 / CALLS_PER_MINUTE + 1

TICKERS = [
    "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META",    # tech
    "JPM", "BAC", "WFC", "GS", "MS", "C",                # banks
    "V", "MA",                                           # payments
    "XOM", "CVX",                                        # energy
    "WMT", "COST",                                       # retail
    "JNJ", "UNH",                                        # health care
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingest_prices")


def get_json(url, params, retries=3):
    """GET with a simple retry when the rate limit (HTTP 429) is hit."""
    for attempt in range(1, retries + 1):
        r = requests.get(url, params=params, timeout=30)
        if r.status_code == 429:
            log.warning("Rate limited, waiting 60 s (attempt %s/%s)", attempt, retries)
            time.sleep(60)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"Still rate limited after {retries} attempts: {url}")


def fetch_daily_bars(ticker, start, end, api_key):
    """Return the API response for one ticker, following next_url pages if any."""
    url = f"{BASE_URL}/v2/aggs/ticker/{ticker}/range/1/day/{start}/{end}"
    params = {"adjusted": "true", "sort": "asc", "limit": 50000, "apiKey": api_key}
    body = get_json(url, params)
    results = list(body.get("results", []))

    while body.get("next_url"):                     # rare for daily bars
        time.sleep(PAUSE_SECONDS)
        body = get_json(body["next_url"], {"apiKey": api_key})
        results.extend(body.get("results", []))

    body["results"] = results
    body["resultsCount"] = len(results)
    body.pop("next_url", None)
    return body


def run(tickers, start, end, bucket, api_key):
    s3 = boto3.client("s3")
    ingest_date = dt.date.today().isoformat()
    total_rows = 0

    for i, ticker in enumerate(tickers):
        body = fetch_daily_bars(ticker, start, end, api_key)
        rows = body.get("resultsCount", 0)
        key = f"source=massive/dataset=daily_bars/ingest_date={ingest_date}/{ticker}.json"
        s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(body),
                      ContentType="application/json")
        total_rows += rows
        log.info("%-5s %4d bars -> s3://%s/%s", ticker, rows, bucket, key)
        if rows == 0:
            log.warning("%s returned no bars: check the ticker and dates", ticker)
        if i < len(tickers) - 1:
            time.sleep(PAUSE_SECONDS)

    log.info("Done: %d tickers, %d bars, range %s to %s", len(tickers), total_rows, start, end)


def main():
    today = dt.date.today()
    parser = argparse.ArgumentParser(description="Land daily price bars in S3")
    parser.add_argument("--start", default=(today - dt.timedelta(days=730)).isoformat())
    parser.add_argument("--end", default=today.isoformat())
    parser.add_argument("--tickers", nargs="+", default=TICKERS)
    args = parser.parse_args()

    api_key = os.environ["MASSIVE_API_KEY"]
    bucket = os.environ["RAW_BUCKET"]
    run(args.tickers, args.start, args.end, bucket, api_key)


if __name__ == "__main__":
    main()
