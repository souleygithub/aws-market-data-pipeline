"""Day 5: land SEC EDGAR company facts for the project's tickers in S3.

SEC asks every client to identify itself with a User-Agent header (your name
and email) and to stay well under 10 requests per second. The User-Agent is
read from an environment variable so your email never goes into the repo.

Usage (in CloudShell, inside the project's venv):
    export RAW_BUCKET=msy-mkt-raw
    export SEC_USER_AGENT="Mehinhoua Yeo your-email@example.com"
    python ingestion/ingest_sec_facts.py
    python ingestion/ingest_sec_facts.py --tickers AAPL JPM     # quick test
"""
import argparse
import datetime as dt
import json
import logging
import os
import time

import boto3
import requests

from ingest_prices import TICKERS      # same 20 tickers as the price data

TICKER_MAP_URL = "https://www.sec.gov/files/company_tickers.json"
FACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
PAUSE_SECONDS = 0.25                     # about 4 requests per second

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ingest_sec_facts")


def sec_get(url, headers):
    r = requests.get(url, headers=headers, timeout=60)
    r.raise_for_status()
    return r.json()


def ticker_to_cik(headers):
    """SEC's map looks like {"0": {"cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc."}, ...}."""
    data = sec_get(TICKER_MAP_URL, headers)
    return {row["ticker"]: (row["cik_str"], row["title"]) for row in data.values()}


def run(tickers, bucket, user_agent):
    headers = {"User-Agent": user_agent, "Accept-Encoding": "gzip, deflate"}
    s3 = boto3.client("s3")
    ingest_date = dt.date.today().isoformat()
    base = f"source=sec/dataset=companyfacts/ingest_date={ingest_date}"

    cik_map = ticker_to_cik(headers)
    time.sleep(PAUSE_SECONDS)

    # Keep the ticker -> CIK mapping for the project's tickers; dim_company will use it later.
    mapping = {t: {"cik": cik_map[t][0], "name": cik_map[t][1]} for t in tickers if t in cik_map}
    s3.put_object(Bucket=bucket, Key=f"{base}/_ticker_map.json", Body=json.dumps(mapping, indent=2))

    loaded = 0
    for ticker in tickers:
        if ticker not in cik_map:
            log.warning("%s not found in SEC ticker map, skipped", ticker)
            continue
        cik, name = cik_map[ticker]
        facts = sec_get(FACTS_URL.format(cik=cik), headers)
        body = json.dumps(facts)
        s3.put_object(Bucket=bucket, Key=f"{base}/{ticker}.json", Body=body,
                      ContentType="application/json")
        concepts = len(facts.get("facts", {}).get("us-gaap", {}))
        log.info("%-5s CIK %010d  %-30s %4d us-gaap concepts, %5.1f MB",
                 ticker, cik, name[:30], concepts, len(body) / 1e6)
        loaded += 1
        time.sleep(PAUSE_SECONDS)

    log.info("Done: %d of %d companies -> s3://%s/%s/", loaded, len(tickers), bucket, base)


def main():
    parser = argparse.ArgumentParser(description="Land SEC company facts in S3")
    parser.add_argument("--tickers", nargs="+", default=TICKERS)
    args = parser.parse_args()
    run(args.tickers, os.environ["RAW_BUCKET"], os.environ["SEC_USER_AGENT"])


if __name__ == "__main__":
    main()
