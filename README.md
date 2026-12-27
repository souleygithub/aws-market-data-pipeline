# AWS Market Data Pipeline

Daily batch pipeline that loads end-of-day prices for 20 US stocks and quarterly financials from SEC EDGAR into an S3 data lake, transforms them with AWS Glue and dbt, and serves analytics from Athena and Redshift.

**Status:** in progress (Dec 2026 - Jan 2027)

## Stack
Python, AWS S3, Glue, Athena, Redshift Serverless, Step Functions, dbt, Airflow

## Results so far
- Ingestion: 20 tickers, 9,980 daily bars (2 years), landed raw in S3 as JSON partitioned by source, dataset and ingest date

- Streaming: replayed 100 bars through Kinesis; Lambda landed them in S3 in ~2 s, Firehose in ~61 s with GZIP (~90% smaller)

- SEC financials: company facts for 20 companies (~113 MB) landed raw in S3

- Data quality: SEC's ticker map pointed XOM at a newly registered holding company (98 concepts vs 400–900 for peers); pinned it to Exxon Mobil Corp's CIK (438 concepts) and added a low-concept warning

## Ingestion

Two sources land raw, unchanged, in S3 (`s3://msy-mkt-raw/`), partitioned by source and load date.

| Source | Script | What it pulls | S3 path |
|---|---|---|---|
| Massive (formerly Polygon) | `ingestion/ingest_prices.py` | Daily OHLCV bars, 20 tickers, 2-year backfill | `source=massive/dataset=daily_bars/ingest_date=YYYY-MM-DD/<TICKER>.json` |
| SEC EDGAR | `ingestion/ingest_sec_facts.py` | XBRL company facts (revenue, net income, EPS...) | `source=sec/dataset=companyfacts/ingest_date=YYYY-MM-DD/<TICKER>.json` |
| Kinesis replay (test) | `ingestion/replay_to_kinesis.py` → `lambdas/kinesis_consumer/` | Last 5 days of bars, replayed as a stream | `source=kinesis/...` (Lambda) and `source=firehose/...` (Firehose, GZIP) |

### Run it (AWS CloudShell)

```bash
cd ~/aws-market-data-pipeline && source .venv/bin/activate
export RAW_BUCKET=msy-mkt-raw
read -s MASSIVE_API_KEY && export MASSIVE_API_KEY      # never committed
export SEC_USER_AGENT="Your Name <your email>"          # SEC requires a contact

python ingestion/ingest_prices.py --start 2024-12-21 --end 2026-12-21
python ingestion/ingest_sec_facts.py                   # or --tickers AAPL JPM
```

### Catalog and query

A Glue crawler (`mkt-raw-bars`) catalogs the price files into `mkt_raw.dataset_daily_bars`, partitioned by `ingest_date`. Athena unnests the `results` array:

```sql
SELECT ticker, date(from_unixtime(r.t / 1000)) AS trade_date, r.c AS close
FROM mkt_raw.dataset_daily_bars
CROSS JOIN UNNEST(results) AS u(r);
```

Check: 9,980 bars, 20 tickers; 1.15 MB scanned as raw JSON.

### Data quality notes

- SEC's ticker map pointed XOM at a newly registered holding company (98 concepts). The script pins it to Exxon Mobil Corp (CIK 34088) via `CIK_OVERRIDES` and warns on any company with fewer than 200 concepts.