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
## Transformation: raw JSON to curated Parquet

The Glue job `bars-raw-to-curated` (Glue 5.0, 2 x G.1X workers) reads the raw price JSON,
flattens the nested results, sets the data types, removes duplicates by ticker and trade date,
and writes Parquet partitioned by year and month. Reruns overwrite only the affected
partitions, so they do not create duplicates.

| Same Athena query (average close per ticker) | Data scanned |
|---|---|
| Raw JSON | 1,206,883 bytes |
| Curated Parquet | 60,904 bytes (95% less) |

Storage fell from 1.21 MB to 331 KB (73% smaller). Row count matched the raw data: 9,980 bars, 20 tickers.

## Data quality

AWS Glue Data Quality runs 8 rules on the curated table (`transform/daily_bars.dqdl`):
completeness, unique ticker and trade date, valid prices and volumes, ticker count,
row count, and high not below low. Result on 2026-12-29: 8 of 8 passed, score 1.0.

```
---------------------------------------------------------------------------
|                          GetDataQualityResult                           |
+------+------------------------------------------------------------------+
|  PASS|  IsComplete "ticker"                                             |
|  PASS|  IsComplete "trade_date"                                         |
|  PASS|  IsPrimaryKey "ticker" "trade_date"                              |
|  PASS|  ColumnValues "close" > 0                                        |
|  PASS|  ColumnValues "volume" >= 0                                      |
|  PASS|  DistinctValuesCount "ticker" = 20                               |
|  PASS|  RowCount >= 9980                                                |
|  PASS|  CustomSql "select count(*) from primary where high < low" = 0   |
+------+------------------------------------------------------------------+
```
