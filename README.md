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
