# AWS Market Data Pipeline

Daily batch pipeline that loads end-of-day prices for 20 US stocks and quarterly financials from SEC EDGAR into an S3 data lake, transforms them with AWS Glue and dbt, and serves analytics from Athena and Redshift.

**Status:** in progress (Dec 2026 - Jan 2027)

## Stack
Python, AWS S3, Glue, Athena, Redshift Serverless, Step Functions, dbt, Airflow
