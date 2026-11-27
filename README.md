# SEC Filings Pipeline

Serverless AWS data pipeline that ingests SEC financial data (Financial Statement Data Sets and the EDGAR XBRL API), flattens it with Glue, and models it into a warehouse with dbt.

![Architecture](docs/architecture.png)

## Architecture
1. **Ingest**: Lambda functions pull FSDS quarterly zips (`lambda/ingest_fsds`) and EDGAR companyfacts JSON (`lambda/ingest_edgar_api`) into S3 raw.
2. **Transform**: Glue job (`glue/flatten_companyfacts.py`) flattens companyfacts JSON into tabular data.
3. **Model**: dbt (`dbt/sec_pipeline`) builds staging and mart models.
4. **Orchestrate**: Step Functions (`orchestration/state_machine.json`) runs the steps; CodeBuild (`orchestration/buildspec.yml`) runs dbt.
5. **Verify**: `verification/checks.sql` holds row counts and reconciliation queries.

## How to run
1. Copy `.env.example` to `.env` and fill in your values.
2. Upload `config/companies.csv` to S3.
3. Deploy the Lambda functions and Glue job.
4. Create the Step Functions state machine and start an execution.
5. Run `verification/checks.sql` against the warehouse.
