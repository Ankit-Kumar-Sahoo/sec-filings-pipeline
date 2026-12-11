# SEC Filings Intelligence Pipeline

A serverless **ELT pipeline on AWS** that turns raw SEC financial filings for the S&P 500 into a tested **star-schema data warehouse** and a **Tableau dashboard**.

> Course project for **IE 6750 Data Warehousing**, Northeastern University (Group 03).
> Team: Ankit Kumar Sahoo · Hanisha Reddy Cattamanchi Gopinath

![AWS](https://img.shields.io/badge/AWS-Lambda%20%7C%20S3%20%7C%20Glue%20%7C%20Athena-FF9900)
![dbt](https://img.shields.io/badge/dbt-1.12-FF694B)
![Python](https://img.shields.io/badge/Python-3.12-3776AB)
![Tableau](https://img.shields.io/badge/Tableau-dashboard-1F77B4)

---

## Contents

- [Business question](#business-question)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Data sources](#data-sources)
- [Data model](#data-model)
- [Repository structure](#repository-structure)
- [How it works](#how-it-works)
- [Getting started](#getting-started)
- [Running the pipeline](#running-the-pipeline)
- [Data quality and verification](#data-quality-and-verification)
- [Results](#results)
- [Limitations](#limitations)
- [Future work](#future-work)

---

## Business question

**Is the financial performance of S&P 500 companies healthy, and how does it differ by sector and over time?**

The pipeline answers it with four KPIs, calculated from every 10-K and 10-Q filed by the 500 companies between 2021 Q1 and 2025 Q4:

| # | KPI | Measures |
|---|---|---|
| 1 | **Profitability** | Net margin, operating margin |
| 2 | **Growth** | Year-over-year revenue growth |
| 3 | **Financial health** | Current ratio, debt to equity |
| 4 | **Reporting quality** | Median days to file, amendment rate |

---

## Architecture

Raw data is loaded unchanged into S3 first and transformed afterwards inside the query engine (**ELT**). Nothing runs between loads, so the pipeline costs almost nothing when idle.

```mermaid
flowchart LR
    subgraph Sources
        A[SEC bulk ZIPs<br/>TSV, 20 quarters]
        B[SEC EDGAR APIs<br/>JSON, 500 companies]
        C[S&P 500 list<br/>CSV]
    end
    subgraph AWS
        L[AWS Lambda<br/>Python ingestion]
        S3R[(Amazon S3<br/>raw zone)]
        GJ[Glue job<br/>JSON to Parquet]
        GC[Glue crawler]
        CAT[[Glue Data Catalog]]
        DBT[dbt on Athena<br/>staging + marts]
        S3C[(Amazon S3<br/>curated Parquet)]
        ATH[Amazon Athena]
    end
    EXP[export_marts.py<br/>CSV]
    TAB[Tableau dashboard]

    A --> L
    B --> L
    C --> S3R
    L --> S3R
    S3R <--> GJ
    GC -. reads .-> S3R
    GC -. writes metadata .-> CAT
    S3R --> DBT
    CAT -. schema .-> DBT
    DBT --> S3C
    S3C --> ATH
    ATH --> EXP --> TAB
```

| Layer | Where | Format | Built by |
|---|---|---|---|
| Raw | `s3://…/raw/` | ZIP, TSV, JSON (+ flattened Parquet) | Lambda, Glue job |
| Staging | `s3://…/curated/sec_staging/` | Parquet | dbt |
| Marts | `s3://…/curated/sec_marts/` | Parquet | dbt |

---

## Tech stack

| Tool | Role |
|---|---|
| **Python** | Lambda ingestion code, company list builder, Tableau export script |
| **AWS Lambda** | Two ingestion functions: bulk quarterly ZIPs and EDGAR APIs |
| **Amazon S3** | Storage for every layer (raw zone and curated Parquet tables) |
| **AWS Glue** | Visual ETL job (flattens nested JSON), crawler and Data Catalog |
| **Amazon Athena** | Serverless SQL engine over S3, billed per data scanned |
| **dbt (dbt-athena)** | SQL transformations, 31 data tests, lineage documentation |
| **Tableau** | KPI dashboard |
| **GitHub** | Version control |

---

## Data sources

| Source | Format | Content | Volume |
|---|---|---|---|
| [SEC Financial Statement Data Sets](https://www.sec.gov/dera/data/financial-statement-data-sets) | ZIP of tab-separated files | One ZIP per quarter with four related tables: **SUB** (filings), **NUM** (every reported number), **TAG** (tag definitions), **PRE** (statement layout) | 20 quarters, 68.3 M numeric values, 141,401 filings |
| [SEC EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) | JSON | `submissions` (company profile and filing history) and `companyfacts` per company | 1,000 files (~2 GB) |
| [List of S&P 500 companies](https://en.wikipedia.org/wiki/List_of_S%26P_500_companies) | CSV (built by script) | CIK, ticker, name and GICS sector | 500 companies |

**Raw zone in total:** 1,100 objects, 14.9 GB.

Key identifiers: **CIK** (the SEC's company ID) links every source; the **accession number** (`adsh`) links a filing to its values.

---

## Data model

The marts form a **constellation schema**: two fact tables that share conformed dimensions.

```mermaid
erDiagram
    fact_financials }o--|| dim_company : company_key
    fact_financials }o--|| dim_period : period_key
    fact_financials }o--|| dim_line_item : line_item_key
    fact_financials }o--|| dim_date : filed_date_key
    fact_filing }o--|| dim_company : company_key
    fact_filing }o--|| dim_form_type : form_type_key
    fact_filing }o--|| dim_date : filed_date_key

    fact_financials {
        string fact_key PK
        bigint company_key FK
        bigint period_key FK
        bigint line_item_key FK
        int filed_date_key FK
        string adsh "degenerate dimension"
        double value "measure"
    }
    fact_filing {
        bigint company_key FK
        bigint form_type_key FK
        int filed_date_key FK
        string adsh "degenerate dimension"
        int days_to_file "measure"
        int amendment_count "measure"
    }
    dim_company {
        bigint company_key PK
        bigint cik
        string ticker
        string gics_sector
    }
    dim_period {
        bigint period_key PK
        int fiscal_year
        string fiscal_period
        date period_end_date
    }
    dim_line_item {
        bigint line_item_key PK
        string line_item
        string statement_name
    }
    dim_date {
        int date_key PK
        date full_date
    }
    dim_form_type {
        bigint form_type_key PK
        string form
        string report_type
    }
```

| Table | Grain | Rows |
|---|---|---|
| `fact_financials` | One value per company × fiscal period × line item | 118,762 |
| `fact_filing` | One row per 10-K / 10-Q filing | 9,741 |
| `dim_company` | One row per company | 500 |
| `dim_period` | One row per fiscal year, period and end date | 300 |
| `dim_line_item` | One row per standard line item | 18 |
| `dim_date` | One row per calendar day, 2015–2026 | 4,383 |
| `dim_form_type` | 10-K, 10-Q and their amendments | 4 |

---

## Repository structure

```
sec-filings-pipeline/
├── config/
│   ├── build_companies.py        # builds the S&P 500 list from Wikipedia
│   └── companies.csv             # 500 companies: cik, ticker, name, sector
├── lambda/
│   ├── ingest_fsds/              # downloads a quarterly ZIP, extracts 4 tables to S3
│   └── ingest_edgar_api/         # downloads submissions + companyfacts JSON in batches
├── glue/
│   └── flatten_submissions.py    # Glue job: nested submissions JSON -> 2 Parquet tables
├── dbt/sec_pipeline/
│   ├── dbt_project.yml           # Parquet tables; staging -> sec_staging, marts -> sec_marts
│   ├── macros/                   # generate_schema_name (exact schema names)
│   ├── seeds/                    # companies.csv, tag_mapping.csv (27 tags -> 18 items)
│   └── models/
│       ├── staging/              # 4 cleaning models + sources and tests
│       └── marts/                # 5 dimensions, 2 facts + tests
├── verification/
│   └── checks.sql                # load checks, 13-check reconciliation, coverage, spot check
├── dashboard/
│   └── export_marts.py           # Athena -> CSV files for Tableau
├── orchestration/                # planned Step Functions workflow
├── docs/                         # reports, architecture diagrams, screenshots
├── environment.yml               # conda environment
└── .env.example                  # settings template (bucket, region, user agent)
```

---

## How it works

### 1. Ingestion — AWS Lambda
- **`ingest_fsds`** takes `{"year": 2025, "quarter": 1}`, streams the quarterly ZIP to `/tmp` in 1 MB chunks, keeps the original ZIP in S3, and streams each of the four tables straight into its own partition folder (`raw/fsds/num/year=2025/quarter=1/num.txt`). Retries with backoff; fails fast on a 404.
- **`ingest_edgar_api`** takes `{"start": 0, "count": 100}`, reads the company list from S3, and downloads two JSON files per company. It respects the SEC fair-access rules (declared User-Agent, 0.15 s between requests, longer backoff on 403/429), skips 404s, and writes a run summary to `logs/`.
- Both functions are **idempotent**: reruns overwrite the same S3 keys.

### 2. Load — AWS Glue
- **Glue job `flatten_submissions`** (built in Glue Studio's visual editor): two Spark SQL transforms turn the nested submissions JSON into `submissions_company` (one row per company) and `submissions_filings` (one row per filing, using `LATERAL VIEW inline(arrays_zip(...))`), written to S3 as Parquet.
- **Glue crawler** reads the six raw folders and registers six tables, with 80 year/quarter partitions, in the `sec_raw` database. It writes metadata only.

### 3. Transform — dbt on Athena
- **Staging** cleans the raw data: keeps the 500 companies, 10-K/10-Q filings, US-dollar company-wide totals; maps 27 XBRL tags to 18 standard line items; keeps each filing's own period (dropping comparative years); and keeps the latest filing per company, period and item with `ROW_NUMBER()`, so amendments replace originals.
- **Marts** build the constellation schema with integer surrogate keys.
- Every model is materialized as a Parquet table through Athena `CREATE TABLE AS SELECT`.

```
68.3 M raw values  →  321,058 (filtered and mapped)  →  119,840 (deduplicated)  →  118,762 facts
```

### 4. Report — Tableau
`dashboard/export_marts.py` runs `SELECT *` on each mart table in Athena and downloads the results as CSV. Tableau relates the CSVs as two star schemas (financials and filings) and calculates the KPIs.

---

## Getting started

### Prerequisites
- An AWS account (built in an AWS Academy Learner Lab, `us-east-1`, using the `LabRole` IAM role)
- AWS CLI v2, configured with valid credentials
- [Conda](https://docs.conda.io/) (or Python 3.12 with pip)
- Tableau Desktop (Free or Public Edition) for the dashboard

### Setup
```bash
git clone https://github.com/Ankit-Kumar-Sahoo/sec-filings-pipeline.git
cd sec-filings-pipeline

conda env create -f environment.yml
conda activate sec-pipeline
pip install dbt-core dbt-athena

cp .env.example .env          # then fill in your bucket name and SEC user agent
```

Create `~/.dbt/profiles.yml` (kept out of Git):

```yaml
sec_pipeline:
  target: dev
  outputs:
    dev:
      type: athena
      region_name: us-east-1
      database: awsdatacatalog
      schema: sec_staging
      work_group: primary
      s3_staging_dir: s3://<your-bucket>/athena-results/dbt/
      s3_data_dir: s3://<your-bucket>/curated/
      s3_data_naming: schema_table_unique
      threads: 4
      aws_profile_name: default
```

> The SEC requires a descriptive `User-Agent` (name and email) on every request. Set it in `.env` and in the Lambda environment variables.

---

## Running the pipeline

A full run takes about **20 minutes**, mostly waiting on AWS.

| Step | Command | Result |
|---|---|---|
| 1. Ingest bulk files | `aws lambda invoke --function-name ingest_fsds --payload '{"year": 2025, "quarter": 1}' …` (one call per quarter) | 20 quarters in `raw/fsds/` |
| 2. Ingest company JSON | `aws lambda invoke --function-name ingest_edgar_api --payload '{"start": 0, "count": 100}' …` (5 batches) | 1,000 JSON files in `raw/api/` |
| 3. Flatten JSON | `aws glue start-job-run --job-name flatten_submissions` | 2 Parquet tables in `raw/api_flat/` |
| 4. Catalog raw data | `aws glue start-crawler --name sec_raw_crawler` | 6 tables in `sec_raw` |
| 5. Transform and test | `cd dbt/sec_pipeline && dbt build` | 11 models, 31 tests: `PASS=44` |
| 6. Verify | Run the queries in `verification/checks.sql` in Athena | 13 of 13 checks OK |
| 7. Export | `python dashboard/export_marts.py` | 7 CSV files in `dashboard/data/` |

**Incremental load:** to add a new quarter, invoke `ingest_fsds` for that quarter only, rerun the crawler (one new partition) and `dbt build`.

The complete command-by-command guide, including one-time AWS setup and troubleshooting, is in `docs/rerun_full_pipeline_steps.txt`.

---

## Data quality and verification

- **31 dbt tests:** `unique` and `not_null` on every key, and 6 `relationships` tests that act as foreign-key checks (Athena has no constraints). `dbt build` stops downstream models if any test fails.
- **13 reconciliation checks** (`verification/checks.sql`): each layer checked against the one before it, including row counts raw → staging → marts, a dollar-for-dollar checksum of all fact values, duplicate keys, orphan keys, and a business rule (no filing dated before its period end). **13 of 13 OK.**
- **Spot checks** against published 10-K figures, e.g. Apple FY2025 revenue $416.2B, Microsoft FY2025 $281.7B.
- **Reproducibility:** the whole pipeline has been rebuilt from this repository into an empty AWS account, reproducing byte-identical raw data and identical row counts.

---

## Results

| Finding | Value |
|---|---|
| Aggregate net margin, 500 companies | ~10.9% |
| Highest vs lowest sector net margin | Information Technology ~20% vs Consumer Staples ~6% |
| Energy revenue growth | about +47% in FY2022, then about −15% in FY2023 |
| Aggregate debt to equity / current ratio | ~0.4 / ~1.2 |
| Median days to file | ~50 days (10-K), ~31 days (10-Q) |
| Filings that re-submitted financial data | ≤ 0.41% in every year |

**Cost:** a full run costs well under $1. A typical dashboard query on the marts scans about 1 MB, versus 8.8 GB for the same question on raw data.

---

## Limitations

- **Fiscal 2025 is partial:** filings run to December 2025, so most companies' FY2025 annual reports (filed in early 2026) are not included yet.
- **Coverage varies by line item:** core items (assets, net income, revenue) cover 94–99% of companies; items such as gross profit or inventory are lower, partly because banks and insurers report differently.
- **Survivorship bias:** the current S&P 500 list is applied to all five years.
- **Orchestration is manual:** steps run on demand in order; each step is idempotent and safe to rerun.

---

## Future work

- Orchestrate the pipeline with **AWS Step Functions**, an **EventBridge** quarterly schedule and **SNS** failure alerts; run dbt in **AWS CodeBuild**
- **Type 2** history for `dim_company` with dbt snapshots
- Extend `tag_mapping` with industry-specific tags (banks, insurers) to raise coverage
- Flatten the `companyfacts` JSON for values reported only in the notes
- Move large tables to **Apache Iceberg** for incremental merges

---

## Acknowledgements

Data: U.S. Securities and Exchange Commission (EDGAR, Financial Statement Data Sets). Company list: Wikipedia, *List of S&P 500 companies*. Built for IE 6750 Data Warehousing at Northeastern University.