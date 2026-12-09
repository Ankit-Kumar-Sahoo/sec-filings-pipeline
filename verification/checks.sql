-- ============================================================
-- SEC Filings Intelligence Pipeline: verification queries
-- Run in Amazon Athena, database: sec_raw
-- Phase 3 (Load): checks that the raw tables are queryable
-- ============================================================


-- 1. Rows per quarter in NUM
--    Result (2026-11-29): 20 quarters, ~2.8-3.7 million rows each (~65M total)
--    Scans ~8.8 GB
SELECT year, quarter, COUNT(*) AS num_rows
FROM num
GROUP BY year, quarter
ORDER BY year, quarter;


-- 2. Filings per quarter in SUB
--    Result: 20 quarters, ~6,000-8,500 filings each
SELECT year, quarter, COUNT(*) AS filings
FROM sub
GROUP BY year, quarter
ORDER BY year, quarter;


-- 3. Company profiles from the flattened submissions JSON
--    Result: 500 companies, 183 distinct SIC industry codes
SELECT COUNT(*) AS companies, COUNT(DISTINCT sic) AS industries
FROM submissions_company;


-- 4. Filing history by form type
--    Result: 10-Q 13,629 | 10-K 4,364 | 10-K/A 170 | 10-Q/A 70
SELECT form, COUNT(*) AS filings
FROM submissions_filings
WHERE form IN ('10-K', '10-Q', '10-K/A', '10-Q/A')
GROUP BY form
ORDER BY filings DESC;


-- 5. Spot check: Apple (CIK 320193) annual revenue, company-wide totals only
--    Result: FY2025 $416.2B, FY2024 $391.0B, FY2023 $383.3B, FY2022 $394.3B,
--            FY2021 $365.8B (values repeat across filings as comparative years)
--    Scans ~8.8 GB
SELECT s.fy, s.form, s.filed, n.ddate, n.value
FROM num n
JOIN sub s ON n.adsh = s.adsh
WHERE s.cik = 320193
  AND n.tag = 'RevenueFromContractWithCustomerExcludingAssessedTax'
  AND s.form = '10-K'
  AND n.qtrs = 4
  AND (n.segments IS NULL OR n.segments = '')
  AND (n.coreg IS NULL OR n.coreg = '')
ORDER BY n.ddate DESC, s.filed DESC;




-- Pipeline reconciliation: each layer checked against the one before it
WITH checks AS (
    -- 1. Ingestion: all 20 quarters are in the raw SUB table
    SELECT 1 AS n, 'Raw: quarters loaded (2021 Q1 - 2025 Q4)' AS check_name,
           20.0 AS expected,
           CAST(COUNT(DISTINCT year || '-' || quarter) AS double) AS actual
    FROM sec_raw.sub

    UNION ALL  -- 2. Every in-scope company has an SEC profile
    SELECT 2, 'Raw: company profiles flattened from submissions JSON',
           (SELECT CAST(COUNT(*) AS double) FROM sec_staging.companies),
           CAST(COUNT(*) AS double)
    FROM sec_raw.submissions_company

    UNION ALL  -- 3. Raw SUB -> stg_filings (10-K/10-Q of the 500 companies)
    SELECT 3, 'Raw -> staging: 10-K and 10-Q filings',
           (SELECT CAST(COUNT(*) AS double) FROM sec_raw.sub
             WHERE form IN ('10-K', '10-Q', '10-K/A', '10-Q/A')
               AND CAST(cik AS bigint) IN (SELECT CAST(cik AS bigint) FROM sec_staging.companies)),
           CAST(COUNT(*) AS double)
    FROM sec_staging.stg_filings

    UNION ALL  -- 4. Staging -> dim_company
    SELECT 4, 'Staging -> mart: companies in dim_company',
           (SELECT CAST(COUNT(*) AS double) FROM sec_staging.stg_companies),
           CAST(COUNT(*) AS double)
    FROM sec_marts.dim_company

    UNION ALL  -- 5. stg_filings -> fact_filing
    SELECT 5, 'Staging -> mart: filings in fact_filing',
           (SELECT CAST(COUNT(*) AS double) FROM sec_staging.stg_filings),
           CAST(COUNT(*) AS double)
    FROM sec_marts.fact_filing

    UNION ALL  -- 6. stg_financial_facts -> fact_financials (row count)
    SELECT 6, 'Staging -> mart: facts in fact_financials',
           (SELECT CAST(COUNT(*) AS double) FROM sec_staging.stg_financial_facts
             WHERE (fiscal_period = 'FY'  AND qtrs IN (0, 4))
                OR (fiscal_period <> 'FY' AND qtrs IN (0, 1))),
           CAST(COUNT(*) AS double)
    FROM sec_marts.fact_financials

    UNION ALL  -- 7. stg_financial_facts -> fact_financials (sum of all values)
    SELECT 7, 'Staging -> mart: total of all fact values (USD)',
           (SELECT ROUND(SUM(value), 0) FROM sec_staging.stg_financial_facts
             WHERE (fiscal_period = 'FY'  AND qtrs IN (0, 4))
                OR (fiscal_period <> 'FY' AND qtrs IN (0, 1))),
           ROUND(SUM(value), 0)
    FROM sec_marts.fact_financials

    UNION ALL  -- 8. No duplicate facts
    SELECT 8, 'Mart: duplicate fact keys in fact_financials', 0.0,
           CAST(COUNT(*) - COUNT(DISTINCT fact_key) AS double)
    FROM sec_marts.fact_financials

    UNION ALL  -- 9-11. No orphan foreign keys in fact_financials
    SELECT 9, 'Mart: fact_financials rows with unknown company', 0.0,
           CAST(COUNT(*) AS double)
    FROM sec_marts.fact_financials f
    LEFT JOIN sec_marts.dim_company d ON f.company_key = d.company_key
    WHERE d.company_key IS NULL

    UNION ALL
    SELECT 10, 'Mart: fact_financials rows with unknown period', 0.0,
           CAST(COUNT(*) AS double)
    FROM sec_marts.fact_financials f
    LEFT JOIN sec_marts.dim_period d ON f.period_key = d.period_key
    WHERE d.period_key IS NULL

    UNION ALL
    SELECT 11, 'Mart: fact_financials rows with unknown line item', 0.0,
           CAST(COUNT(*) AS double)
    FROM sec_marts.fact_financials f
    LEFT JOIN sec_marts.dim_line_item d ON f.line_item_key = d.line_item_key
    WHERE d.line_item_key IS NULL

    UNION ALL  -- 12. No orphan date keys in fact_filing
    SELECT 12, 'Mart: fact_filing rows with unknown filing date', 0.0,
           CAST(COUNT(*) AS double)
    FROM sec_marts.fact_filing f
    LEFT JOIN sec_marts.dim_date d ON f.filed_date_key = d.date_key
    WHERE d.date_key IS NULL

    UNION ALL  -- 13. Business rule: a filing can't come before its period ends
    SELECT 13, 'Mart: filings dated before their period end', 0.0,
           CAST(COUNT(*) AS double)
    FROM sec_marts.fact_filing
    WHERE days_to_file < 0
)
SELECT n, check_name,
       CAST(expected AS decimal(20, 0)) AS expected,
       CAST(actual   AS decimal(20, 0)) AS actual,
       CASE WHEN expected = actual THEN 'OK' ELSE 'MISMATCH' END AS result
FROM checks
ORDER BY n;






-- How many of the 500 companies reported each line item for fiscal year 2024
SELECT l.statement_name,
       l.line_item,
       COUNT(DISTINCT f.company_key)                                    AS companies,
       ROUND(100.0 * COUNT(DISTINCT f.company_key) / 500, 1)            AS pct_of_500
FROM sec_marts.fact_financials f
JOIN sec_marts.dim_line_item l ON f.line_item_key = l.line_item_key
JOIN sec_marts.dim_period    p ON f.period_key    = p.period_key
WHERE p.period_type = 'Annual' AND p.fiscal_year = 2024
GROUP BY l.statement_name, l.line_item
ORDER BY l.statement_name, companies DESC;




-- Annual revenue for five companies, to compare with their published 10-K reports
SELECT c.ticker,
       p.fiscal_year,
       p.period_end_date,
       ROUND(f.value / 1e9, 1) AS revenue_billion_usd
FROM sec_marts.fact_financials f
JOIN sec_marts.dim_company   c ON f.company_key   = c.company_key
JOIN sec_marts.dim_period    p ON f.period_key    = p.period_key
JOIN sec_marts.dim_line_item l ON f.line_item_key = l.line_item_key
WHERE l.line_item = 'Revenue'
  AND p.period_type = 'Annual'
  AND c.ticker IN ('AAPL', 'MSFT', 'AMZN', 'WMT', 'NVDA')
  AND p.period_end_date >= DATE '2024-01-01'
ORDER BY c.ticker, p.period_end_date DESC;