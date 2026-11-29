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