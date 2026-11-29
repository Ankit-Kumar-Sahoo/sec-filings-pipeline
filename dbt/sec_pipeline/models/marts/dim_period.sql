-- Fiscal period dimension: one row per fiscal year, fiscal period and period end date
select
    row_number() over (order by period_end_date, fiscal_year, fiscal_period)  as period_key,
    fiscal_year,
    fiscal_period,
    case when fiscal_period = 'FY' then 'Annual' else 'Quarterly' end         as period_type,
    period_end_date,
    year(period_end_date)                                                     as calendar_year,
    quarter(period_end_date)                                                  as calendar_quarter
from (select distinct fiscal_year, fiscal_period, period_end_date
      from {{ ref('stg_financial_facts') }})