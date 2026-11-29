-- One value per company / period end / period length / line item:
-- current-period values only (drops comparative years), latest filing wins (amendments),
-- best-priority tag wins when a company reports several tags for the same item
with candidates as (
    select
        v.*,
        f.fiscal_year,
        f.fiscal_period,
        f.period_end_date,
        f.filed_date,
        f.form,
        f.is_amendment
    from {{ ref('stg_financial_values') }} v
    join {{ ref('stg_filings') }} f on v.adsh = f.adsh
    where v.value_date = f.period_end_date
),
ranked as (
    select
        *,
        row_number() over (
            partition by cik, period_end_date, qtrs, standard_item
            order by filed_date desc, priority asc
        ) as rn
    from candidates
)
select
    concat(cast(cik as varchar), '|', cast(period_end_date as varchar), '|',
           cast(qtrs as varchar), '|', standard_item)          as fact_id,
    cik,
    adsh,
    standard_item,
    statement,
    balance_type,
    tag,
    qtrs,
    case qtrs when 0 then 'Instant' when 4 then 'Annual' else 'Quarterly' end as period_type,
    fiscal_year,
    fiscal_period,
    period_end_date,
    filed_date,
    form,
    is_amendment,
    value
from ranked
where rn = 1