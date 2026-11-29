-- Grain: one company x fiscal period x line item
select
    concat(cast(dc.company_key as varchar), '|', cast(dp.period_key as varchar), '|',
           cast(dl.line_item_key as varchar))                     as fact_key,
    dc.company_key,
    dp.period_key,
    dl.line_item_key,
    cast(date_format(f.filed_date, '%Y%m%d') as integer)          as filed_date_key,
    f.adsh,                                                       -- degenerate dimension
    f.tag                                                         as source_tag,
    f.qtrs                                                        as period_length_quarters,
    f.value
from {{ ref('stg_financial_facts') }} f
join {{ ref('dim_company') }}   dc on f.cik = dc.cik
join {{ ref('dim_period') }}    dp on f.fiscal_year is not distinct from dp.fiscal_year
                                  and f.fiscal_period = dp.fiscal_period
                                  and f.period_end_date = dp.period_end_date
join {{ ref('dim_line_item') }} dl on f.standard_item = dl.line_item
where (f.fiscal_period = 'FY'  and f.qtrs in (0, 4))   -- annual reports: year-end balances and full-year flows
   or (f.fiscal_period <> 'FY' and f.qtrs in (0, 1))   -- quarterly reports: quarter-end balances and quarter flows