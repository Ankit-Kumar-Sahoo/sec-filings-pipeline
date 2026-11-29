-- Grain: one 10-K / 10-Q filing
select
    dc.company_key,
    dft.form_type_key,
    cast(date_format(s.period_end_date, '%Y%m%d') as integer)  as period_end_date_key,
    cast(date_format(s.filed_date, '%Y%m%d') as integer)       as filed_date_key,
    s.adsh,                                                    -- degenerate dimension
    s.fiscal_year,
    s.fiscal_period,
    date_diff('day', s.period_end_date, s.filed_date)          as days_to_file,
    case when s.is_amendment then 1 else 0 end                 as amendment_count,
    1                                                          as filing_count
from {{ ref('stg_filings') }} s
join {{ ref('dim_company') }}   dc  on s.cik  = dc.cik
join {{ ref('dim_form_type') }} dft on s.form = dft.form