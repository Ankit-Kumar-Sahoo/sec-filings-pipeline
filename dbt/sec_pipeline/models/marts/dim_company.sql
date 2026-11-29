-- Company dimension: one row per company, with a surrogate key
select
    row_number() over (order by cik)        as company_key,
    cik,
    ticker,
    coalesce(sec_name, company_name)        as company_name,
    gics_sector,
    sic_code,
    sic_description,
    fiscal_year_end,
    state_of_incorporation,
    exchanges
from {{ ref('stg_companies') }}