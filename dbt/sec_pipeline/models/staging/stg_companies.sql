-- One row per in-scope company: Wikipedia list (ticker, sector) + SEC profile (name, industry)
select
    cast(c.cik as bigint)                        as cik,
    c.ticker,
    c.company_name,
    c.gics_sector,
    s.name                                       as sec_name,
    try_cast(nullif(s.sic, '') as integer)       as sic_code,
    s.sic_description,
    s.fiscal_year_end,
    s.state_of_incorporation,
    s.exchanges
from {{ ref('companies') }} c
left join {{ source('sec_raw', 'submissions_company') }} s
    on cast(s.cik as bigint) = cast(c.cik as bigint)