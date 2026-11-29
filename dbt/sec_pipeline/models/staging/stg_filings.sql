-- One row per 10-K / 10-Q filing (including amendments) of the in-scope companies
select
    s.adsh,
    cast(s.cik as bigint)                                                as cik,
    s.form,
    s.form like '%/A'                                                    as is_amendment,
    try_cast(s.fy as integer)                                            as fiscal_year,
    s.fp                                                                 as fiscal_period,
    date(date_parse(cast(cast(s.period as bigint) as varchar), '%Y%m%d')) as period_end_date,
    date(date_parse(cast(cast(s.filed  as bigint) as varchar), '%Y%m%d')) as filed_date,
    cast(s.year as integer)                                              as dataset_year,
    cast(s.quarter as integer)                                           as dataset_quarter
from {{ source('sec_raw', 'sub') }} s
where s.form in ('10-K', '10-Q', '10-K/A', '10-Q/A')
  and cast(s.cik as bigint) in (select cast(cik as bigint) from {{ ref('companies') }})