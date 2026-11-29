-- Numeric values for the mapped line items: company-wide totals in USD only
select
    n.adsh,
    f.cik,
    n.tag,
    m.standard_item,
    m.statement,
    m.balance_type,
    m.priority,
    date(date_parse(cast(n.ddate as varchar), '%Y%m%d')) as value_date,
    cast(n.qtrs as integer)                              as qtrs,
    n.value
from {{ source('sec_raw', 'num') }} n
join {{ ref('stg_filings') }} f  on n.adsh = f.adsh
join {{ ref('tag_mapping') }} m  on n.tag  = m.tag
where n.uom = 'USD'
  and (n.segments is null or n.segments = '')     -- drop product/region breakdowns
  and (n.coreg is null or n.coreg = '')           -- drop subsidiary (co-registrant) values
  and n.version like 'us-gaap/%'                  -- standard tags only
  and n.value is not null
  and (   (m.balance_type = 'instant'  and n.qtrs = 0)        -- balance sheet: point in time
       or (m.balance_type = 'duration' and n.qtrs in (1, 4))) -- income/cash flow: quarter or year