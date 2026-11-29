-- Form type dimension: 10-K, 10-Q and their amendments
select
    row_number() over (order by form)                                       as form_type_key,
    form,
    case when form like '10-K%' then 'Annual report' else 'Quarterly report' end as report_type,
    form like '%/A'                                                         as is_amendment
from (select distinct form from {{ ref('stg_filings') }})