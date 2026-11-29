-- Line item dimension: the standard financial items, grouped by statement
select
    row_number() over (order by statement, standard_item)  as line_item_key,
    standard_item                                          as line_item,
    statement                                              as statement_code,
    case statement
        when 'IS' then 'Income Statement'
        when 'BS' then 'Balance Sheet'
        else 'Cash Flow Statement'
    end                                                    as statement_name,
    balance_type
from (select distinct standard_item, statement, balance_type from {{ ref('tag_mapping') }})