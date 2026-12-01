create or replace view databricks_budget_manager.gold.DIM_SUBCATEGORY_REP as
select
       t.subcategory_dk,
       t.id,
       t.title,
       t.type,
       t.account_id,
       t.category_id,
       t.flex_type,
       t.due_date,
       t.is_archived,
       ---
       case
           when row_number() over (partition by t.id order by t.__START_AT) = 1 then date '1990-01-01'
           else to_date(t.__START_AT)
       end as scd2_valid_from,
       ---
       coalesce(to_date(t.__END_AT), date '9999-12-31') as scd2_valid_to
       ---
from   databricks_budget_manager.gold.DIM_SUBCATEGORY t

union all

select
    cast(-1 as bigint)    as subcategory_dk,
    '-1'                  as id,
    'NA'                  as title,
    'NA'                  as type,
    '-1'                  as account_id,
    '-1'                  as category_id,
    'NA'                  as flex_type,
    cast(null as date)    as due_date,
    false                 as is_archived,
    date '1990-01-01'     as scd2_valid_from,
    date '9999-12-31'     as scd2_valid_to
;