create or replace view databricks_budget_manager.gold.DIM_ACCOUNT_REP as
select
       t.account_dk,
       t.id,
       t.title,
       t.is_archived,
       ---
       case
           when row_number() over (partition by t.id order by t.__START_AT) = 1 then date '1990-01-01'
           else to_date(t.__START_AT)
       end as scd2_valid_from,
       ---
       coalesce(to_date(t.__END_AT), date '9999-12-31') as scd2_valid_to
       ---
from   databricks_budget_manager.gold.DIM_ACCOUNT t

union all

select
    cast(-1 as bigint)    as account_dk,
    '-1'                  as id,
    'NA'                  as title,
    false                 as is_archived,
    date '1990-01-01'     as scd2_valid_from,
    date '9999-12-31'     as scd2_valid_to
;