create or replace view databricks_budget_manager.gold.DIM_MONTH_REP as
select
       t.month_dk,
       t.id,
       t.title,
       ---
       case
           when row_number() over (partition by t.id order by t.__START_AT) = 1 then date '1990-01-01'
           else to_date(t.__START_AT)
       end as scd2_valid_from,
       ---
       coalesce(to_date(t.__END_AT), date '9999-12-31') as scd2_valid_to
       ---
from   databricks_budget_manager.gold.DIM_MONTH t

union all

select
    cast(-1 as bigint)    as month_dk,
    '-1'                  as id,
    'NA'                  as title,
    date '1990-01-01'     as scd2_valid_from,
    date '9999-12-31'     as scd2_valid_to
;