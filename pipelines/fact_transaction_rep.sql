create or replace view databricks_budget_manager.gold.FACT_TRANSACTION_REP as
select
       id,
       title,
       type,
       date,
       amount,
       status,
       note,
       year_dk,
       month_dk,
       category_dk,
       subcategory_dk,
       account_dk,
       is_template
       ---
from   databricks_budget_manager.gold.FACT_TRANSACTION t
;