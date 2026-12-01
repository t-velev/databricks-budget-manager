create or replace view databricks_budget_manager.gold.FACT_BUDGET_REP as
select
       t.id,
       t.title,
       t.period_end,
       t.year_dk,
       t.month_dk,
       t.category_dk,
       t.subcategory_dk,
       t.budget_amount,
       t.is_archived
       ---
from   databricks_budget_manager.gold.FACT_BUDGET t
;