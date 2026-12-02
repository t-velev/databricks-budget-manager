use catalog IDENTIFIER(:CATALOG_NAME);

create or replace view gold.FACT_BUDGET_REP as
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
from   gold.FACT_BUDGET t
;