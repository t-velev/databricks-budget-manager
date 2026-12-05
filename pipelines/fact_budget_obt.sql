use catalog IDENTIFIER(:CATALOG_NAME);

create or replace view gold.FACT_BUDGET_OBT as

select trn.title           as budget_name,
       trn.period_end      as period_end,
       yer.title           as year_name,
       mnt.title           as month_name,
       cat.title           as category_name,
       sub.title           as subcategory_name,
       trn.budget_amount   as budget_amount,
       trn.is_archived     as is_archived
       ---
       ---
from   gold.FACT_BUDGET_REP trn
       ---
       INNER join gold.DIM_CATEGORY_REP    cat on (cat.category_dk    = trn.category_dk   )
       INNER join gold.DIM_SUBCATEGORY_REP sub on (sub.subcategory_dk = trn.subcategory_dk)
       INNER join gold.DIM_YEAR_REP        yer on (yer.year_dk        = trn.year_dk       )
       INNER join gold.DIM_MONTH_REP       mnt on (mnt.month_dk       = trn.month_dk      )
       ---
order  by trn.period_end desc,
          cat.title,
          sub.title desc
;