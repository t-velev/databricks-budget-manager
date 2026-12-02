use catalog IDENTIFIER(:CATALOG_NAME);

create or replace view gold.FACT_TRANSACTION_REP as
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
from   gold.FACT_TRANSACTION t
;