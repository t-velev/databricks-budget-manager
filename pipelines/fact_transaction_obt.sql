use catalog IDENTIFIER(:CATALOG_NAME);

create or replace view gold.FACT_TRANSACTION_OBT as

select yer.title       as year_name,
       mnt.title       as month_name,
       cat.title       as category_name,
       sub.title       as subcategory_name,
       acc.title       as account_name,
       trn.title       as transaction_name,
       trn.type        as transaction_type,
       trn.date        as transaction_date,
       trn.amount      as transaction_amount,
       trn.status      as status,
       trn.note        as note,
       trn.id          as transaction_id,
       trn.is_template as is_template
       ---
       ---
from   gold.FACT_TRANSACTION_REP trn
       ---
       INNER join gold.DIM_ACCOUNT_REP     acc on (acc.account_dk     = trn.account_dk    )
       INNER join gold.DIM_CATEGORY_REP    cat on (cat.category_dk    = trn.category_dk   )
       INNER join gold.DIM_SUBCATEGORY_REP sub on (sub.subcategory_dk = trn.subcategory_dk)
       INNER join gold.DIM_YEAR_REP        yer on (yer.year_dk        = trn.year_dk       )
       INNER join gold.DIM_MONTH_REP       mnt on (mnt.month_dk       = trn.month_dk      )
       ---
order  by trn.date desc,
          trn.category_dk,
          trn.subcategory_dk
;