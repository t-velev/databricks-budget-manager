import pyspark.sql.functions as sf
from pyspark import pipelines as dp
from src.core import load_s3_to_bronze, check_expectations, with_effective_dates, append_alive_and_deleted_records

### ==================================
### BRONZE LAYER
### ==================================

catalog = spark.conf.get("CATALOG_NAME")
s3_bucket_path = spark.conf.get("S3_BUCKET_PATH")

notion_table_name = 'transaction'
notion_deleted_table_name = 'notion_deleted'

bronze_table_name = f'{catalog}.bronze.{notion_table_name}'
bronze_deleted_table_name = f'{catalog}.bronze.{notion_deleted_table_name}'
silver_table_name = f'{catalog}.silver.{notion_table_name}'
gold_table_name = f'{catalog}.gold.fact_{notion_table_name}'

# Set the schema of the bronze table
bronze_transaction_schema = """
    id                STRING,
    title             STRING,
    type              STRING,
    date              DATE,
    amount            DECIMAL(18, 2),
    status            STRING,
    note              STRING,
    year_id           STRING,
    month_id          STRING,
    subcategory_id    STRING,
    is_template       BOOLEAN,
    created_time      TIMESTAMP,
    last_edited_time  TIMESTAMP,
    load_date         TIMESTAMP
"""

silver_transaction_schema = """
    id                STRING,
    title             STRING,
    type              STRING,
    date              DATE,
    amount            DECIMAL(18, 2),
    status            STRING,
    note              STRING,
    year_id           STRING,
    month_id          STRING,
    subcategory_id    STRING,
    is_template       BOOLEAN,
    created_time      TIMESTAMP,
    last_edited_time  TIMESTAMP,
    load_date         TIMESTAMP,
    is_deleted        BOOLEAN
"""

# Extract the data from S3 and load it to Databricks bronze layer
load_s3_to_bronze(catalog, bronze_transaction_schema, notion_table_name, s3_bucket_path, spark)

### ==================================
### SILVER LAYER
### ==================================

# List of timestamp columns to be standardized
timestamp_cols = ['created_time', 'last_edited_time', 'load_date']

expectations = {
    'id_not_null': 'id IS NOT NULL',
    'title_not_null': 'title IS NOT NULL',
    'type_is_valid': "type IN ('Приход', 'Разход', 'Трансфер вход', 'Трансфер изход', 'Баланс')",
    'date_not_null': 'date IS NOT NULL',
    'amount_not_null': 'amount IS NOT NULL',
    'status_not_null': 'status IS NOT NULL',
    'is_template_not_null': 'is_template IS NOT NULL',
    'created_time_not_null': 'created_time IS NOT NULL',
    'last_edited_time_not_null': 'last_edited_time IS NOT NULL',
    'load_date_not_null': 'load_date IS NOT NULL',
    'is_template_is_boolean': 'is_template IN (true, false)'
}

check_expectations(notion_table_name, bronze_table_name, bronze_deleted_table_name, silver_table_name, silver_transaction_schema, expectations, timestamp_cols, spark)

append_alive_and_deleted_records(silver_table_name, silver_transaction_schema, notion_table_name, notion_deleted_table_name, spark)

### ==================================
### GOLD LAYER
### ==================================

@dp.temporary_view(
    name=f"{notion_table_name}_gold_staging",
    comment=f"Incremental dimension key lookup for {notion_table_name}."
)
def transaction_gold_staging():

    # Read the clean silver fact stream
    transaction_stream = dp.read_stream(silver_table_name).alias('transaction_silver')

    # Read the dimensions statically (snapshot per micro-batch)
    dim_subcategory = with_effective_dates(catalog, 'dim_subcategory').alias('dim_subcategory')
    dim_category = with_effective_dates(catalog, 'dim_category').alias('dim_category')
    dim_year = with_effective_dates(catalog, 'dim_year').alias('dim_year')
    dim_month = with_effective_dates(catalog, 'dim_month').alias('dim_month')
    dim_account = with_effective_dates(catalog, 'dim_account').alias('dim_account')

    # Perform the Temporal Joins for DK extraction
    fact_df = (
        transaction_stream \
        .join(dim_subcategory,
              how='left',
              on= (sf.col('transaction_silver.subcategory_id') == sf.col('dim_subcategory.id')) &
                  (sf.col('dim_subcategory.scd2_valid_from') <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_subcategory.scd2_valid_to') > sf.col('transaction_silver.date'))) \
        .join(dim_category,
              how='left',
              on= (sf.col('dim_subcategory.category_id') == sf.col('dim_category.id')) &
                  (sf.col('dim_category.scd2_valid_from') <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_category.scd2_valid_to') > sf.col('transaction_silver.date'))) \
        .join(dim_year,
              how='left',
              on= (sf.col('transaction_silver.year_id') == sf.col('dim_year.id')) &
                  (sf.col('dim_year.scd2_valid_from') <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_year.scd2_valid_to') > sf.col('transaction_silver.date'))) \
        .join(dim_month,
              how='left',
              on= (sf.col('transaction_silver.month_id') == sf.col('dim_month.id')) &
                  (sf.col('dim_month.scd2_valid_from') <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_month.scd2_valid_to') > sf.col('transaction_silver.date'))) \
        .join(dim_account,
              how='left',
              on= (sf.col('dim_subcategory.account_id') == sf.col('dim_account.id')) &
                  (sf.col('dim_account.scd2_valid_from') <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_account.scd2_valid_to') > sf.col('transaction_silver.date')))
    )

    return fact_df.select(
        'transaction_silver.id'                                                                                  ,
        'transaction_silver.title'                                                                               ,
        'transaction_silver.type'                                                                                ,
        'transaction_silver.date'                                                                                ,
        'transaction_silver.amount'                                                                              ,
        'transaction_silver.status'                                                                              ,
        'transaction_silver.note'                                                                                ,
        sf.coalesce(sf.col('dim_year.year_dk'),               sf.lit(-1)).alias('year_dk').cast('bigint')        ,
        sf.coalesce(sf.col('dim_month.month_dk'),             sf.lit(-1)).alias('month_dk').cast('bigint')       ,
        sf.coalesce(sf.col('dim_category.category_dk'),       sf.lit(-1)).alias('category_dk').cast('bigint')    ,
        sf.coalesce(sf.col('dim_subcategory.subcategory_dk'), sf.lit(-1)).alias('subcategory_dk').cast('bigint') ,
        sf.coalesce(sf.col('dim_account.account_dk'),         sf.lit(-1)).alias('account_dk').cast('bigint')     ,
        'transaction_silver.is_template'                                                                         ,
        'transaction_silver.created_time'                                                                        ,
        'transaction_silver.last_edited_time'                                                                    ,
        'transaction_silver.load_date'                                                                           ,
        'transaction_silver.is_deleted'
    )


# Set the schema of the gold table
gold_transaction_schema = f"""
    id                      STRING,
    title                   STRING,
    type                    STRING,
    date                    DATE,
    amount                  DECIMAL(18, 2),
    status                  STRING,
    note                    STRING,
    year_dk                 BIGINT,
    month_dk                BIGINT,
    category_dk             BIGINT,
    subcategory_dk          BIGINT,
    account_dk              BIGINT,
    is_template             BOOLEAN,
    created_time            TIMESTAMP,
    last_edited_time        TIMESTAMP,
    load_date               TIMESTAMP
"""

dp.create_streaming_table(
    name=gold_table_name,
    schema=gold_transaction_schema,
    comment=f"Gold SCD1 fact table for {notion_table_name}."
)

dp.create_auto_cdc_flow(
    target=gold_table_name,
    source=f"{notion_table_name}_gold_staging",
    keys=["id"],
    sequence_by="load_date",
    apply_as_deletes="is_deleted = true",
    except_column_list=["is_deleted"],
    stored_as_scd_type="1"
)