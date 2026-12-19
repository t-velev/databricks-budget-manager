import pyspark.sql.functions as sf
from pyspark import pipelines as dp
from src.core import load_s3_to_bronze, check_expectations, with_effective_dates, append_alive_and_deleted_records

### ==================================
### BRONZE LAYER
### ==================================

catalog = spark.conf.get("CATALOG_NAME")
s3_bucket_path = spark.conf.get("S3_BUCKET_PATH")

notion_table_name = 'budget'
notion_deleted_table_name = 'notion_deleted'

bronze_table_name = f'{catalog}.bronze.{notion_table_name}'
bronze_deleted_table_name = f'{catalog}.bronze.{notion_deleted_table_name}'
silver_table_name = f'{catalog}.silver.{notion_table_name}'
gold_table_name = f'{catalog}.gold.fact_{notion_table_name}'

# Set the schema of the bronze table
bronze_budget_schema = """
    id                STRING,
    title             STRING,
    period_end        DATE,
    budget_amount     DECIMAL(18, 2),
    year_id           STRING,
    month_id          STRING,
    subcategory_id    STRING,
    is_archived       BOOLEAN,
    created_time      TIMESTAMP,
    last_edited_time  TIMESTAMP,
    load_date         TIMESTAMP
"""

silver_budget_schema = """
    id                STRING,
    title             STRING,
    period_end        DATE,
    budget_amount     DECIMAL(18, 2),
    year_id           STRING,
    month_id          STRING,
    subcategory_id    STRING,
    is_archived       BOOLEAN,
    created_time      TIMESTAMP,
    last_edited_time  TIMESTAMP,
    load_date         TIMESTAMP,
    is_deleted        BOOLEAN
"""

# Extract the data from S3 and load it to Databricks bronze layer
load_s3_to_bronze(catalog, bronze_budget_schema, notion_table_name, s3_bucket_path, spark)

### ==================================
### SILVER LAYER
### ==================================

# List of timestamp columns to be standardized
timestamp_cols = ['created_time', 'last_edited_time', 'load_date']

expectations = {
    'id_not_null': 'id IS NOT NULL',
    'title_not_null': 'title IS NOT NULL',
    'period_end_not_null': 'period_end IS NOT NULL',
    'is_archived_not_null': 'is_archived IS NOT NULL',
    'created_time_not_null': 'created_time IS NOT NULL',
    'last_edited_time_not_null': 'last_edited_time IS NOT NULL',
    'load_date_not_null': 'load_date IS NOT NULL',
    'is_archived_is_boolean': 'is_archived IN (true, false)',
}

check_expectations(notion_table_name, bronze_table_name, bronze_deleted_table_name, silver_table_name, silver_budget_schema, expectations, timestamp_cols, spark)

append_alive_and_deleted_records(silver_table_name, silver_budget_schema, notion_table_name, notion_deleted_table_name, spark)

### ==================================
### GOLD LAYER
### ==================================

@dp.temporary_view(
    name=f"{notion_table_name}_gold_staging",
    comment=f"Incremental dimension key lookup for {notion_table_name}."
)
def budget_gold_staging():

    # Read the clean silver fact stream
    budget_stream = dp.read_stream(silver_table_name).alias('budget_silver')

    # Read the dimensions statically (snapshot per micro-batch)
    dim_subcategory = with_effective_dates(catalog, 'dim_subcategory').alias('dim_subcategory')
    dim_category = with_effective_dates(catalog, 'dim_category').alias('dim_category')
    dim_year = with_effective_dates(catalog, 'dim_year').alias('dim_year')
    dim_month = with_effective_dates(catalog, 'dim_month').alias('dim_month')

    # Perform the Temporal Joins for DK extraction
    fact_df = (
        budget_stream \
        .join(dim_subcategory,
              how='left',
              on= (sf.col('budget_silver.subcategory_id') == sf.col('dim_subcategory.id')) &
                  (sf.col('dim_subcategory.scd2_valid_from') <= sf.col('budget_silver.period_end')) &
                  (sf.col('dim_subcategory.scd2_valid_to') > sf.col('budget_silver.period_end'))) \
        .join(dim_category,
              how='left',
              on= (sf.col('dim_subcategory.category_id') == sf.col('dim_category.id')) &
                  (sf.col('dim_category.scd2_valid_from') <= sf.col('budget_silver.period_end')) &
                  (sf.col('dim_category.scd2_valid_to') > sf.col('budget_silver.period_end'))) \
        .join(dim_year,
              how='left',
              on= (sf.col('budget_silver.year_id') == sf.col('dim_year.id')) &
                  (sf.col('dim_year.scd2_valid_from') <= sf.col('budget_silver.period_end')) &
                  (sf.col('dim_year.scd2_valid_to') > sf.col('budget_silver.period_end'))) \
        .join(dim_month,
              how='left',
              on= (sf.col('budget_silver.month_id') == sf.col('dim_month.id')) &
                  (sf.col('dim_month.scd2_valid_from') <= sf.col('budget_silver.period_end')) &
                  (sf.col('dim_month.scd2_valid_to') > sf.col('budget_silver.period_end')))
    )

    return fact_df.select(
        'budget_silver.id'                                                                                       ,
        'budget_silver.title'                                                                                    ,
        'budget_silver.period_end'                                                                               ,
        'budget_silver.budget_amount'                                                                            ,
        sf.coalesce(sf.col('dim_year.year_dk'),               sf.lit(-1)).alias('year_dk').cast('bigint')        ,
        sf.coalesce(sf.col('dim_month.month_dk'),             sf.lit(-1)).alias('month_dk').cast('bigint')       ,
        sf.coalesce(sf.col('dim_category.category_dk'),       sf.lit(-1)).alias('category_dk').cast('bigint')    ,
        sf.coalesce(sf.col('dim_subcategory.subcategory_dk'), sf.lit(-1)).alias('subcategory_dk').cast('bigint') ,
        'budget_silver.is_archived'                                                                              ,
        'budget_silver.created_time'                                                                             ,
        'budget_silver.last_edited_time'                                                                         ,
        'budget_silver.load_date'                                                                                ,
        'budget_silver.is_deleted'
    )


# Set the schema of the gold table
gold_budget_schema = f"""
    id                      STRING,
    title                   STRING,
    period_end              DATE,
    budget_amount           DECIMAL(18, 2),
    year_dk                 BIGINT,
    month_dk                BIGINT,
    category_dk             BIGINT,
    subcategory_dk          BIGINT,
    is_archived             BOOLEAN,
    created_time            TIMESTAMP,
    last_edited_time        TIMESTAMP,
    load_date               TIMESTAMP
"""

dp.create_streaming_table(
    name=gold_table_name,
    schema=gold_budget_schema,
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