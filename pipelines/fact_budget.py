import pyspark.sql.functions as sf
from pyspark import pipelines as dp
from src.core import load_s3_to_bronze, check_expectations, with_effective_dates

### ==================================
### BRONZE LAYER
### ==================================

aws_acc = spark.conf.get("AWS_ACC_NUMBER")
catalog = spark.conf.get("CATALOG_NAME")

notion_table_name = 'budget'
bronze_table_name = f'{catalog}.bronze.{notion_table_name}'
silver_table_name = f'{catalog}.silver.{notion_table_name}'
gold_table_name = f'{catalog}.gold.fact_{notion_table_name}'

# Set the schema of the bronze table
bronze_budget_schema = """
    id                STRING,
    title             STRING,
    period_end        DATE,
    budget_amount     FLOAT,
    year_id           STRING,
    month_id          STRING,
    subcategory_id    STRING,
    is_archived       BOOLEAN,
    created_time      TIMESTAMP,
    last_edited_time  TIMESTAMP,
    load_date         TIMESTAMP
"""

# Extract the data from S3 and load it to Databricks bronze layer
load_s3_to_bronze(bronze_budget_schema, notion_table_name, spark)

### ==================================
### SILVER LAYER
### ==================================

# List of timestamp columns to be standardized
timestamp_cols = ['created_time', 'last_edited_time', 'load_date']

expectations = {
    'id_not_null': 'id IS NOT NULL',
    'title_not_null': 'title IS NOT NULL',
    'period_end': 'period_end IS NOT NULL',
    'is_archived_not_null': 'is_archived IS NOT NULL',
    'created_time_not_null': 'created_time IS NOT NULL',
    'last_edited_time_not_null': 'last_edited_time IS NOT NULL',
    'load_date_not_null': 'load_date IS NOT NULL',
    'is_archived_is_boolean': 'is_archived IN (true, false)',
}

# Join all expectations with AND operator and negate the result to create quarantine rules
quarantine_rules = "NOT({0})".format(" AND ".join(expectations.values()))

# Read bronze stream, perform joins/transformations, and flag quarantined records
@dp.table(
    name=f"{notion_table_name}_check_expectations",
    temporary = True,
    comment=f"Expectation check staging for {notion_table_name}."
)
def budget_expectations_staging():
    budget_stream = dp.read_stream(bronze_table_name).alias('budget')
    subcategory_static = dp.read(f"{catalog}.bronze.subcategory").alias('subcategory')

    return (
        budget_stream.join(
            subcategory_static,
            how="left",
            on=sf.col('budget.subcategory_id') == sf.col('subcategory.id')
        )
        .select(
            sf.col('budget.*'),
            sf.col('subcategory.category_id').alias('category_id')
        )
        .withColumns({col: sf.date_trunc('second', sf.col(col)) for col in timestamp_cols})
        .withColumn("is_quarantined", sf.expr(quarantine_rules))
    )

# Load valid records into Silver
@dp.table(
    name=silver_table_name,
    comment=f"Data ingested for {notion_table_name} table from bronze layer."
)
def budget_silver_clean_flow():
    return dp.read_stream(f"{notion_table_name}_check_expectations").filter('is_quarantined = false')

# Load quarantined records into Silver Quarantine
@dp.table(
    name=f'{silver_table_name}_quarantine',
    comment=f"Quarantined data for {notion_table_name} table from bronze layer."
)
def budget_quarantine_flow():
    return dp.read_stream(f"{notion_table_name}_check_expectations").filter('is_quarantined = true')

# check_expectations(notion_table_name, bronze_table_name, silver_table_name, expectations, timestamp_cols, spark)

### ==================================
### GOLD LAYER
### ==================================

@dp.table(
    name=gold_table_name,
    comment=f"Data ingested for {notion_table_name} table from gold layer."
)
def budget_gold_flow():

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
              on= (sf.col('budget_silver.category_id') == sf.col('dim_category.id')) &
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
        'budget_silver.id'                                                                        ,
        'budget_silver.title'                                                                     ,
        'budget_silver.period_end'                                                                ,
        'budget_silver.budget_amount'                                                             ,
        sf.coalesce(sf.col('dim_year.year_dk'),               sf.lit(-1)).alias('year_dk')        ,
        sf.coalesce(sf.col('dim_month.month_dk'),             sf.lit(-1)).alias('month_dk')       ,
        sf.coalesce(sf.col('dim_category.category_dk'),       sf.lit(-1)).alias('category_dk')    ,
        sf.coalesce(sf.col('dim_subcategory.subcategory_dk'), sf.lit(-1)).alias('subcategory_dk') ,
        'budget_silver.is_archived'                                                               ,
        'budget_silver.created_time'                                                              ,
        'budget_silver.last_edited_time'                                                          ,
        'budget_silver.load_date'
    )