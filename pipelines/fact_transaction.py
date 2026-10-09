import pyspark.sql.functions as sf
from pyspark import pipelines as dp
from src.core import load_s3_to_bronze, check_expectations

### ==================================
### BRONZE LAYER
### ==================================

aws_acc = spark.conf.get("AWS_ACC_NUMBER")
catalog = spark.conf.get("CATALOG_NAME")

notion_table_name = 'transaction'
bronze_table_name = f'{catalog}.bronze.{notion_table_name}'
silver_table_name = f'{catalog}.silver.{notion_table_name}'
gold_table_name = f'{catalog}.gold.fact_{notion_table_name}'

# Set the schema of the bronze table
bronze_transaction_schema = """
    id                STRING,
    title             STRING,
    type              STRING,
    date              DATE,
    amount            FLOAT,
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

# Extract the data from S3 and load it to Databricks bronze layer
load_s3_to_bronze(bronze_transaction_schema, notion_table_name, aws_acc, spark)

### ==================================
### SILVER LAYER
### ==================================

# List of timestamp columns to be standardized
timestamp_cols = ['created_time', 'last_edited_time', 'load_date', 'ntn_extract_date']

expectations = {
    'id_not_null': 'id IS NOT NULL',
    'title_not_null': 'title IS NOT NULL',
    'type_not_null': 'type IS NOT NULL',
    'date_not_null': 'date IS NOT NULL',
    'amount_not_null': 'amount IS NOT NULL',
    'status_not_null': 'status IS NOT NULL',
    'is_template_not_null': 'is_template IS NOT NULL',
    'created_time_not_null': 'created_time IS NOT NULL',
    'last_edited_time_not_null': 'last_edited_time IS NOT NULL',
    'load_date_not_null': 'load_date IS NOT NULL',
    'ntn_extract_date_not_null': 'ntn_extract_date IS NOT NULL',
    'is_template_is_boolean': 'is_template IN (true, false)'
}

# Join all expectations with AND operator and negate the result to create quarantine rules
quarantine_rules = "NOT({0})".format(" AND ".join(expectations.values()))

# Read bronze stream, perform joins/transformations, and flag quarantined records
@dp.table(
    name=f"{notion_table_name}_check_expectations",
    temporary = True,
    comment=f"Expectation check staging for {notion_table_name}."
)
def transaction_expectations_staging():
    transaction_stream = dp.read_stream(bronze_table_name).alias('transaction')
    subcategory_static = dp.read(f"{catalog}.bronze.subcategory").alias('subcategory')

    return (
        transaction_stream.join(
            subcategory_static,
            how="left",
            on=sf.col('transaction.subcategory_id') == sf.col('subcategory.id')
        )
        .select(
            sf.col('transaction.*'),
            sf.col('subcategory.category_id').alias('category_id'),
            sf.col('subcategory.account_id').alias('account_id')
        )
        .withColumns({col: sf.date_trunc('second', sf.col(col)) for col in timestamp_cols})
        .withColumn("is_quarantined", sf.expr(quarantine_rules))
    )

# Load valid records into Silver
@dp.table(
    name=silver_table_name,
    comment=f"Data ingested for {notion_table_name} table from bronze layer."
)
def transaction_silver_clean_flow():
    return dp.read_stream(f"{notion_table_name}_check_expectations").filter('is_quarantined = false')

# Load quarantined records into Silver Quarantine
@dp.table(
    name=f'{silver_table_name}_quarantine',
    comment=f"Quarantined data for {notion_table_name} table from bronze layer."
)
def transaction_quarantine_flow():
    return dp.read_stream(f"{notion_table_name}_check_expectations").filter('is_quarantined = true')


### ==================================
### GOLD LAYER
### ==================================

@dp.table(
    name=gold_table_name,
    comment=f"Data ingested for {notion_table_name} table from gold layer."
)
def transaction_gold_flow():

    # Read the clean silver fact stream
    transaction_stream = dp.read_stream(silver_table_name).alias('transaction_silver')

    # Read the dimensions statically (snapshot per micro-batch)
    dim_subcategory = dp.read(f'{catalog}.gold.dim_subcategory').alias('dim_subcategory')
    dim_category = dp.read(f'{catalog}.gold.dim_category').alias('dim_category')
    dim_year = dp.read(f'{catalog}.gold.dim_year').alias('dim_year')
    dim_month = dp.read(f'{catalog}.gold.dim_month').alias('dim_month')
    dim_account = dp.read(f'{catalog}.gold.dim_account').alias('dim_account')

    # Perform the Temporal Joins for DK extraction
    fact_df = (
        transaction_stream \
        .join(dim_subcategory,
              how='left',
              on= (sf.col('transaction_silver.subcategory_id') == sf.col('dim_subcategory.id')) &
                  (sf.col('dim_subcategory.__START_AT')        <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_subcategory.__END_AT').isNull() | (sf.col('dim_subcategory.__END_AT') > sf.col('transaction_silver.date')))) \
        .join(dim_category,
              how='left',
              on= (sf.col('transaction_silver.category_id') == sf.col('dim_category.id')) &
                  (sf.col('dim_category.__START_AT')        <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_category.__END_AT').isNull() | (sf.col('dim_category.__END_AT') > sf.col('transaction_silver.date')))) \
        .join(dim_year,
              how='left',
              on= (sf.col('transaction_silver.year_id') == sf.col('dim_year.id')) &
                  (sf.col('dim_year.__START_AT')        <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_year.__END_AT').isNull() | (sf.col('dim_year.__END_AT') > sf.col('transaction_silver.date')))) \
        .join(dim_month,
              how='left',
              on= (sf.col('transaction_silver.month_id') == sf.col('dim_month.id')) &
                  (sf.col('dim_month.__START_AT')        <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_month.__END_AT').isNull() | (sf.col('dim_month.__END_AT') > sf.col('transaction_silver.date')))) \
        .join(dim_account,
              how='left',
              on= (sf.col('transaction_silver.account_id') == sf.col('dim_account.id')) &
                  (sf.col('dim_account.__START_AT')        <= sf.col('transaction_silver.date')) &
                  (sf.col('dim_account.__END_AT').isNull() | (sf.col('dim_account.__END_AT') > sf.col('transaction_silver.date'))))
    )

    return fact_df.select(
        'transaction_silver.id'               ,
        'transaction_silver.title'            ,
        'transaction_silver.type'             ,
        'transaction_silver.date'             ,
        'transaction_silver.amount'           ,
        'transaction_silver.status'           ,
        'transaction_silver.note'             ,
        'dim_year.year_dk'                    ,
        'dim_month.month_dk'                  ,
        'dim_category.category_dk'            ,
        'dim_subcategory.subcategory_dk'      ,
        'dim_account.account_dk'              ,
        'transaction_silver.is_template'      ,
        'transaction_silver.created_time'     ,
        'transaction_silver.last_edited_time' ,
        'transaction_silver.load_date'        ,
        'transaction_silver.ntn_extract_date'
    )