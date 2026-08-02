import pyspark.sql.functions as sf
from pyspark import pipelines as dp
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType
from src.core import load_s3_to_bronze

### ==================================
### BRONZE LAYER
### ==================================

aws_acc = spark.conf.get("AWS_ACC_NUMBER")
catalog = spark.conf.get("CATALOG_NAME")

table_name = 'category'
bronze_table_name = f'{catalog}.bronze.{table_name}'
silver_table_name = f'{catalog}.silver.{table_name}'
gold_table_name = f'{catalog}.gold.dim_{table_name}'

# Set the schema of the table
category_schema = StructType([
    StructField('id', StringType(), True),
    StructField('title', StringType(), True),
    StructField('type', StringType(), True),
    StructField('is_archived', BooleanType(), True),
    StructField('created_time', TimestampType(), True),
    StructField('last_edited_time', TimestampType(), True),
    StructField('load_date', TimestampType(), True)
])

# Extract the data from S3 and load it to Databricks bronze layer
load_s3_to_bronze(category_schema, table_name, aws_acc, spark)

### ==================================
### SILVER LAYER
### ==================================

# List of timestamp columns to be standardized
timestamp_cols = ['created_time', 'last_edited_time', 'load_date', 'ntn_extract_date']

expectations = {
    'id_not_null': 'id IS NOT NULL',
    'title_not_null': 'title IS NOT NULL',
    'type_not_null': 'type IS NOT NULL',
    'is_archived_not_null': 'is_archived IS NOT NULL',
    'created_time_not_null': 'created_time IS NOT NULL',
    'last_edited_time_not_null': 'last_edited_time IS NOT NULL',
    'load_date_not_null': 'load_date IS NOT NULL',
    'ntn_extract_date_not_null': 'ntn_extract_date IS NOT NULL',
    'is_archived_is_boolean': 'is_archived IN (true, false)',
    'type_is_valid': "type IN ('Приход', 'Разход')"
}

# Join all expectations with AND operator and negate the result to create quarantine rules
quarantine_rules = "NOT({0})".format(" AND ".join(expectations.values()))

# Create temporary table flagging quarantined records based on the defined expectations
@dp.table(
  name='category_check_expectations',
  temporary=True,
  partition_cols=["is_quarantined"],
)
@dp.expect_all(expectations)
def category_data_quarantine():
  return (
    spark.readStream.table(bronze_table_name)
                    .withColumns({col: sf.date_trunc('second', sf.col(col)) for col in timestamp_cols})
                    .withColumn("is_quarantined", sf.expr(quarantine_rules))
  )

# Create the target silver table and load the bronze data into it
@dp.table(name=silver_table_name, comment=f"Data ingested for {table_name} table from bronze layer.")
def category_silver_flow():
    return spark.readStream.table('category_check_expectations').filter('is_quarantined = false')

# Create the quarantine table and load the quarantined data into it
@dp.table(name=f'{silver_table_name}_quarantine', comment=f"Quarantined data for {table_name} table from bronze layer.")
def category_quarantine_flow():
    return spark.readStream.table('category_check_expectations').filter('is_quarantined = true')

### ==================================
### GOLD LAYER
### ==================================

dp.create_streaming_table(name=gold_table_name)

dp.create_auto_cdc_flow(
  target = gold_table_name,
  source = silver_table_name,
  keys = ['id'],
  sequence_by = 'load_date',
  except_column_list = ['is_quarantined'],
  track_history_except_column_list = ['id', 'load_date', 'ntn_extract_date', 'created_time', 'last_edited_time'],
  stored_as_scd_type = '2',
)