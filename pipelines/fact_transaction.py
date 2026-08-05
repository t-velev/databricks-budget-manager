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

check_expectations(notion_table_name, bronze_table_name, silver_table_name, expectations, timestamp_cols, spark)

### ==================================
### GOLD LAYER
### ==================================

# Set the schema of the gold table
gold_transaction_schema = f"""
    id                      STRING,
    title                   STRING,
    type                    STRING,
    date                    DATE,
    amount                  FLOAT,
    status                  STRING,
    note                    STRING,
    year_id                 STRING,
    month_id                STRING,
    subcategory_id          STRING,
    is_template             BOOLEAN,
    created_time            TIMESTAMP,
    last_edited_time        TIMESTAMP,
    load_date               TIMESTAMP
    ntn_extract_date        TIMESTAMP,
    __START_AT              TIMESTAMP,
    __END_AT                TIMESTAMP
"""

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
