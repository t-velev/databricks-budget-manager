from pyspark import pipelines as dp
from src.core import load_s3_to_bronze, check_expectations, append_alive_and_deleted_records

### ==================================
### BRONZE LAYER
### ==================================

catalog = spark.conf.get("CATALOG_NAME")
s3_bucket_path = spark.conf.get("S3_BUCKET_PATH")

notion_table_name = 'subcategory'
notion_deleted_table_name = 'notion_deleted'

bronze_table_name = f'{catalog}.bronze.{notion_table_name}'
bronze_deleted_table_name = f'{catalog}.bronze.{notion_deleted_table_name}'
silver_table_name = f'{catalog}.silver.{notion_table_name}'
gold_table_name = f'{catalog}.gold.dim_{notion_table_name}'

# Set the schema of the bronze and silver tables
bronze_subcategory_schema = """
    id                STRING,
    title             STRING,
    type              STRING,
    account_id        STRING,
    category_id       STRING,
    flex_type         STRING,
    due_date          DATE,
    is_archived       BOOLEAN,
    created_time      TIMESTAMP,
    last_edited_time  TIMESTAMP,
    load_date         TIMESTAMP
"""

silver_subcategory_schema = """
    id                STRING,
    title             STRING,
    type              STRING,
    account_id        STRING,
    category_id       STRING,
    flex_type         STRING,
    due_date          DATE,
    is_archived       BOOLEAN,
    created_time      TIMESTAMP,
    last_edited_time  TIMESTAMP,
    load_date         TIMESTAMP,
    is_deleted        BOOLEAN
"""

# Extract the data from S3 and load it to Databricks bronze layer
load_s3_to_bronze(catalog, bronze_subcategory_schema, notion_table_name, s3_bucket_path, spark)

### ==================================
### SILVER LAYER
### ==================================

# List of timestamp columns to be standardized
timestamp_cols = ['created_time', 'last_edited_time', 'load_date']

expectations = {
    'id_not_null': 'id IS NOT NULL',
    'title_not_null': 'title IS NOT NULL',
    'type_not_null': 'type IS NOT NULL',
    'is_archived_not_null': 'is_archived IS NOT NULL',
    'created_time_not_null': 'created_time IS NOT NULL',
    'last_edited_time_not_null': 'last_edited_time IS NOT NULL',
    'load_date_not_null': 'load_date IS NOT NULL',
    'is_archived_is_boolean': 'is_archived IN (true, false)',
    'type_is_valid': "type IN ('Приход', 'Разход')"
}

check_expectations(notion_table_name, bronze_table_name, bronze_deleted_table_name, silver_table_name, silver_subcategory_schema, expectations, timestamp_cols, spark)

append_alive_and_deleted_records(silver_table_name, silver_subcategory_schema, notion_table_name, notion_deleted_table_name, spark)

### ==================================
### GOLD LAYER
### ==================================

# Set the schema of the gold table
gold_subcategory_schema = f"""
    {notion_table_name}_dk  BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
    id                      STRING,
    title                   STRING,
    type                    STRING,
    account_id              STRING,
    category_id             STRING,
    flex_type               STRING,
    due_date                DATE,
    is_archived             BOOLEAN,
    created_time            TIMESTAMP,
    last_edited_time        TIMESTAMP,
    load_date               TIMESTAMP,
    __START_AT              TIMESTAMP,
    __END_AT                TIMESTAMP
"""

dp.create_streaming_table(name=gold_table_name, schema=gold_subcategory_schema)

dp.create_auto_cdc_flow(
  target = gold_table_name,
  source = silver_table_name,
  keys = ['id'],
  sequence_by = 'load_date',
  apply_as_deletes = "is_deleted = true",
  except_column_list = ['is_deleted'],
  track_history_except_column_list = ['id', 'load_date', 'created_time', 'last_edited_time'],
  stored_as_scd_type = '2'
)