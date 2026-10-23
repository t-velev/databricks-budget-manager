from pyspark import pipelines as dp

bronze_deleted_schema = """
    id          STRING,
    table_name  STRING,
    load_date   TIMESTAMP
"""

# Set data paths
s3_raw_file_path = f's3://databricks-budget-manager-notion-raw/deleted/'
databricks_table = f'databricks_budget_manager.bronze.notion_deleted'

# Create the target bronze table and load the raw data from S3 into it
@dp.table(name=databricks_table, comment=f"Raw data ingested from S3 for the notion_deleted table")
def s3_to_bronze():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .schema(bronze_deleted_schema)
            .load(s3_raw_file_path)
    )