from pyspark import pipelines as dp

bronze_audit_schema = """
    id           STRING,
    title        STRING,
    source_name  STRING,
    load_date    TIMESTAMP
"""

# Set data paths
s3_raw_file_path = f's3://databricks-budget-manager-notion-raw/audit/'
databricks_table = f'databricks_budget_manager.bronze.notion_audit_ids'

# Create the target bronze table and load the raw data from S3 into it
@dp.table(name=databricks_table, comment=f"Raw data ingested from S3 for the notion_audit_ids table")
def s3_to_bronze():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .schema(bronze_audit_schema)
            .load(s3_raw_file_path)
    )