from pyspark import pipelines as dp

catalog = spark.conf.get("CATALOG_NAME")
s3_bucket_path = spark.conf.get("S3_BUCKET_PATH")

bronze_audit_schema = """
    id           STRING,
    title        STRING,
    source_name  STRING,
    load_date    TIMESTAMP
"""

# Set data paths
s3_raw_file_path = f'{s3_bucket_path}/audit/'
databricks_table = f'{catalog}.bronze.notion_audit_ids'

# Create the target bronze table and load the raw data from S3 into it
@dp.table(name=databricks_table, comment=f"Raw data ingested from S3 for the notion_audit_ids table")
def s3_to_bronze():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .schema(bronze_audit_schema)
            .load(s3_raw_file_path)
    )
