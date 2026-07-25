import pyspark.sql.functions as sf
from pyspark import pipelines as dp

def load_s3_to_bronze(table_schema, table_name, aws_acc, spark):
    """Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks bronze table"""

    # Set data paths
    s3_root_folder = f's3://aws-budget-manager-datalake-{aws_acc}/raw_notion/{table_name}/'
    databricks_table = f'databricks_budget_manager.bronze.{table_name}'

    # Create the target bronze table and load the raw data from S3 into it
    @dp.table(name=databricks_table, comment=f"Raw data ingested from S3 for the {table_name} table")
    def s3_to_bronze():
        return (
            spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format", "csv")
                .option("header", "true")
                .schema(table_schema)
                .load(s3_root_folder)
                .withColumn('ntn_extract_date', sf.to_utc_timestamp(
                    sf.to_timestamp(sf.col('_metadata.file_name').substr(1,14), format='yyyyMMddHHmmss'),
                    'Europe/Sofia'
                    ))
        )