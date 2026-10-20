import pyspark.sql.functions as sf
from pyspark import pipelines as dp


def load_s3_to_bronze(table_schema, table_name, spark):
    """Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks bronze table"""

    # Set data paths
    s3_raw_file_path = f's3://databricks-budget-manager-notion-raw/raw/{table_name}'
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
                .load(s3_raw_file_path)
        )


def load_s3_audit_to_bronze(table_schema, table_name, spark):
    """Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks notion_audit_ids table"""

    # Set data paths
    s3_raw_file_path = f's3://databricks-budget-manager-notion-raw/audit/{table_name}'
    databricks_table = f'databricks_budget_manager.bronze.notion_audit_ids'

    # Create the target bronze table and load the raw data from S3 into it
    @dp.table(name=databricks_table, comment=f"Raw data ingested from S3 for the notion_audit_ids table")
    def s3_to_bronze():
        return (
            spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format", "csv")
                .option("header", "true")
                .schema(table_schema)
                .load(s3_raw_file_path)
        )

def load_s3_deleted_to_bronze(table_schema, table_name, spark):
    """Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks notion_deleted table"""

    # Set data paths
    s3_raw_file_path = f's3://databricks-budget-manager-notion-raw/deleted'
    databricks_table = f'databricks_budget_manager.bronze.{table_name}'

    # Create the target bronze table and load the raw data from S3 into it
    @dp.table(name=databricks_table, comment=f"Raw data ingested from S3 for the notion_deleted table")
    def s3_to_bronze():
        return (
            spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format", "csv")
                .option("header", "true")
                .schema(table_schema)
                .load(s3_raw_file_path)
        )


def check_expectations(notion_table_name, bronze_table_name, notion_deleted_table_name, silver_table_name, silver_table_schema, expectations, timestamp_cols, spark):
    """
    Check the expectations for the given table and create quarantine rules for records that do not meet the expectations.
    The quarantined records will be stored in a separate quarantine table.
    """

    # Join all expectations with AND operator and negate the result to create quarantine rules
    quarantine_rules = "NOT({0})".format(" AND ".join(expectations.values()))

    # Create temporary table flagging QUARANTINED records based on the defined expectations
    @dp.table(
        name=f'{notion_table_name}_check_expectations',
        temporary=True,
        partition_cols=["is_quarantined"],
    )
    @dp.expect_all(expectations)
    def account_data_quarantine():
        return (
            spark.readStream.table(bronze_table_name)
                            .withColumns({col: sf.date_trunc('second', sf.col(col)) for col in timestamp_cols})
                            .withColumn("is_quarantined", sf.expr(quarantine_rules))
                            .withColumn('is_deleted', sf.lit(False))
        )


    dp.create_streaming_table(name=silver_table_name, schema=silver_table_schema)

    # Append HEALTHY and ALIVE records
    @dp.append_flow(name='append_healthy_alive', target=silver_table_name)
    def append_healthy():
        return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = false').drop('is_quarantined')

    # Append DELETED records
    @dp.append_flow(name='append_deleted', target=silver_table_name)
    def append_deleted_records():
        return (spark.readStream.table(notion_deleted_table_name)
                                .filter(f"table_name = '{notion_table_name}'")
                                .select(
                                        sf.col('id'),
                                        sf.lit(None).cast('string').alias('title'),
                                        sf.lit(None).cast('boolean').alias('is_archived'),
                                        sf.lit(None).cast('timestamp').alias('created_time'),
                                        sf.col('load_date').alias('last_edited_time'),
                                        sf.lit(True).cast('boolean').alias('is_deleted'),
                                        sf.col('load_date')
                                        )
                )

    # Create the quarantine table and load the quarantined data into it
    @dp.table(name=f'{silver_table_name}_quarantine', comment=f"Quarantined data for {notion_table_name} table from bronze layer.")
    def account_quarantine_flow():
        return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = true').drop('is_quarantined')