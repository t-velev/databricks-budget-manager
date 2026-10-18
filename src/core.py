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
    """Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks bronze table"""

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
    """Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks bronze table"""

    # Set data paths
    s3_raw_file_path = f's3://databricks-budget-manager-notion-raw/deleted'
    databricks_table = f'databricks_budget_manager.bronze.notion_deleted'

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


def check_expectations(notion_table_name, bronze_table_name, silver_table_name, silver_table_schema, expectations, timestamp_cols, spark):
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
                            .withColumn("is_deleted", sf.lit(False))
        )

    # Create temporary table flagging DELETED records based on notion_audit_ids table
    @dp.table(
        name=f'{notion_table_name}_deleted',
        temporary=True
    )
    def account_data_deleted():

        from pyspark.sql.window import Window

        # Define a Window by source_name
        latest_batch_window = Window.partitionBy("source_name").orderBy(sf.col("load_date").desc())

        # Use the Window with rank() to "tag" the latest rows for each source
        ranked_audit_df = spark.read.table("notion_audit_ids").withColumn("rank", sf.rank().over(latest_batch_window))

        # Filter only the latest batch of records for each source
        current_audit_ids = (
            ranked_audit_df
            .filter(sf.col("rank") == 1)
            .filter(sf.col("source_name") == notion_table_name)
            .select("id")
        )

        # Get deleted records (with ids in the bronze table not existing in the audit table)
        ghosted_records = spark.read.table(bronze_table_name).join(current_audit_ids, on='id', how='left_anti')

        return (ghosted_records.withColumn('is_deleted', sf.lit(True)))


    dp.create_streaming_table(name=silver_table_name, schema=silver_table_schema)

    # Append HEALTHY and ALIVE records
    @dp.append_flow(name='append_healthy_alive', target=silver_table_name)
    def append_healthy():
        return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = false and is_deleted = false').drop('is_quarantined')

    # Append DELETED records
    @dp.append_flow(name='append_deleted', target=silver_table_name)
    def append_deleted_records():
        return (spark.read.table(f'{notion_table_name}_deleted'))

    # Create the quarantine table and load the quarantined data into it
    @dp.table(name=f'{silver_table_name}_quarantine', comment=f"Quarantined data for {notion_table_name} table from bronze layer.")
    def account_quarantine_flow():
        return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = true')

    # # Append ALIVE records
    # @dp.append_flow(name='append_alive', target=silver_table_name)
    # def append_alive_records():
    #     return (spark.readStream.table(bronze_table_name).withColumn('is_deleted', sf.lit(False)))

    # # Create the target silver table and load the bronze data into it
    # @dp.table(name=silver_table_name, comment=f"Data ingested for {notion_table_name} table from bronze layer.")
    # def account_silver_flow():
    #     return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = false')
