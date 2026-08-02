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


def check_expectations(notion_table_name, bronze_table_name, silver_table_name, expectations, timestamp_cols, spark):
    """
    Check the expectations for the given table and create quarantine rules for records that do not meet the expectations.
    The quarantined records will be stored in a separate quarantine table.
    """

    # Join all expectations with AND operator and negate the result to create quarantine rules
    quarantine_rules = "NOT({0})".format(" AND ".join(expectations.values()))

    # Create temporary table flagging quarantined records based on the defined expectations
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
        )

    # Create the target silver table and load the bronze data into it
    @dp.table(name=silver_table_name, comment=f"Data ingested for {notion_table_name} table from bronze layer.")
    def account_silver_flow():
        return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = false')

    # Create the quarantine table and load the quarantined data into it
    @dp.table(name=f'{silver_table_name}_quarantine', comment=f"Quarantined data for {notion_table_name} table from bronze layer.")
    def account_quarantine_flow():
        return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = true')