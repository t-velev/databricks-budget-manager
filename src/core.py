import pyspark.sql.functions as sf
from pyspark import pipelines as dp
from pyspark.sql import Window

def load_s3_to_bronze(catalog, table_schema, table_name, s3_bucket_path, spark):
    """Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks bronze table"""

    # Set data paths
    s3_raw_file_path = f'{s3_bucket_path}/raw/{table_name}'
    databricks_table = f'{catalog}.bronze.{table_name}'

    # Create the target bronze table and load the raw data from S3 into it
    @dp.table(name=databricks_table, comment=f"Raw data ingested from S3 for the {table_name} table")
    def s3_to_bronze():
        return (
            spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format", "csv")
                .option("header", "true")
                .option("multiLine", "true")
                .option("escape", '"')
                .schema(table_schema)
                .load(s3_raw_file_path)
        )


def check_expectations(notion_table_name, bronze_table_name, expectations, timestamp_cols, spark):
    """
    Check the expectations for the given table and create quarantine rules for records that do not meet the expectations.
    The quarantined records will be stored in a separate quarantine table.
    """

    # Create temporary table flagging QUARANTINED records based on the defined expectations
    @dp.table(
        name=f'{notion_table_name}_check_expectations',
        temporary=True,
        partition_cols=["is_quarantined"],
    )
    @dp.expect_all(expectations)
    def quarantined_data():
        return (
            spark.readStream.table(bronze_table_name)
            .withColumns({col: sf.date_trunc('second', sf.col(col)) for col in timestamp_cols})
            .withColumn('is_deleted', sf.lit(False))
            # Create a column with a list of the expectations names that failed the test
            .withColumn(
                'failed_rules',
                # Returns a column with array values, excluding the NULL values from the input column
                sf.array_compact(
                    # Returns a column with array values
                    sf.array(
                        [   # Build a list with the rules names that fail the test and pass it as a parameter to .array()
                            sf.when(~sf.coalesce(sf.expr(sql_expr), sf.lit(False)), sf.lit(rule_name))  # the ~ negates the expr result (False <-> True)
                              .otherwise(sf.lit(None))
                            for rule_name, sql_expr in expectations.items()
                        ]
                    )
                )
            )
            .withColumn("is_quarantined", sf.size(sf.col('failed_rules')) > 0)
        )


def append_alive_and_deleted_records(silver_table_name, silver_table_schema, notion_table_name, notion_deleted_table_name, spark):
    """
    Create the Silver streaming table and append both healthy records (dropping expectation helper columns)
    and delete events for records that previously passed data-quality expectations.
    """

    dp.create_streaming_table(name=silver_table_name, schema=silver_table_schema)

    # Append HEALTHY and ALIVE records
    @dp.append_flow(name=f'append_healthy_alive_{notion_table_name}', target=silver_table_name)
    def append_healthy():
        return spark.readStream.table(f'{notion_table_name}_check_expectations').filter('is_quarantined = false').drop('failed_rules', 'is_quarantined')

    # Append DELETED records
    @dp.append_flow(name=f'append_deleted_{notion_table_name}', target=silver_table_name)
    def append_deleted_records():

        # Only forward deletes for records that previously passed expectations, so records
        # quarantined on initial load don't create null tombstone rows in Silver/Gold.
        # Reads upstream check_expectations (instead of Gold) to avoid a circular DAG dependency.
        # The load_date check prevents stale deletes from closing records revived later (e.g. on full refresh).
        healthy_records = (
            dp.read(f'{notion_table_name}_check_expectations')
            .filter('is_quarantined = false')
            .alias('healthy_records')
        )

        deleted_records = (
            spark.readStream.table(notion_deleted_table_name)
            .filter(f"table_name = '{notion_table_name}'")
            .alias('deleted_records')
        )

        deleted_df = deleted_records.join(
            healthy_records,
            how='left_semi',
            on=(
                (sf.col('deleted_records.id')        == sf.col('healthy_records.id')) &
                (sf.col('deleted_records.load_date') >= sf.col('healthy_records.load_date'))
            ),
        )

        return deleted_df.select(
            sf.col('id'),
            sf.date_trunc('second', sf.col('load_date')).alias('last_edited_time'),
            sf.lit(True).cast('boolean').alias('is_deleted'),
            sf.date_trunc('second', sf.col('load_date')).alias('load_date')
        )


def with_effective_dates(catalog, dim_name):
    """Static read of a gold SCD2 dim; the first version of each id is valid from the beginning of time."""

    w = Window.partitionBy("id").orderBy("__START_AT")
    dim_table = dp.read(f'{catalog}.gold.{dim_name}')

    return (
        dim_table
        .withColumn("_version_rn", sf.row_number().over(w))
        .withColumn("scd2_valid_from" , sf.when(sf.col("_version_rn") == 1, sf.lit("1990-01-01").cast("date")).otherwise(sf.to_date("__START_AT")))
        .withColumn("scd2_valid_to"   , sf.coalesce(sf.to_date("__END_AT"), sf.lit("9999-12-31").cast("date")))
        .drop("_version_rn")
    )
