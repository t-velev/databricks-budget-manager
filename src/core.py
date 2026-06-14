from databricks.connect import DatabricksSession
import pyspark.sql.functions as sf

def cluster_connect():
    '''Initialize spark session to the Databricks cluster and set the timezone to UTC'''

    # Initialize the connection to the cloud cluster
    spark = DatabricksSession.builder.getOrCreate()

    # Set spark session to UTC timezone
    spark.conf.set('spark.sql.session.timeZone', 'UTC')

    print("Spark session successfully connected to the cloud cluster!")

    return spark


def load_s3_to_bronze(table_schema, table_name, aws_acc, spark):
    '''Use AutoLoader to track and read the last loaded data in S3 and load it in Databricks bronze table'''

    # Set data paths
    s3_root_folder = f's3://aws-budget-manager-datalake-{aws_acc}/raw_notion/{table_name}/'
    checkpoint_path = f's3://aws-budget-manager-datalake-{aws_acc}/_checkpoint/{table_name}/'
    databricks_table = f'databricks_budget_manager.bronze.{table_name}'

    # Use Auto Loader to extract and load only new data
    query = (spark.readStream
                  .format("cloudFiles")
                  .option("cloudFiles.format", "csv")
                  .option("header", "true")
                  .option("cloudFiles.schemaLocation", checkpoint_path)
                  .schema(table_schema)
                  .load(s3_root_folder)
                  .withColumn('ntn_extract_date', sf.to_utc_timestamp(
                      sf.to_timestamp(sf.col('_metadata.file_name').substr(1,14), format='yyyyMMddHHmmss'),
                      'Europe/Sofia'
                      ))
                  .writeStream
                  .option("checkpointLocation", checkpoint_path)
                  .trigger(availableNow=True)
                  .toTable(databricks_table)
                  )

    # Block the rest of the script until the Auto Loader query finish
    query.awaitTermination(300)

    if not query.isActive:
        print(f'Table bronze.{table_name} was loaded successfully.')
    else:
        print(f'Warning: Stream for {table_name} timed out after 300 seconds.')