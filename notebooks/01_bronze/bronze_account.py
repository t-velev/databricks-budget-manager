# ---
# jupyter:
#   jupytext:
#     cell_metadata_filter: -all
#     formats: ipynb,py:percent
#     notebook_metadata_filter: -kernelspec,-jupytext.text_representation.jupytext_version
#     text_representation:
#       extension: .py
#       format_name: percent
#       format_version: '1.3'
# ---

# %% [markdown]
# ### Connect to cloud cluster

# %%
from databricks.connect import DatabricksSession

# Initialize the connection to the cloud cluster
spark = DatabricksSession.builder.getOrCreate()

# Set spark session to UTC timezone
spark.conf.set('spark.sql.session.timeZone', 'UTC')

print("Spark session successfully connected to the cloud cluster!")

# %% [markdown]
# ### Extract ACCOUNT data from S3 and insert it into bronze table

# %%
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType
import pyspark.sql.functions as sf

s3_account_root = "s3://aws-budget-manager-datalake-089029531899/raw_notion/account/"
checkpoint_path = "s3://aws-budget-manager-datalake-089029531899/_checkpoint/account/"
databricks_table = 'databricks_budget_manager.bronze.account'

# Set the schema
account_schema = StructType([
    StructField('id', StringType(), True),
    StructField('title', StringType(), True),
    StructField('is_archived', BooleanType(), True),
    StructField('created_time', TimestampType(), True),
    StructField('last_edited_time', TimestampType(), True),
    StructField('load_date', TimestampType(), True)
])

# Use Auto Loader to extract and load only new data
(spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "csv")
  .option("header", "true")
  .option("cloudFiles.schemaLocation", checkpoint_path)
  .schema(account_schema)
  .load(s3_account_root)
  .withColumn('ntn_extract_date', sf.to_utc_timestamp(
      sf.to_timestamp(sf.col('_metadata.file_name').substr(1,14), format='yyyyMMddHHmmss'),
      'Europe/Sofia'
      ))
  .writeStream
  .option("checkpointLocation", checkpoint_path)
  .trigger(availableNow=True)
  .toTable(databricks_table))

# %% [markdown]
# ### Check the delta table

# %%
spark.table('databricks_budget_manager.bronze.account')
