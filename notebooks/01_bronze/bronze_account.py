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
# ### Extract ACCOUNT data from S3 and insert it into bronze table

# %%
from src.core import load_s3_to_bronze
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, BooleanType

table_name = 'account'
aws_acc = spark.conf.get("AWS_ACC_NUMBER")

# Set the schema of the table
account_schema = StructType([
    StructField('id', StringType(), True),
    StructField('title', StringType(), True),
    StructField('is_archived', BooleanType(), True),
    StructField('created_time', TimestampType(), True),
    StructField('last_edited_time', TimestampType(), True),
    StructField('load_date', TimestampType(), True)
])

# Extract the data from S3 and load it to Databricks bronze layer
load_s3_to_bronze(account_schema, table_name, aws_acc, spark)
