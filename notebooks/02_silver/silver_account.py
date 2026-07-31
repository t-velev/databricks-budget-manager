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
# ### Clean Bronze ACCOUNT data

# %%
from pyspark import pipelines as dp
import pyspark.sql.functions as sf

table_name = 'account'

# Set data paths
bronze_table_name = f'databricks_budget_manager.bronze.{table_name}'
silver_table_name = f'databricks_budget_manager.silver.{table_name}'

# List of timestamp columns to be standardized
timestamp_cols = ['created_time', 'last_edited_time', 'load_date', 'ntn_extract_date']

expectations = {
    'id_not_null': 'id IS NOT NULL',
    'title_not_null': 'title IS NOT NULL',
    'is_archived_not_null': 'is_archived IS NOT NULL',
    'created_time_not_null': 'created_time IS NOT NULL',
    'last_edited_time_not_null': 'last_edited_time IS NOT NULL',
    'load_date_not_null': 'load_date IS NOT NULL',
    'ntn_extract_date_not_null': 'ntn_extract_date IS NOT NULL',
    'is_archived_is_boolean': 'is_archived IN (true, false)',
}

# Join all expectations with AND operator and negate the result to create quarantine rules
quarantine_rules = "NOT({0})".format(" AND ".join(expectations.values()))

# Create temporary table flagging quarantined records based on the defined expectations
@dp.table(
  name='account_check_expectations',
  temporary=True,
  partition_cols=["is_quarantined"],
)
@dp.expect_all(expectations)
def account_data_quarantine():
  return (
    spark.readStream.table(bronze_table_name)
                    .withColumn("is_quarantined", sf.expr(quarantine_rules))
  )

# Create the target silver table and load the bronze data into it
@dp.table(name=silver_table_name, comment=f"Data ingested for {table_name} table from bronze layer.")
def account_silver_flow():
    return (spark.readStream.table('account_check_expectations')
                            .filter('is_quarantined = false')
                            .withColumns({col: sf.date_trunc('second', sf.col(col)) for col in timestamp_cols})
                            )

# Create the quarantine table and load the quarantined data into it
@dp.table(name=f'{silver_table_name}_quarantine', comment=f"Quarantined data for {table_name} table from bronze layer.")
def account_quarantine_flow():
    return (spark.readStream.table('account_check_expectations')
                            .filter('is_quarantined = true')
                            .withColumns({col: sf.date_trunc('second', sf.col(col)) for col in timestamp_cols})
                            )
