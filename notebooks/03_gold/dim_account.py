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
# ### Create DIM_ACCOUNT table

# %%
from pyspark import pipelines as dp

table_name = 'account'

# Set data paths
catalog = spark.conf.get("CATALOG_NAME")
silver_table_name = f'{catalog}.silver.{table_name}'
gold_table_name = f'{catalog}.gold.dim_{table_name}'

dp.create_streaming_table(name=gold_table_name)

dp.create_auto_cdc_flow(
  target = gold_table_name,
  source = silver_table_name,
  keys = ['id'],
  sequence_by = 'load_date',
  except_column_list = ['is_quarantined'],
  track_history_except_column_list = ['id', 'load_date', 'ntn_extract_date', 'created_time', 'last_edited_time'],
  stored_as_scd_type = '2',
)
