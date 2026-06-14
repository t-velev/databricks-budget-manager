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

print("Spark session successfully connected to the cloud cluster!")

# %% [markdown]
# ### Create Databricks Unity Catalog

# %%
# %sql

-- Create catalog
create catalog if not exists databricks_budget_manager
    comment "Databricks Budget Manager"
    managed location 's3://aws-budget-manager-datalake-089029531899/'
;

# %% [markdown]
# ### Create schemas BRONZE, SILVER, and GOLD

# %%
# %sql

-- drop default schema
drop schema if exists databricks_budget_manager.DEFAULT cascade;

-- create bronze schema
create schema if not exists databricks_budget_manager.BRONZE;

-- create silver schema
create schema if not exists databricks_budget_manager.SILVER;

-- create gold schema
create schema if not exists databricks_budget_manager.GOLD;

# %% [markdown]
# ### Create table gold.DIM_ACCOUNT

# %%
# %sql

drop table if exists databricks_budget_manager.gold.DIM_ACCOUNT;

create table databricks_budget_manager.gold.DIM_ACCOUNT
(
    id                  varchar(50) ,
    title               varchar(500),
    is_archived         boolean     ,
    created_time        timestamp   ,
    last_edited_time    timestamp   ,
    scd2_valid_from     timestamp   ,
    scd2_valid_to       timestamp   ,
    is_current          boolean
)
;
