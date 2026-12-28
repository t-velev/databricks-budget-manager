"""Unit tests for pipelines/dim_subcategory.py.

Tests marked `databricks` run real Spark logic on in-memory data and need a Databricks connection.
The other tests use mocks only and run anywhere, including CI.
"""

import datetime as dt
import importlib.util
from pathlib import Path
from unittest.mock import MagicMock
import pyspark
import pytest
import src.core as core

PIPELINE_FILE = Path(__file__).resolve().parents[1] / 'pipelines' / 'dim_subcategory.py'
# Keep the real function: the fixtures below replace it, but the expectations test needs it
REAL_CHECK_EXPECTATIONS = core.check_expectations

BRONZE_COLUMNS = [
    ('id', 'STRING'),
    ('title', 'STRING'),
    ('type', 'STRING'),
    ('account_id', 'STRING'),
    ('category_id', 'STRING'),
    ('flex_type', 'STRING'),
    ('due_date', 'DATE'),
    ('is_archived', 'BOOLEAN'),
    ('created_time', 'TIMESTAMP'),
    ('last_edited_time', 'TIMESTAMP'),
    ('load_date', 'TIMESTAMP'),
]


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def fake_dp(monkeypatch):
    """Replace pyspark.pipelines, which the file uses to declare the gold table and CDC flow."""
    fake = MagicMock()
    # raising=False allows setting the attribute even if the real module was never imported
    monkeypatch.setattr(pyspark, 'pipelines', fake, raising=False)
    return fake


# Each shared function is tested in test_core.py, so here only the arguments matter
@pytest.fixture
def fake_core(monkeypatch):
    """Replace the three src.core functions to record what the file passes to them."""
    fake = MagicMock()
    for name in ('load_s3_to_bronze', 'check_expectations', 'append_alive_and_deleted_records'):
        # The file's `from src.core import ...` will pick up these replacements
        monkeypatch.setattr(core, name, getattr(fake, name))
    return fake


# Naming fake_dp and fake_core here guarantees both replacements happen before the file runs
@pytest.fixture
def pipeline(fake_dp, fake_core):
    """Run the pipeline file from top to bottom and return it as a module."""
    spec = importlib.util.spec_from_file_location('dim_subcategory', PIPELINE_FILE)
    module = importlib.util.module_from_spec(spec)
    # Databricks provides a global `spark` to pipeline files, so the test must provide one too
    module.spark = MagicMock()
    configuration = {'CATALOG_NAME': 'test_catalog', 'S3_BUCKET_PATH': 's3://test-bucket'}
    module.spark.conf.get.side_effect = configuration.get
    spec.loader.exec_module(module)
    return module


# scope='module' creates the session once and shares it between all tests in this file
@pytest.fixture(scope='module')
def spark_session():
    """A real Spark session on Databricks serverless compute."""
    # Imported here so that CI, which skips the Spark tests, never tries to connect
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless().getOrCreate()


def columns(schema):
    """Turn a schema string into a list of (column name, type) pairs."""
    return [tuple(line.replace(',', ' ').split()[:2]) for line in schema.strip().splitlines()]


### ===============================================
### Bronze layer
### ===============================================

def test_bronze_load(pipeline, fake_core):
    """The subcategory files are loaded from S3 with the expected columns and types."""
    fake_core.load_s3_to_bronze.assert_called_once()
    # .args holds the positional arguments of the recorded call
    catalog, schema, table_name, s3_bucket_path, spark = fake_core.load_s3_to_bronze.call_args.args

    assert (catalog, table_name, s3_bucket_path) == ('test_catalog', 'subcategory', 's3://test-bucket')
    assert columns(schema) == BRONZE_COLUMNS
    assert spark is pipeline.spark


### ===============================================
### Silver layer
### ===============================================

def test_silver_checks_are_applied_to_bronze(pipeline, fake_core):
    """The bronze table is checked and all three timestamp columns are standardized."""
    fake_core.check_expectations.assert_called_once()
    table_name, bronze_table, expectations, timestamp_cols, spark = fake_core.check_expectations.call_args.args

    assert (table_name, bronze_table) == ('subcategory', 'test_catalog.bronze.subcategory')
    assert timestamp_cols == ['created_time', 'last_edited_time', 'load_date']
    # The rules themselves are tested with real Spark further down
    assert len(expectations) == 9
    assert spark is pipeline.spark


def test_silver_table_receives_alive_and_deleted_records(pipeline, fake_core):
    """The silver table is the bronze columns plus is_deleted, fed with the delete events."""
    fake_core.append_alive_and_deleted_records.assert_called_once()
    silver_table, schema, table_name, deleted_table, spark = fake_core.append_alive_and_deleted_records.call_args.args

    assert silver_table == 'test_catalog.silver.subcategory'
    assert table_name == 'subcategory'
    assert deleted_table == 'test_catalog.bronze.notion_deleted'
    assert columns(schema) == BRONZE_COLUMNS + [('is_deleted', 'BOOLEAN')]
    assert spark is pipeline.spark


# The `databricks` marker lets CI skip this test with: pytest -m "not databricks"
@pytest.mark.databricks
def test_expectations(pipeline, fake_core, monkeypatch, spark_session):
    """Every bad row is caught by the right rules, and a valid row passes all of them."""
    loaded = dt.datetime(2026, 1, 15, 12, 0, 0)
    valid = {
        'id': '1',
        'title': 'Groceries',
        'type': 'Разход',
        'account_id': 'a1',
        'category_id': 'c1',
        'flex_type': 'Fixed',
        'due_date': dt.date(2026, 1, 31),
        'is_archived': False,
        'created_time': loaded,
        'last_edited_time': loaded,
        'load_date': loaded,
    }
    # Each case: (the change made to the valid row, the rules that must fail)
    cases = {
        'valid_expense': ({}, []),
        'valid_income': ({'type': 'Приход'}, []),
        # No rule covers these columns, so empty relations and dates are accepted
        'no_optional_values': (
            {'account_id': None, 'category_id': None, 'flex_type': None, 'due_date': None},
            [],
        ),
        'no_id': ({'id': None}, ['id_not_null']),
        'no_title': ({'title': None}, ['title_not_null']),
        # NULL fails both type rules
        'no_type': ({'type': None}, ['type_not_null', 'type_is_valid']),
        'unknown_type': ({'type': 'Трансфер'}, ['type_is_valid']),
        # NULL fails both rules: it is missing, and it is not IN (true, false)
        'no_is_archived': ({'is_archived': None}, ['is_archived_not_null', 'is_archived_is_boolean']),
        'no_created_time': ({'created_time': None}, ['created_time_not_null']),
        'no_last_edited_time': ({'last_edited_time': None}, ['last_edited_time_not_null']),
        'no_load_date': ({'load_date': None}, ['load_date_not_null']),
    }
    # Build the rows with the file's own bronze schema, plus a column that names the case
    bronze_schema = fake_core.load_s3_to_bronze.call_args.args[1]
    rows = [(*{**valid, **change}.values(), case) for case, (change, _) in cases.items()]
    bronze_df = spark_session.createDataFrame(rows, f'{bronze_schema.strip()}, case_name STRING')

    # Run the real check_expectations with the rules this file passed to it
    captured = []

    def keep(func):
        captured.append(func)
        return func

    core_dp = MagicMock()
    core_dp.table.return_value = keep
    core_dp.expect_all.return_value = lambda func: func
    monkeypatch.setattr(core, 'dp', core_dp)
    mock_spark = MagicMock()
    mock_spark.readStream.table.return_value = bronze_df

    # The last recorded argument is the fake spark, so it is swapped for the one holding the rows
    *arguments, _ = fake_core.check_expectations.call_args.args
    REAL_CHECK_EXPECTATIONS(*arguments, mock_spark)
    # collect() runs the query and returns the rows to Python
    result = captured[0]().collect()

    actual = {row['case_name']: row['failed_rules'] for row in result}
    assert actual == {case: failed for case, (_, failed) in cases.items()}


### ===============================================
### Gold layer
### ===============================================

def test_gold_table(pipeline, fake_dp):
    """The dimension has a generated key, the business columns and the SCD2 validity columns."""
    fake_dp.create_streaming_table.assert_called_once()
    arguments = fake_dp.create_streaming_table.call_args.kwargs

    assert arguments['name'] == 'test_catalog.gold.dim_subcategory'
    assert columns(arguments['schema']) == (
        [('subcategory_dk', 'BIGINT')] + BRONZE_COLUMNS + [('__START_AT', 'TIMESTAMP'), ('__END_AT', 'TIMESTAMP')]
    )
    # Databricks fills the surrogate key itself
    assert 'GENERATED ALWAYS AS IDENTITY' in arguments['schema']


def test_gold_cdc_flow(pipeline, fake_dp):
    """Silver changes are applied to gold as SCD type 2, ordered by load_date."""
    # SCD2 itself runs only inside a Databricks pipeline, so the test checks its settings
    fake_dp.create_auto_cdc_flow.assert_called_once_with(
        target='test_catalog.gold.dim_subcategory',
        source='test_catalog.silver.subcategory',
        keys=['id'],
        sequence_by='load_date',
        apply_as_deletes='is_deleted = true',
        except_column_list=['is_deleted'],
        track_history_except_column_list=['id', 'load_date', 'created_time', 'last_edited_time'],
        stored_as_scd_type='2',
    )
