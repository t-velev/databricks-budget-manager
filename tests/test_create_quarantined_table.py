"""Unit tests for pipelines/create_quarantined_table.py.

Tests marked `databricks` run real Spark logic on in-memory data and need a Databricks connection.
The other tests use mocks only and run anywhere, including CI.
"""

import datetime as dt
import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock, call
import pyspark
import pytest

PIPELINE_FILE = Path(__file__).resolve().parents[1] / 'pipelines' / 'create_quarantined_table.py'
QUARANTINE_TABLE = 'test_catalog.silver.quarantined_records'
# Every Notion table whose bad records must reach the quarantine table
NOTION_TABLES = ['account', 'category', 'subcategory', 'year', 'month', 'budget', 'transaction']


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def fake_dp(monkeypatch):
    """Replace pyspark.pipelines and keep every function handed to @dp.append_flow."""
    fake = MagicMock()
    fake.functions = {}

    def register(**kwargs):
        # Stands in for @dp.append_flow(...): store the decorated function under the flow name
        def decorator(func):
            fake.functions[kwargs['name']] = func
            return func

        return decorator

    fake.append_flow.side_effect = register
    # The file does `from pyspark import pipelines as dp`, so it picks up this attribute.
    # raising=False allows setting it even if the real module was never imported.
    monkeypatch.setattr(pyspark, 'pipelines', fake, raising=False)
    return fake


# This fixture uses fake_dp, so `dp` is already replaced when the file runs
@pytest.fixture
def pipeline(fake_dp):
    """Run the pipeline file from top to bottom and return it as a module."""
    spec = importlib.util.spec_from_file_location('create_quarantined_table', PIPELINE_FILE)
    module = importlib.util.module_from_spec(spec)
    # Databricks provides a global `spark` to pipeline files, so the test must provide one too
    module.spark = MagicMock()
    module.spark.conf.get.return_value = 'test_catalog'
    spec.loader.exec_module(module)
    return module


# scope='module' creates the session once and shares it between all tests in this file
@pytest.fixture(scope='module')
def spark_session():
    """A real Spark session on Databricks serverless compute."""
    # Imported here so that CI, which skips the Spark tests, never tries to connect
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless().getOrCreate()


### ===============================================
### Table and flow declarations
### ===============================================

def test_creates_quarantine_table(pipeline, fake_dp):
    """One streaming table is created in the silver schema of the configured catalog."""
    # The catalog name comes from the pipeline configuration, not from the code
    pipeline.spark.conf.get.assert_called_once_with('CATALOG_NAME')
    fake_dp.create_streaming_table.assert_called_once()

    arguments = fake_dp.create_streaming_table.call_args.kwargs
    assert arguments['name'] == QUARANTINE_TABLE
    # Take the first word of each schema line, which is the column name
    columns = [line.split()[0] for line in arguments['schema'].strip().splitlines()]
    assert columns == ['id', 'title', 'table_name', 'load_date', 'quarantined_at', 'failed_rules', 'failed_record']


def test_registers_one_append_flow_per_table(pipeline, fake_dp):
    """Each Notion table gets its own flow into the quarantine table."""
    # A missing, extra or renamed table makes the two lists differ
    assert fake_dp.append_flow.call_args_list == [
        call(name=f'append_quarantined_{table}', target=QUARANTINE_TABLE) for table in NOTION_TABLES
    ]


# parametrize runs this test once for every table name in NOTION_TABLES
@pytest.mark.parametrize('table', NOTION_TABLES)
def test_each_flow_reads_its_own_check_table(pipeline, fake_dp, monkeypatch, table):
    """A flow reads the check table of its own Notion table and labels the rows with that name."""
    # Fake the Spark functions too, because only the calls matter here
    fake_sf = MagicMock()
    monkeypatch.setattr(pipeline, 'sf', fake_sf)

    fake_dp.functions[f'append_quarantined_{table}']()

    # Guards the `notion_table_name=notion_table_name` default argument in the loop.
    # Without it, every flow would read the last table in the list.
    pipeline.spark.readStream.table.assert_called_once_with(f'{table}_check_expectations')
    pipeline.spark.readStream.table.return_value.filter.assert_called_once_with('is_quarantined = true')
    # sf.lit(...) fills the table_name column
    fake_sf.lit.assert_called_once_with(table)


### ===============================================
### Content of the quarantined rows
### ===============================================

# The `databricks` marker lets CI skip this test with: pytest -m "not databricks"
@pytest.mark.databricks
def test_append_flow_output(pipeline, fake_dp, monkeypatch, spark_session):
    """Only quarantined rows are kept, with the failed rules and the whole record as JSON."""
    loaded = dt.datetime(2026, 1, 15, 12, 0, 0)
    # Same shape as a check table: data columns plus the two quarantine helper columns
    checked_df = spark_session.createDataFrame(
        [
            ('bad', None, None, loaded, ['title_not_null'], True),
            ('good', 'Rent', 10, loaded, [], False),
        ],
        'id STRING, title STRING, amount INT, load_date TIMESTAMP, failed_rules ARRAY<STRING>, is_quarantined BOOLEAN',
    )
    # Make the pipeline's readStream.table() return the in-memory rows
    mock_spark = MagicMock()
    mock_spark.readStream.table.return_value = checked_df
    monkeypatch.setattr(pipeline, 'spark', mock_spark)

    result = fake_dp.functions['append_quarantined_budget']()
    # collect() runs the query and returns the rows to Python
    rows = result.collect()

    # The columns must match the schema of the target table
    assert result.columns == [
        'id',
        'title',
        'table_name',
        'load_date',
        'quarantined_at',
        'failed_rules',
        'failed_record',
    ]
    assert len(rows) == 1
    row = rows[0]
    assert (row['id'], row['title'], row['table_name'], row['load_date']) == ('bad', None, 'budget', loaded)
    assert row['failed_rules'] == ['title_not_null']
    assert row['quarantined_at'] is not None

    # failed_record holds every input column, including the NULL ones, so nothing is lost
    record = json.loads(row['failed_record'])
    assert set(record) == set(checked_df.columns)
    assert record['title'] is None
    assert record['amount'] is None
