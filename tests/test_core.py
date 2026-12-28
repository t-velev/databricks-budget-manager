"""Unit tests for src/core.py.

Tests marked `databricks` run real Spark logic on in-memory data and need a Databricks connection.
The other tests use mocks only and run anywhere, including CI.
"""

import datetime as dt
from unittest.mock import MagicMock, call
import pytest
import src.core as core


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def fake_dp(monkeypatch):
    """Replace `dp` in src.core and keep every function handed to a pipeline decorator."""
    fake = MagicMock()
    fake.functions = {}

    def register(**kwargs):
        # Stands in for @dp.table(...) and @dp.append_flow(...): store the function under its name
        def decorator(func):
            fake.functions[kwargs['name']] = func
            return func

        return decorator

    fake.table.side_effect = register
    fake.append_flow.side_effect = register
    # @dp.expect_all(...) only has to return the function unchanged
    fake.expect_all.return_value = lambda func: func

    # monkeypatch puts the real `dp` back after each test
    monkeypatch.setattr(core, 'dp', fake)
    return fake


# scope='module' creates the session once and shares it between all tests in this file
@pytest.fixture(scope='module')
def spark():
    """A real Spark session on Databricks serverless compute."""
    # Imported here so that CI, which skips the Spark tests, never tries to connect
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless().getOrCreate()


def reading(dataframe):
    """Return a fake Spark session whose readStream.table() hands back the given DataFrame."""
    mock_spark = MagicMock()
    mock_spark.readStream.table.return_value = dataframe
    return mock_spark


### ===============================================
### load_s3_to_bronze
### ===============================================

def test_load_s3_to_bronze_registers_table(fake_dp):
    """One bronze table is declared under the catalog.bronze.table name."""
    mock_spark = MagicMock()

    core.load_s3_to_bronze('test_catalog', 'id STRING', 'account', 's3://bucket', mock_spark)

    fake_dp.table.assert_called_once_with(
        name='test_catalog.bronze.account',
        comment='Raw data ingested from S3 for the account table',
    )
    # Declaring the table must not read anything yet; the pipeline calls the function later
    mock_spark.readStream.format.assert_not_called()


def test_load_s3_to_bronze_reads_csv_with_auto_loader(fake_dp):
    """The table function reads the table's raw folder with Auto Loader and the CSV options."""
    mock_spark = MagicMock()
    reader = mock_spark.readStream.format.return_value
    # .option() and .schema() return the same reader, so the method chain can be inspected
    reader.option.return_value = reader
    reader.schema.return_value = reader

    core.load_s3_to_bronze('test_catalog', 'id STRING', 'account', 's3://bucket', mock_spark)
    # Run the captured function, as the pipeline would
    result = fake_dp.functions['test_catalog.bronze.account']()

    mock_spark.readStream.format.assert_called_once_with('cloudFiles')
    # multiLine and escape protect notes that contain line breaks or double quotes
    assert reader.option.call_args_list == [
        call('cloudFiles.format', 'csv'),
        call('header', 'true'),
        call('multiLine', 'true'),
        call('escape', '"'),
    ]
    reader.schema.assert_called_once_with('id STRING')
    reader.load.assert_called_once_with('s3://bucket/raw/account')
    assert result is reader.load.return_value


### ===============================================
### check_expectations
### ===============================================

def test_check_expectations_registers_temporary_table(fake_dp):
    """The check table is temporary, partitioned by the quarantine flag and has the expectations."""
    expectations = {'id_not_null': 'id IS NOT NULL'}

    core.check_expectations('account', 'test_catalog.bronze.account', expectations, [], MagicMock())

    # Only the declaration is checked here; the Spark tests below check what the function returns
    fake_dp.table.assert_called_once_with(
        name='account_check_expectations',
        temporary=True,
        partition_cols=['is_quarantined'],
    )
    fake_dp.expect_all.assert_called_once_with(expectations)


# The `databricks` marker lets CI skip this test with: pytest -m "not databricks"
@pytest.mark.databricks
def test_check_expectations_flags_failed_rows(fake_dp, spark):
    """Each row lists the rules it failed and is quarantined if there is at least one."""
    expectations = {'title_not_null': 'title IS NOT NULL', 'amount_positive': 'amount > 0'}
    loaded = dt.datetime(2026, 1, 15, 12, 0, 0)
    bronze_df = spark.createDataFrame(
        [
            ('ok', 'Salary', 10, loaded),
            ('no_title', None, 10, loaded),
            ('null_amount', 'Rent', None, loaded),
            ('both', None, -5, loaded),
        ],
        'id STRING, title STRING, amount INT, load_date TIMESTAMP',
    )

    # Pass a timestamp column, as every pipeline file does: Spark Connect rejects an empty list here
    core.check_expectations('account', 'bronze_table', expectations, ['load_date'], reading(bronze_df))
    result = fake_dp.functions['account_check_expectations']()

    # collect() runs the query and returns the rows to Python
    actual = {row['id']: (row['failed_rules'], row['is_quarantined']) for row in result.collect()}
    assert actual == {
        'ok': ([], False),
        'no_title': (['title_not_null'], True),
        # NULL > 0 is neither true nor false in SQL; the function must count it as a failure
        'null_amount': (['amount_positive'], True),
        'both': (['title_not_null', 'amount_positive'], True),
    }


# Needs real Spark, because date_trunc is executed by Spark
@pytest.mark.databricks
def test_check_expectations_truncates_timestamps_and_adds_is_deleted(fake_dp, spark):
    """Listed timestamp columns are cut to whole seconds and every row starts as not deleted."""
    original = dt.datetime(2026, 1, 15, 10, 30, 45, 123456)
    bronze_df = spark.createDataFrame(
        [('1', original, original)],
        'id STRING, load_date TIMESTAMP, untouched TIMESTAMP',
    )

    # Only load_date is listed, so the other timestamp must keep its microseconds
    core.check_expectations(
        'account', 'bronze_table', {'id_not_null': 'id IS NOT NULL'}, ['load_date'], reading(bronze_df)
    )
    row = fake_dp.functions['account_check_expectations']().collect()[0]

    assert row['load_date'] == original.replace(microsecond=0)
    assert row['untouched'] == original
    assert row['is_deleted'] is False


### ===============================================
### append_alive_and_deleted_records
### ===============================================

def test_append_flows_are_registered_on_silver_table(fake_dp):
    """One streaming table is created and fed by exactly two append flows."""
    core.append_alive_and_deleted_records('silver_table', 'id STRING', 'account', 'deleted_table', MagicMock())

    # The target table must be declared once, and both flows must point to it
    fake_dp.create_streaming_table.assert_called_once_with(name='silver_table', schema='id STRING')
    assert fake_dp.append_flow.call_args_list == [
        call(name='append_healthy_alive_account', target='silver_table'),
        call(name='append_deleted_account', target='silver_table'),
    ]


def test_healthy_flow_reads_check_table(fake_dp):
    """The healthy flow takes non-quarantined rows and drops the two helper columns."""
    mock_spark = MagicMock()

    core.append_alive_and_deleted_records('silver_table', 'id STRING', 'account', 'deleted_table', mock_spark)
    fake_dp.functions['append_healthy_alive_account']()

    mock_spark.readStream.table.assert_called_once_with('account_check_expectations')
    # Follow the mocked chain: table(...).filter(...).drop(...)
    table = mock_spark.readStream.table.return_value
    table.filter.assert_called_once_with('is_quarantined = false')
    table.filter.return_value.drop.assert_called_once_with('failed_rules', 'is_quarantined')


# Needs real Spark to run the left semi join
@pytest.mark.databricks
def test_deleted_flow_forwards_only_valid_deletes(fake_dp, spark):
    """A delete becomes a silver row only if the id has a healthy version that is not newer than it."""
    t1, t2, t3 = (dt.datetime(2026, 1, day, 12, 0, 0) for day in (1, 2, 3))

    # Content of the check table: (id, load_date, is_quarantined)
    checked_df = spark.createDataFrame(
        [
            ('deleted_later', t1, False),
            ('same_time', t2, False),
            ('revived_after', t3, False),
            ('only_quarantined', t1, True),
            ('other_table', t1, False),
            ('two_versions', t1, False),
            ('two_versions', t3, False),
        ],
        'id STRING, load_date TIMESTAMP, is_quarantined BOOLEAN',
    )
    # Delete events: (id, table_name, load_date)
    deleted_df = spark.createDataFrame(
        [
            ('deleted_later', 'account', t2.replace(microsecond=999999)),
            ('same_time', 'account', t2),
            ('revived_after', 'account', t2),
            ('only_quarantined', 'account', t2),
            ('other_table', 'category', t2),
            ('two_versions', 'account', t2),
            ('never_loaded', 'account', t2),
        ],
        'id STRING, table_name STRING, load_date TIMESTAMP',
    )
    # The flow reads the check table with dp.read and the delete events with spark.readStream
    fake_dp.read.return_value = checked_df
    mock_spark = reading(deleted_df)

    core.append_alive_and_deleted_records('silver_table', 'id STRING', 'account', 'deleted_table', mock_spark)
    result = fake_dp.functions['append_deleted_account']()

    fake_dp.read.assert_called_once_with('account_check_expectations')
    mock_spark.readStream.table.assert_called_once_with('deleted_table')
    assert result.columns == ['id', 'last_edited_time', 'is_deleted', 'load_date']

    rows = result.collect()
    # sorted() also shows duplicates: two_versions must appear only once
    assert sorted(row['id'] for row in rows) == ['deleted_later', 'same_time', 'two_versions']
    for row in rows:
        # Both timestamps come from the delete event, cut to whole seconds
        assert row['last_edited_time'] == row['load_date'] == t2
        assert row['is_deleted'] is True


### ===============================================
### with_effective_dates
### ===============================================

# Needs real Spark to run the window function
@pytest.mark.databricks
def test_with_effective_dates(fake_dp, spark):
    """The first version of each id starts in 1990 and an open version ends in 9999."""
    # Midday values keep the calendar date the same across time zones
    jan, feb, mar, apr = (dt.datetime(2026, month, 10, 12, 0, 0) for month in (1, 2, 3, 4))
    fake_dp.read.return_value = spark.createDataFrame(
        [
            ('changed', mar, None),  # second version, still open (deliberately listed first)
            ('changed', jan, mar),  # first version
            ('deleted', feb, apr),  # single version, already closed
        ],
        'id STRING, __START_AT TIMESTAMP, __END_AT TIMESTAMP',
    )

    result = core.with_effective_dates('test_catalog', 'dim_account')

    fake_dp.read.assert_called_once_with('test_catalog.gold.dim_account')
    # The helper column used for numbering the versions must not leak out
    assert '_version_rn' not in result.columns

    actual = sorted((row['id'], row['scd2_valid_from'], row['scd2_valid_to']) for row in result.collect())
    assert actual == [
        ('changed', dt.date(1990, 1, 1), mar.date()),
        ('changed', mar.date(), dt.date(9999, 12, 31)),
        ('deleted', dt.date(1990, 1, 1), apr.date()),
    ]
