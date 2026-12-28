"""Unit tests for pipelines/fact_transaction.py.

Tests marked `databricks` run real Spark logic on in-memory data and need a Databricks connection.
The other tests use mocks only and run anywhere, including CI.
"""

import datetime as dt
import importlib.util
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock
import pyspark
import pytest
import src.core as core

PIPELINE_FILE = Path(__file__).resolve().parents[1] / 'pipelines' / 'fact_transaction.py'
# Keep the real functions: the fixtures below replace them, but the Spark tests need them
REAL_CHECK_EXPECTATIONS = core.check_expectations
REAL_WITH_EFFECTIVE_DATES = core.with_effective_dates

BRONZE_COLUMNS = [
    ('id', 'STRING'),
    ('title', 'STRING'),
    ('type', 'STRING'),
    ('date', 'DATE'),
    ('amount', 'DECIMAL(18, 2)'),
    ('status', 'STRING'),
    ('note', 'STRING'),
    ('year_id', 'STRING'),
    ('month_id', 'STRING'),
    ('subcategory_id', 'STRING'),
    ('is_template', 'BOOLEAN'),
    ('created_time', 'TIMESTAMP'),
    ('last_edited_time', 'TIMESTAMP'),
    ('load_date', 'TIMESTAMP'),
]


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def fake_dp(monkeypatch):
    """Replace pyspark.pipelines, which the file uses to declare the view, gold table and CDC flow."""
    fake = MagicMock()
    # @dp.temporary_view(...) only has to return the function, so the test can call it later
    fake.temporary_view.return_value = lambda func: func
    # raising=False allows setting the attribute even if the real module was never imported
    monkeypatch.setattr(pyspark, 'pipelines', fake, raising=False)
    return fake


# Each shared function is tested in test_core.py, so here only the arguments matter
@pytest.fixture
def fake_core(monkeypatch):
    """Replace the four src.core functions to record what the file passes to them."""
    fake = MagicMock()
    names = ('load_s3_to_bronze', 'check_expectations', 'append_alive_and_deleted_records', 'with_effective_dates')
    for name in names:
        # The file's `from src.core import ...` will pick up these replacements
        monkeypatch.setattr(core, name, getattr(fake, name))
    return fake


# Naming fake_dp and fake_core here guarantees both replacements happen before the file runs
@pytest.fixture
def pipeline(fake_dp, fake_core):
    """Run the pipeline file from top to bottom and return it as a module."""
    spec = importlib.util.spec_from_file_location('fact_transaction', PIPELINE_FILE)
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
    # maxsplit=1 keeps a type such as DECIMAL(18, 2) in one piece
    return [tuple(line.strip().rstrip(',').split(maxsplit=1)) for line in schema.strip().splitlines()]


### ===============================================
### Bronze layer
### ===============================================

def test_bronze_load(pipeline, fake_core):
    """The transaction files are loaded from S3 with the expected columns and types."""
    fake_core.load_s3_to_bronze.assert_called_once()
    # .args holds the positional arguments of the recorded call
    catalog, schema, table_name, s3_bucket_path, spark = fake_core.load_s3_to_bronze.call_args.args

    assert (catalog, table_name, s3_bucket_path) == ('test_catalog', 'transaction', 's3://test-bucket')
    assert columns(schema) == BRONZE_COLUMNS
    assert spark is pipeline.spark


### ===============================================
### Silver layer
### ===============================================

def test_silver_checks_are_applied_to_bronze(pipeline, fake_core):
    """The bronze table is checked and all three timestamp columns are standardized."""
    fake_core.check_expectations.assert_called_once()
    table_name, bronze_table, expectations, timestamp_cols, spark = fake_core.check_expectations.call_args.args

    assert (table_name, bronze_table) == ('transaction', 'test_catalog.bronze.transaction')
    assert timestamp_cols == ['created_time', 'last_edited_time', 'load_date']
    # The rules themselves are tested with real Spark further down
    assert len(expectations) == 12
    assert spark is pipeline.spark


def test_silver_table_receives_alive_and_deleted_records(pipeline, fake_core):
    """The silver table is the bronze columns plus is_deleted, fed with the delete events."""
    fake_core.append_alive_and_deleted_records.assert_called_once()
    silver_table, schema, table_name, deleted_table, spark = fake_core.append_alive_and_deleted_records.call_args.args

    assert silver_table == 'test_catalog.silver.transaction'
    assert table_name == 'transaction'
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
        'title': 'Lunch',
        'type': 'Разход',
        'date': dt.date(2026, 1, 15),
        'amount': Decimal('12.50'),
        'status': 'Done',
        'note': 'With colleagues',
        'year_id': 'y1',
        'month_id': 'm1',
        'subcategory_id': 's1',
        'is_template': False,
        'created_time': loaded,
        'last_edited_time': loaded,
        'load_date': loaded,
    }
    # All five types must pass, so a typo in the rule cannot go unnoticed
    types = ['Приход', 'Разход', 'Трансфер вход', 'Трансфер изход', 'Баланс']
    # Each case: (the change made to the valid row, the rules that must fail)
    cases = {kind: ({'type': kind}, []) for kind in types}
    cases |= {
        # No rule covers these columns, so a transaction without a note or relations is accepted
        'no_optional_values': ({'note': None, 'year_id': None, 'month_id': None, 'subcategory_id': None}, []),
        'no_id': ({'id': None}, ['id_not_null']),
        'no_title': ({'title': None}, ['title_not_null']),
        # NULL fails both type rules
        'no_type': ({'type': None}, ['type_not_null', 'type_is_valid']),
        'unknown_type': ({'type': 'Transfer'}, ['type_is_valid']),
        'no_date': ({'date': None}, ['date_not_null']),
        'no_amount': ({'amount': None}, ['amount_not_null']),
        'no_status': ({'status': None}, ['status_not_null']),
        # NULL fails both rules: it is missing, and it is not IN (true, false)
        'no_is_template': ({'is_template': None}, ['is_template_not_null', 'is_template_is_boolean']),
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

def test_staging_view_is_declared(pipeline, fake_dp):
    """The dimension key lookup is declared as a temporary view."""
    # The CDC flow reads this view by name, so the name matters
    fake_dp.temporary_view.assert_called_once_with(
        name='transaction_gold_staging',
        comment='Incremental dimension key lookup for transaction.',
    )


# Needs real Spark, because the joins and date comparisons are executed by Spark
@pytest.mark.databricks
def test_point_in_time_joins(pipeline, fake_dp, monkeypatch, spark_session):
    """Each transaction gets the dimension versions that were valid on its date, or -1."""
    start = dt.datetime(2025, 1, 10, 12, 0, 0)
    closed = dt.datetime(2025, 3, 1, 12, 0, 0)
    moved = dt.datetime(2025, 6, 15, 12, 0, 0)
    renamed = dt.datetime(2025, 9, 1, 12, 0, 0)
    validity = '__START_AT TIMESTAMP, __END_AT TIMESTAMP'
    # Raw SCD2 rows, shaped like the gold dimensions: (id, surrogate key, ..., __START_AT, __END_AT)
    dimensions = {
        'dim_subcategory': spark_session.createDataFrame(
            [
                # On 2025-06-15 s1 moved from category c1 and account a1 to c2 and a2
                ('s1', 11, 'c1', 'a1', start, moved),
                ('s1', 12, 'c2', 'a2', moved, None),
                # s_deleted was closed and never came back
                ('s_deleted', 13, 'c1', 'a1', start, closed),
                ('s_no_account', 14, 'c1', None, start, None),
            ],
            f'id STRING, subcategory_dk BIGINT, category_id STRING, account_id STRING, {validity}',
        ),
        'dim_category': spark_session.createDataFrame(
            [('c1', 21, start, None), ('c2', 22, start, None)],
            f'id STRING, category_dk BIGINT, {validity}',
        ),
        'dim_year': spark_session.createDataFrame([('y1', 31, start, None)], f'id STRING, year_dk BIGINT, {validity}'),
        'dim_month': spark_session.createDataFrame(
            [('m1', 41, start, None)], f'id STRING, month_dk BIGINT, {validity}'
        ),
        # Account a2 has its own second version from 2025-09-01
        'dim_account': spark_session.createDataFrame(
            [('a1', 51, start, None), ('a2', 52, start, renamed), ('a2', 53, renamed, None)],
            f'id STRING, account_dk BIGINT, {validity}',
        ),
    }

    # Each case: (date, subcategory_id, year_id, month_id, expected year, month, category, subcategory, account keys)
    cases = {
        'before_move': (dt.date(2025, 5, 31), 's1', 'y1', 'm1', (31, 41, 21, 11, 51)),
        # valid_from is inclusive and valid_to is exclusive
        'day_of_move': (dt.date(2025, 6, 15), 's1', 'y1', 'm1', (31, 41, 22, 12, 52)),
        'after_account_change': (dt.date(2025, 9, 30), 's1', 'y1', 'm1', (31, 41, 22, 12, 53)),
        # The first version of a dimension row also covers earlier dates
        'before_first_load': (dt.date(2024, 12, 31), 's1', 'y1', 'm1', (31, 41, 21, 11, 51)),
        'closed_subcategory': (dt.date(2025, 4, 30), 's_deleted', 'y1', 'm1', (31, 41, -1, -1, -1)),
        'no_account': (dt.date(2025, 5, 31), 's_no_account', 'y1', 'm1', (31, 41, 21, 14, -1)),
        'no_relations': (dt.date(2025, 5, 31), None, None, None, (-1, -1, -1, -1, -1)),
        'unknown_ids': (dt.date(2025, 5, 31), 'x', 'x', 'x', (-1, -1, -1, -1, -1)),
    }
    amount = Decimal('12.50')
    rows = [
        (
            case,
            'Lunch',
            'Разход',
            date,
            amount,
            'Done',
            None,
            year_id,
            month_id,
            sub_id,
            False,
            start,
            start,
            start,
            # Only this case is a delete event
            case == 'unknown_ids',
        )
        for case, (date, sub_id, year_id, month_id, _) in cases.items()
    ]
    silver_df = spark_session.createDataFrame(
        rows,
        ', '.join(f'{name} {kind}' for name, kind in BRONZE_COLUMNS) + ', is_deleted BOOLEAN',
    )

    # The view reads silver with dp.read_stream; with_effective_dates reads each dimension with dp.read
    fake_dp.read_stream.return_value = silver_df
    core_dp = MagicMock()
    core_dp.read.side_effect = lambda full_name: dimensions[full_name.removeprefix('test_catalog.gold.')]
    monkeypatch.setattr(core, 'dp', core_dp)
    # Use the real with_effective_dates, so the whole lookup is tested together
    monkeypatch.setattr(pipeline, 'with_effective_dates', REAL_WITH_EFFECTIVE_DATES)

    result = pipeline.transaction_gold_staging()
    collected = result.collect()

    fake_dp.read_stream.assert_called_once_with('test_catalog.silver.transaction')
    # A join that matched two versions would duplicate a transaction
    assert sorted(row['id'] for row in collected) == sorted(cases)
    keys = ('year_dk', 'month_dk', 'category_dk', 'subcategory_dk', 'account_dk')
    assert {row['id']: tuple(row[key] for key in keys) for row in collected} == {
        case: values[-1] for case, values in cases.items()
    }
    # The amount passes through unchanged, and so does the delete flag that the CDC flow needs
    assert {row['amount'] for row in collected} == {amount}
    assert [row['id'] for row in collected if row['is_deleted']] == ['unknown_ids']
    # The view must deliver the gold columns, plus is_deleted
    gold_schema = fake_dp.create_streaming_table.call_args.kwargs['schema']
    assert result.columns == [name for name, _ in columns(gold_schema)] + ['is_deleted']


def test_gold_table(pipeline, fake_dp):
    """The fact table stores dimension keys instead of the Notion ids."""
    fake_dp.create_streaming_table.assert_called_once()
    arguments = fake_dp.create_streaming_table.call_args.kwargs

    assert arguments['name'] == 'test_catalog.gold.fact_transaction'
    assert columns(arguments['schema']) == [
        ('id', 'STRING'),
        ('title', 'STRING'),
        ('type', 'STRING'),
        ('date', 'DATE'),
        ('amount', 'DECIMAL(18, 2)'),
        ('status', 'STRING'),
        ('note', 'STRING'),
        ('year_dk', 'BIGINT'),
        ('month_dk', 'BIGINT'),
        ('category_dk', 'BIGINT'),
        ('subcategory_dk', 'BIGINT'),
        ('account_dk', 'BIGINT'),
        ('is_template', 'BOOLEAN'),
        ('created_time', 'TIMESTAMP'),
        ('last_edited_time', 'TIMESTAMP'),
        ('load_date', 'TIMESTAMP'),
    ]


def test_gold_cdc_flow(pipeline, fake_dp):
    """Changes are applied to the fact as SCD type 1: the latest load wins."""
    # CDC itself runs only inside a Databricks pipeline, so the test checks its settings
    fake_dp.create_auto_cdc_flow.assert_called_once_with(
        target='test_catalog.gold.fact_transaction',
        source='transaction_gold_staging',
        keys=['id'],
        sequence_by='load_date',
        apply_as_deletes='is_deleted = true',
        except_column_list=['is_deleted'],
        stored_as_scd_type='1',
    )
