"""Unit tests for src/ntn_utils.py.

Tests marked `databricks` run real Spark logic on in-memory data and need a Databricks connection.
The other tests use mocks only and run anywhere, including CI.
"""

import datetime as dt
import sys
from unittest.mock import MagicMock, call
import pandas as pd
import pytest
import requests
from pyspark.errors import PySparkException

# src.ntn_utils imports dbutils, which needs a Databricks login at import time. CI has none,
# so a fake module stands in during the import and is removed right after it.
RUNTIME = 'databricks.sdk.runtime'
previous_runtime = sys.modules.get(RUNTIME)
sys.modules[RUNTIME] = MagicMock()
import src.ntn_utils as ntn_utils  # noqa: E402

if previous_runtime is None:
    del sys.modules[RUNTIME]
else:
    sys.modules[RUNTIME] = previous_runtime

LAST_LOAD = dt.datetime(2026, 1, 10, 8, 0, tzinfo=dt.timezone.utc)
HEADERS = {'Authorization': 'Bearer test-key', 'Content-type': 'application/json', 'Notion-Version': '2022-06-28'}
TRANSACTION_FILTER = {
    'and': [
        {'property': 'Template', 'checkbox': {'does_not_equal': True}},
        {'property': 'Статус', 'select': {'does_not_equal': 'Предстои'}},
    ]
}
DATE_FILTER = {'timestamp': 'last_edited_time', 'last_edited_time': {'on_or_after': LAST_LOAD.isoformat(sep='T', timespec='minutes')}}


### ===============================================
### Helpers and fixtures
### ===============================================

def reply(payload=None, status=200):
    """Build a fake HTTP response. A status of 400 or more makes raise_for_status() fail."""
    response = MagicMock(status_code=status)
    response.json.return_value = payload
    if status >= 400:
        response.raise_for_status.side_effect = requests.exceptions.HTTPError(str(status))
    return response


def page(results, next_cursor=None):
    """Build a successful reply shaped like one page of a Notion database query."""
    return reply({'results': results, 'has_more': next_cursor is not None, 'next_cursor': next_cursor})


def frame(*ids):
    """Build a one-column DataFrame of ids, as the deleted and revived checks return."""
    return pd.DataFrame({'id': list(ids)}, dtype='object')


class FakeSparkError(PySparkException):
    """A PySparkException with a chosen error class, without needing a Spark session."""

    def __init__(self, error_class):
        self.error_class = error_class

    def getCondition(self):
        return self.error_class

    def __str__(self):
        return self.error_class


class SparkWithTempViews:
    """Stands in for `spark` and redirects Unity Catalog table names to temporary views."""

    def __init__(self, spark, tables):
        self.spark = spark
        self.views = {}
        for full_name, dataframe in tables.items():
            view_name = full_name.replace('.', '_')
            dataframe.createOrReplaceTempView(view_name)
            self.views[full_name] = view_name
        # A table "exists" only if the test provided it
        self.catalog = MagicMock()
        self.catalog.tableExists.side_effect = lambda name: name in self.views

    def createDataFrame(self, data):
        return self.spark.createDataFrame(data)

    def sql(self, query):
        for full_name, view_name in self.views.items():
            query = query.replace(full_name, view_name)
        return self.spark.sql(query)


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def notion(monkeypatch):
    """Replace the secret lookup, the HTTP calls and sleep, so no test reaches Notion or waits."""
    fake = MagicMock()
    fake.dbutils.secrets.get.return_value = 'test-key'
    monkeypatch.setattr(ntn_utils, 'dbutils', fake.dbutils)
    monkeypatch.setattr(ntn_utils.requests, 'post', fake.post)
    monkeypatch.setattr(ntn_utils.requests, 'get', fake.get)
    monkeypatch.setattr(ntn_utils.time, 'sleep', fake.sleep)
    return fake


# scope='module' creates the session once and shares it between all tests in this file
@pytest.fixture(scope='module')
def spark_session():
    """A real Spark session on Databricks serverless compute."""
    # Imported here so that CI, which skips the Spark tests, never tries to connect
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless().getOrCreate()


# Used by the run_full_extraction_pipeline tests, so they check only how the steps are combined
@pytest.fixture
def steps(monkeypatch):
    """Replace every function the pipeline calls. The defaults describe a quiet incremental load."""
    fake = MagicMock()
    for name in (
        'get_last_load_date',
        'get_data',
        'get_ntn_deleted_and_revived_ids',
        'extract_revived_from_notion',
        'load_to_volume',
    ):
        monkeypatch.setattr(ntn_utils, name, getattr(fake, name))
    fake.get_last_load_date.return_value = (LAST_LOAD, None)
    # get_data is called twice: first for new rows, then for the ids of all rows
    fake.get_data.side_effect = [[{'id': 'new'}], [{'id': 'new'}, {'id': 'old'}]]
    fake.get_ntn_deleted_and_revived_ids.return_value = (frame(), frame())
    return fake


def map_all(item, load_date):
    """A small stand-in for the map_all_data functions of the raw_* files."""
    edited = '2026-01-09T08:00:00.000Z'
    return {'id': item['id'], 'created_time': edited, 'last_edited_time': edited, 'load_date': load_date}


def map_ids(item, load_date):
    """A small stand-in for the map_filtered_data functions of the raw_* files."""
    return {'id': item['id'], 'source_name': 'account', 'load_date': load_date}


def run_pipeline(job_start_time='20260115103000'):
    """Call run_full_extraction_pipeline for the account table."""
    ntn_utils.run_full_extraction_pipeline(
        'spark',
        'account',
        'account-db',
        'subcategory-db',
        'transaction-db',
        'test_catalog',
        job_start_time,
        'test_catalog.bronze.account',
        map_all,
        map_ids,
        ['Name', 'Archive'],
        ['Name'],
    )


def written_files(steps):
    """Return {file path: DataFrame} for everything the pipeline sent to the volume."""
    return {c.kwargs['file_path']: c.kwargs['df'] for c in steps.load_to_volume.call_args_list}


### ===============================================
### get_data
### ===============================================

def test_get_data_single_page(notion):
    """One request is sent with the secret key, and its results are returned."""
    notion.post.return_value = page([{'id': '1'}])

    result = ntn_utils.get_data('db', 'sub-db', 'tx-db', None, [])

    assert result == [{'id': '1'}]
    notion.dbutils.secrets.get.assert_called_once_with(scope='my_secrets', key='notion_api_key')
    # Without a date or a special table, the payload has no filter
    notion.post.assert_called_once_with(
        'https://api.notion.com/v1/databases/db/query', json={'page_size': 100}, headers=HEADERS, timeout=90
    )


def test_get_data_requests_only_chosen_columns(notion):
    """Each column in filter_cols is added to the URL."""
    notion.post.return_value = page([])

    ntn_utils.get_data('db', 'sub-db', 'tx-db', None, ['Name', 'Archive'])

    # The first positional argument of requests.post is the URL
    url = notion.post.call_args.args[0]
    assert url == ('https://api.notion.com/v1/databases/db/query?filter_properties[]=Name&filter_properties[]=Archive')


def test_get_data_follows_pagination(notion):
    """The cursor of each page is sent with the next request until there are no more pages."""
    # side_effect with a list returns one item per call, in order
    notion.post.side_effect = [page([{'id': '1'}], next_cursor='abc'), page([{'id': '2'}])]

    result = ntn_utils.get_data('db', 'sub-db', 'tx-db', None, [])

    assert result == [{'id': '1'}, {'id': '2'}]
    payloads = [c.kwargs['json'] for c in notion.post.call_args_list]
    assert payloads == [{'page_size': 100}, {'page_size': 100, 'start_cursor': 'abc'}]
    # A short pause after each page keeps within Notion's rate limit
    assert notion.sleep.call_args_list == [call(0.5), call(0.5)]


def test_get_data_uses_small_pages_for_subcategory(notion):
    """The heavy subcategory database is read 25 rows at a time."""
    notion.post.return_value = page([])

    # The database id and the subcategory id are the same here
    ntn_utils.get_data('sub-db', 'sub-db', 'tx-db', None, [])

    assert notion.post.call_args.kwargs['json'] == {'page_size': 25}


# parametrize runs the test once per tuple: (database id, last load date, expected filters)
@pytest.mark.parametrize(
    'db_id, last_load_date, filters',
    [
        ('db', LAST_LOAD, [DATE_FILTER]),
        ('tx-db', None, [TRANSACTION_FILTER]),
        ('tx-db', LAST_LOAD, [DATE_FILTER, TRANSACTION_FILTER]),
    ],
    ids=['incremental', 'transaction', 'incremental_transaction'],
)
def test_get_data_filters(notion, db_id, last_load_date, filters):
    """The date filter and the transaction filter are combined with 'and'."""
    notion.post.return_value = page([])

    ntn_utils.get_data(db_id, 'sub-db', 'tx-db', last_load_date, [])

    assert notion.post.call_args.kwargs['json']['filter'] == {'and': filters}


# Each value is one temporary failure that must be retried
@pytest.mark.parametrize(
    'failure',
    [reply(status=429), reply(status=502), reply(status=503), reply(status=504), requests.exceptions.ConnectionError('offline')],
    ids=['rate_limit', 'bad_gateway', 'service_unavailable', 'gateway_timeout', 'network_error'],
)
def test_get_data_retries_temporary_failures(notion, failure):
    """After a temporary failure the request is repeated, 20 seconds later."""
    notion.post.side_effect = [failure, page([{'id': '1'}])]

    assert ntn_utils.get_data('db', 'sub-db', 'tx-db', None, []) == [{'id': '1'}]
    assert notion.post.call_count == 2
    # First the retry wait, then the normal pause after the successful page
    assert notion.sleep.call_args_list == [call(20), call(0.5)]


# The same failures, this time never recovering
@pytest.mark.parametrize(
    'failure, error',
    [
        (reply(status=429), requests.exceptions.HTTPError),
        (reply(status=502), requests.exceptions.HTTPError),
        (reply(status=503), requests.exceptions.HTTPError),
        (reply(status=504), requests.exceptions.HTTPError),
        (requests.exceptions.ConnectionError('offline'), requests.exceptions.ConnectionError),
    ],
    ids=['rate_limit', 'bad_gateway', 'service_unavailable', 'gateway_timeout', 'network_error'],
)
def test_get_data_gives_up_after_three_attempts(notion, failure, error):
    """The third failure in a row is raised, so the job fails instead of loading partial data."""
    notion.post.side_effect = [failure] * 3

    with pytest.raises(error):
        ntn_utils.get_data('db', 'sub-db', 'tx-db', None, [])

    assert notion.post.call_count == 3
    # There is no wait after the last attempt
    assert notion.sleep.call_args_list == [call(20), call(20)]


# Every status other than 429, 502, 503, 504 counts as fatal
@pytest.mark.parametrize('status', [400, 401])
def test_get_data_does_not_retry_other_errors(notion, status):
    """Other HTTP errors are raised at once."""
    notion.post.return_value = reply(status=status)

    with pytest.raises(requests.exceptions.HTTPError):
        ntn_utils.get_data('db', 'sub-db', 'tx-db', None, [])

    notion.post.assert_called_once()
    notion.sleep.assert_not_called()


### ===============================================
### get_last_load_date
### ===============================================

# The second case is an empty table (max is NULL), the third returns no rows at all
@pytest.mark.parametrize(
    'rows, expected',
    [([[LAST_LOAD]], LAST_LOAD), ([[None]], None), ([], None)],
    ids=['has_data', 'empty_table', 'no_rows'],
)
def test_get_last_load_date(rows, expected):
    """The newest load_date of the bronze table is returned, with no error."""
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = rows

    assert ntn_utils.get_last_load_date('cat.bronze.account', spark) == (expected, None)
    spark.sql.assert_called_once_with('select max(load_date) from cat.bronze.account')


def test_get_last_load_date_missing_table():
    """A missing table means an initial load, and the error is handed back to the caller."""
    error = FakeSparkError('TABLE_OR_VIEW_NOT_FOUND')
    spark = MagicMock()
    spark.sql.side_effect = error

    assert ntn_utils.get_last_load_date('cat.bronze.account', spark) == (None, error)


# Any other problem must stop the job, otherwise it would reload everything by mistake
@pytest.mark.parametrize(
    'error', [FakeSparkError('PERMISSION_DENIED'), RuntimeError('boom')], ids=['spark_error', 'other_error']
)
def test_get_last_load_date_raises_other_errors(error):
    """Errors other than a missing table are raised."""
    spark = MagicMock()
    spark.sql.side_effect = error

    with pytest.raises(type(error)):
        ntn_utils.get_last_load_date('cat.bronze.account', spark)


# The `databricks` marker lets CI skip this test with: pytest -m "not databricks"
@pytest.mark.databricks
def test_get_last_load_date_recognizes_real_missing_table_error(spark_session):
    """Databricks reports a missing table with the error class the function looks for."""
    # This only reads: the table does not exist and nothing is created
    last_load_date, error = ntn_utils.get_last_load_date('table_that_does_not_exist_for_tests', spark_session)

    assert last_load_date is None
    assert error.getCondition() == 'TABLE_OR_VIEW_NOT_FOUND'


### ===============================================
### load_to_volume
### ===============================================

# The second path has a leading slash, which must not replace the /Volumes/... root
@pytest.mark.parametrize('file_path', ['raw/account/file.csv', '/raw/account/file.csv'])
def test_load_to_volume_writes_csv(monkeypatch, file_path):
    """The folder is created and the DataFrame is written without its index."""
    makedirs = MagicMock()
    # Nothing is really created: there is no /Volumes folder outside Databricks
    monkeypatch.setattr(ntn_utils.os, 'makedirs', makedirs)
    df = MagicMock(empty=False)

    ntn_utils.load_to_volume(df, 'cat', 'bronze', 'volume', file_path)

    makedirs.assert_called_once_with('/Volumes/cat/bronze/volume/raw/account', exist_ok=True)
    df.to_csv.assert_called_once_with('/Volumes/cat/bronze/volume/raw/account/file.csv', index=False)


def test_load_to_volume_skips_empty_data(monkeypatch):
    """An empty DataFrame creates no folder and no file."""
    makedirs = MagicMock()
    monkeypatch.setattr(ntn_utils.os, 'makedirs', makedirs)
    df = MagicMock(empty=True)

    ntn_utils.load_to_volume(df, 'cat', 'bronze', 'volume', 'file.csv')

    makedirs.assert_not_called()
    df.to_csv.assert_not_called()


# One case fails while creating the folder, the other while writing the file
@pytest.mark.parametrize('failing_step', ['makedirs', 'to_csv'])
def test_load_to_volume_raises_errors(monkeypatch, failing_step):
    """A failed write stops the job instead of being ignored."""
    makedirs = MagicMock()
    monkeypatch.setattr(ntn_utils.os, 'makedirs', makedirs)
    df = MagicMock(empty=False)
    mocks = {'makedirs': makedirs, 'to_csv': df.to_csv}
    mocks[failing_step].side_effect = OSError('disk problem')

    with pytest.raises(OSError, match='disk problem'):
        ntn_utils.load_to_volume(df, 'cat', 'bronze', 'volume', 'file.csv')


### ===============================================
### get_ntn_deleted_and_revived_ids
### ===============================================

def test_deleted_and_revived_without_bronze_table():
    """Before the first load there is nothing to compare, so both results are empty."""
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False

    deleted, revived = ntn_utils.get_ntn_deleted_and_revived_ids(spark, 'cat', 'account', frame())

    # The id column must exist even when there are no rows
    assert list(deleted.columns) == list(revived.columns) == ['id']
    assert deleted.empty and revived.empty
    spark.sql.assert_not_called()


def test_deleted_and_revived_splits_query_result():
    """The single query result is split into two DataFrames by record_type."""
    spark = MagicMock()
    spark.sql.return_value.toPandas.return_value = pd.DataFrame(
        {'id': ['a', 'b', 'c'], 'record_type': ['deleted', 'revived', 'deleted']}
    )
    current = pd.DataFrame({'id': ['b'], 'source_name': ['account'], 'title': ['Cash']})

    deleted, revived = ntn_utils.get_ntn_deleted_and_revived_ids(spark, 'cat', 'account', current)

    assert deleted.to_dict('list') == {'id': ['a', 'c']}
    assert revived.to_dict('list') == {'id': ['b']}
    # Only the two columns the query needs are sent to Spark
    assert list(spark.createDataFrame.call_args.args[0].columns) == ['id', 'source_name']


# A failing query must not look like "nothing was deleted"
@pytest.mark.parametrize(
    'error', [FakeSparkError('PERMISSION_DENIED'), RuntimeError('boom')], ids=['spark_error', 'other_error']
)
def test_deleted_and_revived_raises_query_errors(error):
    """Query errors are raised."""
    spark = MagicMock()
    spark.sql.side_effect = error
    current = pd.DataFrame({'id': ['a'], 'source_name': ['account']})

    with pytest.raises(type(error)):
        ntn_utils.get_ntn_deleted_and_revived_ids(spark, 'cat', 'account', current)


# Needs real Spark, because it tests the logic of the SQL query
@pytest.mark.databricks
def test_deleted_and_revived_query(spark_session):
    """Every combination of loaded, flagged and present ids is classified correctly."""
    t1, t2, t3 = (dt.datetime(2026, 1, day, 12, 0, 0) for day in (1, 2, 3))
    bronze = spark_session.createDataFrame(
        [
            ('active', t1),
            ('gone', t1),
            ('still_gone', t1),
            ('back', t1),
            ('same_time', t2),
            ('reloaded_then_gone', t1),
            ('reloaded_then_gone', t3),
            ('reloaded_and_present', t1),
            ('reloaded_and_present', t3),
            ('flag_of_other_table', t1),
        ],
        'id STRING, load_date TIMESTAMP',
    )
    # Earlier delete events: (id, table_name, load_date)
    flags = spark_session.createDataFrame(
        [
            ('still_gone', 'account', t2),
            ('back', 'account', t2),
            ('same_time', 'account', t2),
            ('reloaded_then_gone', 'account', t2),
            ('reloaded_and_present', 'account', t2),
            ('flag_of_other_table', 'category', t2),
        ],
        'id STRING, table_name STRING, load_date TIMESTAMP',
    )
    # The ids that exist in Notion right now
    present = ['active', 'back', 'same_time', 'reloaded_and_present', 'never_loaded']
    # 'gone' is also listed under another table's name, which must not count as present
    current = pd.DataFrame(
        {'id': present + ['gone'], 'source_name': ['account'] * len(present) + ['category']},
    )
    spark = SparkWithTempViews(
        spark_session, {'test_catalog.bronze.account': bronze, 'test_catalog.bronze.notion_deleted': flags}
    )

    deleted, revived = ntn_utils.get_ntn_deleted_and_revived_ids(spark, 'test_catalog', 'account', current)

    # sorted() would also show duplicate ids
    assert sorted(deleted['id']) == ['flag_of_other_table', 'gone', 'reloaded_then_gone']
    assert sorted(revived['id']) == ['back', 'same_time']


# Covers the other version of the DEL_FLAGGED part of the query
@pytest.mark.databricks
def test_deleted_and_revived_query_without_deleted_table(spark_session):
    """Before anything was ever flagged, missing ids are deleted and none are revived."""
    bronze = spark_session.createDataFrame(
        [('active', dt.datetime(2026, 1, 1)), ('gone', dt.datetime(2026, 1, 1))],
        'id STRING, load_date TIMESTAMP',
    )
    spark = SparkWithTempViews(spark_session, {'test_catalog.bronze.account': bronze})
    current = pd.DataFrame({'id': ['active'], 'source_name': ['account']})

    deleted, revived = ntn_utils.get_ntn_deleted_and_revived_ids(spark, 'test_catalog', 'account', current)

    assert list(deleted['id']) == ['gone']
    assert revived.empty


### ===============================================
### extract_revived_from_notion
### ===============================================

def test_extract_revived_fetches_each_page(notion):
    """One GET request is made per id, and the pages come back in the same order."""
    notion.get.side_effect = [reply({'id': 'a'}), reply({'id': 'b'})]

    assert ntn_utils.extract_revived_from_notion(frame('a', 'b')) == [{'id': 'a'}, {'id': 'b'}]
    assert notion.get.call_args_list == [
        call('https://api.notion.com/v1/pages/a', headers=HEADERS, timeout=90),
        call('https://api.notion.com/v1/pages/b', headers=HEADERS, timeout=90),
    ]
    assert notion.sleep.call_args_list == [call(0.5), call(0.5)]


def test_extract_revived_without_ids(notion):
    """With no ids, nothing is requested."""
    assert ntn_utils.extract_revived_from_notion(frame()) == []
    notion.get.assert_not_called()


# Same temporary failures as in get_data
@pytest.mark.parametrize(
    'failure',
    [reply(status=429), reply(status=502), reply(status=503), reply(status=504), requests.exceptions.ConnectionError('offline')],
    ids=['rate_limit', 'bad_gateway', 'service_unavailable', 'gateway_timeout', 'network_error'],
)
def test_extract_revived_retries_temporary_failures(notion, failure):
    """A temporary failure is retried after 20 seconds."""
    notion.get.side_effect = [failure, reply({'id': 'a'})]

    assert ntn_utils.extract_revived_from_notion(frame('a')) == [{'id': 'a'}]
    assert notion.sleep.call_args_list == [call(20), call(0.5)]


# The last column is the number of requests expected before the error is raised
@pytest.mark.parametrize(
    'failure, error, attempts',
    [
        (reply(status=429), requests.exceptions.HTTPError, 3),
        (requests.exceptions.ConnectionError('offline'), requests.exceptions.ConnectionError, 3),
        (reply(status=404), requests.exceptions.HTTPError, 1),
    ],
    ids=['rate_limit', 'network_error', 'not_found'],
)
def test_extract_revived_raises_errors(notion, failure, error, attempts):
    """Temporary errors are raised after three attempts, other errors at once."""
    notion.get.side_effect = [failure] * attempts

    with pytest.raises(error):
        ntn_utils.extract_revived_from_notion(frame('a'))

    assert notion.get.call_count == attempts


### ===============================================
### run_full_extraction_pipeline
### ===============================================

def test_pipeline_incremental_load(steps):
    """New rows go to raw/, all ids go to audit/, and no other files are written."""
    run_pipeline()

    # Positional arguments: database ids and the date. The id query always reads everything.
    assert steps.get_data.call_args_list == [
        call('account-db', 'subcategory-db', 'transaction-db', LAST_LOAD, filter_cols=['Name', 'Archive']),
        call('account-db', 'subcategory-db', 'transaction-db', last_load_date=None, filter_cols=['Name']),
    ]
    files = written_files(steps)
    assert list(files) == [
        'raw/account/20260115103000_account.csv',
        'audit/account_audit/20260115103000_account_audit.csv',
    ]
    assert list(files['raw/account/20260115103000_account.csv']['id']) == ['new']
    assert list(files['audit/account_audit/20260115103000_account_audit.csv']['id']) == ['new', 'old']
    # Incremental loads keep the timestamps that came from Notion
    assert list(files['raw/account/20260115103000_account.csv']['created_time']) == ['2026-01-09T08:00:00.000Z']
    for c in steps.load_to_volume.call_args_list:
        assert (c.kwargs['catalog'], c.kwargs['schema'], c.kwargs['volume_name']) == (
            'test_catalog',
            'bronze',
            'aws-notion-raw',
        )


# An initial load happens when the table is missing (there is an error) or empty (no error)
@pytest.mark.parametrize(
    'query_error', [FakeSparkError('TABLE_OR_VIEW_NOT_FOUND'), None], ids=['missing_table', 'empty_table']
)
def test_pipeline_initial_load_resets_timestamps(steps, query_error):
    """On the initial load, created_time and last_edited_time become 1990-01-01."""
    steps.get_last_load_date.return_value = (None, query_error)

    run_pipeline()

    raw = written_files(steps)['raw/account/20260115103000_account.csv']
    reset = pd.Timestamp('1990-01-01', tz='UTC')
    assert list(raw['created_time']) == [reset]
    assert list(raw['last_edited_time']) == [reset]
    # load_date still records when this job ran
    assert list(raw['load_date']) == ['20260115103000']


# Sofia is UTC+2 in January and UTC+3 in July
@pytest.mark.parametrize(
    'job_start_time, run_id',
    [
        ('2026-01-15T10:30:00+00:00', '20260115123000'),
        ('2026-07-15T10:30:00+00:00', '20260715133000'),
        ('20260115103000', '20260115103000'),
    ],
    ids=['winter', 'summer', 'already_formatted'],
)
def test_pipeline_run_id(steps, job_start_time, run_id):
    """File names use Sofia time when the start time is an ISO timestamp."""
    run_pipeline(job_start_time)

    assert f'raw/account/{run_id}_account.csv' in written_files(steps)


def test_pipeline_writes_deleted_records(steps):
    """Deleted ids are written with the table name and the load date."""
    steps.get_ntn_deleted_and_revived_ids.return_value = (frame('gone'), frame())

    run_pipeline()

    deleted = written_files(steps)['deleted/20260115103000_account_deleted.csv']
    # The column order matters, because Auto Loader reads the CSV with a fixed schema
    assert list(deleted.columns) == ['id', 'table_name', 'load_date']
    assert deleted.values.tolist() == [['gone', 'account', '20260115103000']]


# The run stops only if there are more than 5 deletions AND they exceed 30% of the live ids
@pytest.mark.parametrize(
    'deleted_count, live_count, stops',
    [(6, 19, True), (6, 20, False), (5, 1, False), (7, 100, False)],
    ids=['above_both_limits', 'exactly_30_percent', 'only_five', 'small_share'],
)
def test_pipeline_deletion_safety_limit(steps, deleted_count, live_count, stops):
    """A suspiciously large number of deletions fails the run before anything is written."""
    live_rows = [{'id': f'live{i}'} for i in range(live_count)]
    steps.get_data.side_effect = [[], live_rows]
    steps.get_ntn_deleted_and_revived_ids.return_value = (frame(*[f'gone{i}' for i in range(deleted_count)]), frame())

    if stops:
        with pytest.raises(RuntimeError, match=f'refusing to flag {deleted_count} deletions'):
            run_pipeline()
        steps.load_to_volume.assert_not_called()
    else:
        run_pipeline()
        assert len(written_files(steps)['deleted/20260115103000_account_deleted.csv']) == deleted_count


def test_pipeline_adds_revived_records(steps):
    """Revived pages are fetched, added to the raw file and also written to revived/."""
    steps.get_ntn_deleted_and_revived_ids.return_value = (frame(), frame('old'))
    steps.extract_revived_from_notion.return_value = [{'id': 'old'}]

    run_pipeline()

    files = written_files(steps)
    assert list(files['raw/account/20260115103000_account.csv']['id']) == ['new', 'old']
    assert list(files['revived/20260115103000_account_revived.csv']['id']) == ['old']


def test_pipeline_adds_revived_records_without_new_rows(steps):
    """With 0 new and 1 revived record, the revived row alone is written to raw/ and revived/."""
    # Nothing was edited since the last load, but the flagged id is back in the id query
    steps.get_data.side_effect = [[], [{'id': 'old'}]]
    steps.get_ntn_deleted_and_revived_ids.return_value = (frame(), frame('old'))
    steps.extract_revived_from_notion.return_value = [{'id': 'old'}]

    run_pipeline()

    files = written_files(steps)
    raw = files['raw/account/20260115103000_account.csv']
    assert list(raw['id']) == ['old']
    # Joining with the empty new-data frame must not add columns or change types
    pd.testing.assert_frame_equal(raw, files['revived/20260115103000_account_revived.csv'])


def test_pipeline_record_that_is_new_and_revived_is_written_twice_and_deduplicated(steps):
    """Documents current behaviour: the two lists are joined and then duplicates are removed."""
    # The same id is both edited since the last load and flagged as revived
    steps.get_ntn_deleted_and_revived_ids.return_value = (frame(), frame('new'))
    steps.extract_revived_from_notion.return_value = [{'id': 'new'}]

    run_pipeline()

    raw = written_files(steps)['raw/account/20260115103000_account.csv']
    assert list(raw['id']) == ['new']


def test_pipeline_without_new_rows(steps):
    """When nothing changed, only the audit file is written."""
    steps.get_data.side_effect = [[], [{'id': 'old'}]]

    run_pipeline()

    assert list(written_files(steps)) == ['audit/account_audit/20260115103000_account_audit.csv']


def test_pipeline_without_any_ids_skips_delete_check(steps):
    """An empty id list is not treated as 'everything was deleted'."""
    steps.get_data.side_effect = [[], []]

    run_pipeline()

    steps.get_ntn_deleted_and_revived_ids.assert_not_called()
    steps.load_to_volume.assert_not_called()
