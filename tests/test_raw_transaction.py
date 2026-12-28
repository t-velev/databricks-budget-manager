"""Unit tests for pipelines/raw_transaction.py.

All tests use mocks only and run anywhere, including CI.
"""

import importlib.util
import re
import sys
from pathlib import Path
from unittest.mock import MagicMock
import pytest

PIPELINES = Path(__file__).resolve().parents[1] / 'pipelines'
# The Notion properties the file must request: all columns for new rows, only the title for the id audit
NEW_DATA_COLUMNS = ['Name', 'Тип', 'Дата', 'Сума', 'Статус', 'Бележка', 'Година', 'Месец', 'Подкатегория', 'Template']
ID_COLUMNS = ['Name']
LOAD_DATE = '20260115103000'


### ===============================================
### Helpers and fixtures
### ===============================================

def schema_columns(file_name, variable):
    """Read the column names, in order, from a schema string inside a pipeline file."""
    source = (PIPELINES / file_name).read_text(encoding='utf-8')
    # Find `variable = """ ... """` and keep the text between the quotes
    schema = re.search(rf'{variable} = """(.*?)"""', source, re.DOTALL).group(1)
    return [line.split()[0] for line in schema.strip().splitlines()]


def notion_page(properties):
    """Build a page shaped like a Notion API result."""
    return {
        'id': 'page-1',
        'created_time': '2026-01-01T08:00:00.000Z',
        'last_edited_time': '2026-01-02T09:00:00.000Z',
        'properties': properties,
    }


def full_page():
    """A page where every property has a value."""
    return notion_page(
        {
            'Name': {'title': [{'plain_text': 'Lunch '}, {'plain_text': 'out'}]},
            'Тип': {'select': {'name': 'Разход'}},
            'Дата': {'date': {'start': '2026-01-15'}},
            'Сума': {'number': 12.5},
            'Статус': {'select': {'name': 'Done'}},
            'Бележка': {'rich_text': [{'plain_text': 'With '}, {'plain_text': 'friends'}]},
            'Година': {'relation': [{'id': 'year-1'}]},
            'Месец': {'relation': [{'id': 'month-1'}]},
            'Подкатегория': {'relation': [{'id': 'sub-1'}]},
            'Template': {'checkbox': True},
        }
    )


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def extraction(monkeypatch):
    """Replace src.ntn_utils, so loading the file starts no extraction and needs no Databricks login."""
    fake = MagicMock()
    # The file's `from src.ntn_utils import ...` takes the module from sys.modules
    monkeypatch.setitem(sys.modules, 'src.ntn_utils', fake)
    return fake.run_full_extraction_pipeline


# This fixture uses `extraction`, so the replacement is in place before the file runs
@pytest.fixture
def pipeline(monkeypatch, extraction):
    """Run the file the way the Databricks job does and return it as a module."""
    arguments = ['raw_transaction.py', '--catalog_name', 'test_catalog', '--job_start_time', LOAD_DATE]
    for name in ('account', 'year', 'month', 'category', 'subcategory', 'budget', 'transaction'):
        arguments += [f'--notion_db_id_{name}', f'{name}-db']
    # The real argument parser reads these, so a wrong argument name in the file would show
    monkeypatch.setattr(sys, 'argv', arguments)

    spec = importlib.util.spec_from_file_location('raw_transaction', PIPELINES / 'raw_transaction.py')
    module = importlib.util.module_from_spec(spec)
    # Databricks provides a global `spark`, so the test must provide one too
    module.spark = MagicMock()
    spec.loader.exec_module(module)
    return module


### ===============================================
### Run settings
### ===============================================

def test_starts_extraction_with_table_settings(pipeline, extraction):
    """The shared pipeline is started once, with this table's database, names and columns."""
    # The order matters, because the file passes everything by position
    extraction.assert_called_once_with(
        pipeline.spark,
        'transaction',
        'transaction-db',
        'subcategory-db',
        'transaction-db',
        'test_catalog',
        LOAD_DATE,
        'test_catalog.bronze.transaction',
        pipeline.map_all_data,
        pipeline.map_filtered_data,
        NEW_DATA_COLUMNS,
        ID_COLUMNS,
    )


### ===============================================
### Mapping functions
### ===============================================

def test_map_all_data(pipeline):
    """Every Notion property ends up in its own column."""
    page = full_page()
    # The mapping may only use properties that the file asks Notion for
    assert list(page['properties']) == NEW_DATA_COLUMNS

    assert pipeline.map_all_data(page, LOAD_DATE) == {
        'id': 'page-1',
        'title': 'Lunch out',
        'type': 'Разход',
        'date': '2026-01-15',
        'amount': 12.5,
        'status': 'Done',
        'note': 'With friends',
        'year_id': 'year-1',
        'month_id': 'month-1',
        'subcategory_id': 'sub-1',
        'is_template': True,
        'created_time': '2026-01-01T08:00:00.000Z',
        'last_edited_time': '2026-01-02T09:00:00.000Z',
        'load_date': LOAD_DATE,
    }


def test_map_all_data_empty_values(pipeline):
    """Empty Notion properties become None instead of raising an error."""
    page = notion_page(
        {
            'Name': {'title': []},
            'Тип': {'select': None},
            'Дата': {'date': None},
            'Сума': {'number': None},
            'Статус': {'select': None},
            'Бележка': {'rich_text': []},
            'Година': {'relation': []},
            'Месец': {'relation': []},
            'Подкатегория': {'relation': []},
            'Template': {'checkbox': False},
        }
    )

    result = pipeline.map_all_data(page, LOAD_DATE)

    empty_columns = [
        'title',
        'type',
        'date',
        'amount',
        'status',
        'note',
        'year_id',
        'month_id',
        'subcategory_id',
    ]
    assert {column: result[column] for column in empty_columns} == dict.fromkeys(empty_columns)
    # An unticked checkbox is False, not None
    assert result['is_template'] is False


# Once with a title split into two parts by formatting, once with no title
@pytest.mark.parametrize(
    'parts, title',
    [([{'plain_text': 'Part one, '}, {'plain_text': 'part two'}], 'Part one, part two'), ([], None)],
    ids=['title', 'no_title'],
)
def test_map_filtered_data(pipeline, parts, title):
    """The id audit keeps only the id, the title and where the row came from."""
    # This request returns only the title property
    page = notion_page({'Name': {'title': parts}})

    assert pipeline.map_filtered_data(page, LOAD_DATE) == {
        'id': 'page-1',
        'title': title,
        'source_name': 'transaction',
        'load_date': LOAD_DATE,
    }


def test_columns_match_the_bronze_schemas(pipeline):
    """The CSV columns have the same names and order as the schemas that read them."""
    page = full_page()

    # Order matters: with a fixed schema, Spark assigns CSV values to columns by position
    assert list(pipeline.map_all_data(page, LOAD_DATE)) == schema_columns(
        'fact_transaction.py', 'bronze_transaction_schema'
    )
    assert list(pipeline.map_filtered_data(page, LOAD_DATE)) == schema_columns(
        'load_audit_ids.py', 'bronze_audit_schema'
    )
