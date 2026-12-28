"""Unit tests for pipelines/load_audit_ids.py.

All tests use mocks only and run anywhere, including CI.
"""

import importlib.util
from pathlib import Path
from unittest.mock import MagicMock, call
import pyspark
import pytest

PIPELINE_FILE = Path(__file__).resolve().parents[1] / 'pipelines' / 'load_audit_ids.py'
TABLE_NAME = 'test_catalog.bronze.notion_audit_ids'


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def fake_dp(monkeypatch):
    """Replace pyspark.pipelines and keep every function handed to @dp.table."""
    fake = MagicMock()
    fake.functions = {}

    def register(**kwargs):
        # Stands in for @dp.table(...): store the decorated function under the table name
        def decorator(func):
            fake.functions[kwargs['name']] = func
            return func

        return decorator

    fake.table.side_effect = register
    # raising=False allows setting the attribute even if the real module was never imported
    monkeypatch.setattr(pyspark, 'pipelines', fake, raising=False)
    return fake


# This fixture uses fake_dp, so `dp` is already replaced when the file runs
@pytest.fixture
def pipeline(fake_dp):
    """Run the pipeline file from top to bottom and return it as a module."""
    spec = importlib.util.spec_from_file_location('load_audit_ids', PIPELINE_FILE)
    module = importlib.util.module_from_spec(spec)
    # Databricks provides a global `spark` to pipeline files, so the test must provide one too
    module.spark = MagicMock()
    configuration = {'CATALOG_NAME': 'test_catalog', 'S3_BUCKET_PATH': 's3://test-bucket'}
    module.spark.conf.get.side_effect = configuration.get
    spec.loader.exec_module(module)
    return module


def test_registers_bronze_table(pipeline, fake_dp):
    """One bronze table is declared, and nothing is read while declaring it."""
    fake_dp.table.assert_called_once_with(
        name=TABLE_NAME,
        comment='Raw data ingested from S3 for the notion_audit_ids table',
    )
    # The pipeline calls the table function later
    pipeline.spark.readStream.format.assert_not_called()


def test_reads_csv_with_auto_loader(pipeline, fake_dp):
    """The table function reads the audit/ folder with Auto Loader and the expected schema."""
    reader = pipeline.spark.readStream.format.return_value
    # .option() and .schema() return the same reader, so the method chain can be inspected
    reader.option.return_value = reader
    reader.schema.return_value = reader

    # Run the captured function, as the pipeline would
    result = fake_dp.functions[TABLE_NAME]()

    pipeline.spark.readStream.format.assert_called_once_with('cloudFiles')
    assert reader.option.call_args_list == [
        call('cloudFiles.format', 'csv'),
        call('header', 'true'),
        call('multiLine', 'true'),
        call('escape', '"')
        ]
    # Split each schema line into (column name, type)
    schema = reader.schema.call_args.args[0]
    assert [tuple(line.rstrip(',').split()) for line in schema.strip().splitlines()] == [
        ('id', 'STRING'),
        ('title', 'STRING'),
        ('source_name', 'STRING'),
        ('load_date', 'TIMESTAMP'),
    ]
    reader.load.assert_called_once_with('s3://test-bucket/audit/')
    assert result is reader.load.return_value
