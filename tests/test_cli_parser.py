"""Unit tests for src/cli_parser.py."""

import sys
import pytest
import src.cli_parser as cli_parser

# Every parameter name the parser must accept. The job definition depends on these exact names.
ARG_NAMES = [
    'catalog_name',
    's3_bucket_name',
    'notion_db_id_account',
    'notion_db_id_year',
    'notion_db_id_month',
    'notion_db_id_category',
    'notion_db_id_subcategory',
    'notion_db_id_budget',
    'notion_db_id_transaction',
    'job_start_time',
]


# A fixture is reusable setup: a test receives it by naming it as a function parameter
@pytest.fixture
def parse_args(monkeypatch):
    """Return a helper that runs get_pipeline_args() with the given command-line arguments."""

    def _parse(*cli_args):
        # Replace sys.argv, otherwise argparse would read pytest's own arguments.
        # monkeypatch restores the original value after each test.
        monkeypatch.setattr(sys, 'argv', ['script.py', *cli_args])
        return cli_parser.get_pipeline_args()

    return _parse


def test_get_pipeline_args_all_arguments(parse_args):
    """Each argument passed on the command line ends up under its own name."""
    # Build ['--catalog_name', 'catalog_name_value', '--s3_bucket_name', ...]
    cli_args = []
    for name in ARG_NAMES:
        cli_args += [f'--{name}', f'{name}_value']

    args = parse_args(*cli_args)

    # vars() turns the Namespace into a dict, so a missing, extra or renamed argument fails too
    assert vars(args) == {name: f'{name}_value' for name in ARG_NAMES}


def test_get_pipeline_args_no_arguments(parse_args):
    """All arguments are optional and default to None."""
    args = parse_args()

    # dict.fromkeys() builds {name: None} for every name
    assert vars(args) == dict.fromkeys(ARG_NAMES)


def test_get_pipeline_args_some_arguments(parse_args):
    """Passing one argument leaves all the others as None."""
    args = parse_args('--catalog_name', 'dev_catalog')

    # Start from all None, then override the single argument that was passed
    assert vars(args) == {**dict.fromkeys(ARG_NAMES), 'catalog_name': 'dev_catalog'}


def test_get_pipeline_args_equals_syntax(parse_args):
    """The --name=value form works as well as --name value."""
    args = parse_args('--job_start_time=2026-01-15T10:30:00+00:00')

    # The value stays a string; the date is parsed later, in ntn_utils
    assert args.job_start_time == '2026-01-15T10:30:00+00:00'


# parametrize runs the test once per tuple: (arguments to pass, expected error message).
# ids gives each run a readable name in the pytest output.
@pytest.mark.parametrize(
    'cli_args, expected_error',
    [
        (['--unknown_param', 'x'], 'unrecognized arguments: --unknown_param x'),
        (['--catalog_name'], 'argument --catalog_name: expected one argument'),
        (['stray_value'], 'unrecognized arguments: stray_value'),
    ],
    ids=['unknown_argument', 'missing_value', 'positional_argument'],
)
def test_get_pipeline_args_invalid_input(parse_args, capsys, cli_args, expected_error):
    """Invalid input stops the script with an explanatory message."""
    # argparse reports errors by raising SystemExit, which pytest.raises catches
    with pytest.raises(SystemExit) as exc_info:
        parse_args(*cli_args)

    # Exit code 2 is argparse's code for a usage error
    assert exc_info.value.code == 2
    # capsys captured what argparse printed to stderr
    assert expected_error in capsys.readouterr().err
