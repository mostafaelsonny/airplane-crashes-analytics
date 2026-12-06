import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "docs" / "data"
SCHEMA = json.loads((DATA_DIR / "data_contract.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(SCHEMA, format_checker=FormatChecker())


def _load_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def test_schema_is_valid_json_schema():
    Draft202012Validator.check_schema(SCHEMA)


def test_valid_sample_satisfies_contract():
    sample = _load_json(DATA_DIR / "samples" / "valid_sample.json")

    assert list(VALIDATOR.iter_errors(sample)) == []


def test_invalid_sample_is_rejected_for_multiple_contract_violations():
    sample = _load_json(DATA_DIR / "samples" / "invalid_sample.json")
    errors = list(VALIDATOR.iter_errors(sample))
    error_paths = {tuple(error.absolute_path) for error in errors}

    assert len(errors) >= 5
    assert () in error_paths  # Required country field is missing.
    assert ("event_date",) in error_paths
    assert ("event_time",) in error_paths
    assert ("latitude",) in error_paths
    assert ("longitude",) in error_paths
    assert ("injury_severity",) in error_paths
    assert ("fatal_injuries",) in error_paths


def test_integration_producer_fixture_matches_contract():
    records = _load_json(ROOT / "tests" / "integration" / "data" / "sample_accidents.json")
    assert records, "The integration fixture must contain at least one event."

    errors = [
        (index, error.message)
        for index, record in enumerate(records)
        for error in VALIDATOR.iter_errors(record)
    ]
    assert errors == []
