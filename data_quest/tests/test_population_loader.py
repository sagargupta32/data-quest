"""
Unit tests for the pure-Python parts of loader_population.py. The DataUSA
call is mocked -- these test our parsing and file writing, not the API.

Run with: pytest tests/ -v
"""

import datetime
import json
from unittest.mock import patch, MagicMock

import loader_population as p


def _mock_response(payload):
    resp = MagicMock()
    resp.json.return_value = payload
    resp.raise_for_status = MagicMock()
    return resp


class TestFetchPopulationRecords:
    def test_happy_path_returns_the_records(self):
        payload = {"data": [{"Year": "2013", "Population": 316128839}]}
        with patch.object(p.requests, "get", return_value=_mock_response(payload)):
            records = p.fetch_population_records("http://fake")
        assert records == [{"Year": "2013", "Population": 316128839}]

    def test_data_not_a_list_raises(self):
        payload = {"data": {"Year": "2013"}}
        with patch.object(p.requests, "get", return_value=_mock_response(payload)):
            try:
                p.fetch_population_records("http://fake")
                assert False, "expected ValueError"
            except ValueError:
                pass


class TestWriteRecordsToVolume:
    def test_writes_one_dated_json_file(self, tmp_path):
        records = [
            {"Year": "2013", "Population": 1},
            {"Year": "2014", "Population": 2},
        ]
        path = p.write_records_to_volume(records, str(tmp_path) + "/")

        today = datetime.date.today().isoformat()
        assert path.endswith(f"population_data_{today}.json")
        with open(path) as f:
            assert json.load(f) == records
