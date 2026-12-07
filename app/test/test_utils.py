from datetime import datetime
from unittest import mock
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
import requests

from app.src import utils
from app.src.utils import (
    convert_timestamps,
    extract_data,
    extract_lqi_data,
    fetch_station_data,
    get_config,
    get_lubw_data,
    get_timestamps_with_offset,
)

MEASURES = {
    "indices": {
        "data": {
            "station id": {
                "date start": ["component id", "scope id", "value", "date end", "index"]
            }
        }
    },
    "data": {"226": {"2026-11-28 00:00:00": [1, 2, 31, "2026-11-28 01:00:00", "6"]}},
    "meta": {},
}

AIRQUALITY = {
    "indices": {
        "data": {
            "station id": {
                "date start (CET)": ["date end (CET)"],
                "date start": {
                    "1": "total index",
                    "2": "data incomplete",
                    "3": ["component id", "value", "index", "y-value"],
                },
            }
        }
    },
    "data": {
        "226": {"2026-11-28 00:00:00": ["2026-11-28 01:00:00", 2, 1, [1, 31, 2, "2.115"]]}
    },
    "meta": {},
}

COMPONENTS = {"PM10": {"component": 1, "scope": 2}}


@pytest.fixture(autouse=True)
def _base_url(monkeypatch):
    monkeypatch.setenv("LUBW_BASE_URL", "http://test")


def _fake_get(url=None, params=None, **kwargs):
    response = Mock()
    response.status_code = 200
    response.json.return_value = AIRQUALITY if url.endswith("/airquality/json") else MEASURES
    return response


@pytest.mark.parametrize(
    "now,expected",
    [
        (datetime(2026, 11, 30, 14, 15, tzinfo=ZoneInfo("Europe/Berlin")), ("2026-11-30", "2026-11-30", 12, 12)),
        (datetime(2026, 11, 30, 2, 15, tzinfo=ZoneInfo("Europe/Berlin")), ("2026-11-29", "2026-11-29", 24, 24)),
        (datetime(2026, 11, 30, 3, 5, tzinfo=ZoneInfo("Europe/Berlin")), ("2026-11-30", "2026-11-30", 1, 1)),
    ],
)
def test_timestamp_end_of_hour(monkeypatch, now, expected):
    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.replace(tzinfo=tz)

    monkeypatch.setattr(utils, "datetime", Frozen)
    assert get_timestamps_with_offset() == expected


def test_get_config():
    assert get_config("./test.yaml")["test"] == "value"


def test_fetch_station_data_wrong_time():
    with pytest.raises(ValueError) as e:
        fetch_station_data("DEBW015", COMPONENTS, "2025-10-18", "2025-05-18", 18, 17)
    assert "End of range must not be before start: 2025-10-18/18" in str(e)


@mock.patch("app.test.test_utils.requests.sessions.Session.get", side_effect=_fake_get)
def test_fetch_station_data(_):
    actual = fetch_station_data("DEBW015", COMPONENTS, "2026-11-28", "2026-11-28", 1, 1)

    expected = pd.DataFrame(
        {
            "datetime": pd.Timestamp("2026-11-28 01:00:00"),
            "PM10": 31.0,
            "lqi": 2.0,
            "PM10_lqi": 2.0,
        },
        index=[0],
    )
    pd.testing.assert_frame_equal(actual, expected, check_dtype=False)


@mock.patch("app.test.test_utils.requests.sessions.Session.get")
def test_fetch_station_data_empty(response_mock):
    response = Mock(status_code=200)
    response.json.return_value = {"data": {}, "indices": {}, "meta": {}}
    response_mock.return_value = response

    assert fetch_station_data("DEBW015", COMPONENTS, "2026-11-28", "2026-11-28", 1, 1) is None


def test_extract_data_hour_24():
    collected: dict = {}
    extract_data(collected, "PM10", MEASURES)
    assert list(collected) == ["2026-11-28 01:00:00"]


def test_extract_data_normalises_hour_24():
    data = {
        "indices": {"data": {"station id": {"date start": ["value", "date end"]}}},
        "data": {"226": {"2026-11-28 23:00:00": [28, "2026-11-28 24:00:00"]}},
    }
    collected: dict = {}
    extract_data(collected, "PM10", data)
    assert list(collected) == ["2026-11-29 00:00:00"]


def test_extract_lqi_data_ignores_unconfigured_components():
    collected: dict = {}
    extract_data(collected, "PM10", MEASURES)
    extract_lqi_data(collected, {"NO2": {"component": 5, "scope": 2}}, AIRQUALITY)
    assert "PM10_lqi" not in collected["2026-11-28 01:00:00"]
    assert collected["2026-11-28 01:00:00"]["lqi"] == 2.0


@mock.patch("app.test.test_utils.requests.sessions.Session.get", side_effect=_fake_get)
def test_get_lubw_data_success(_):
    params = {"station": "DEBW015", "component": 1, "scope": 2,
              "date_from": "2026-11-28", "date_to": "2026-11-28",
              "time_from": 1, "time_to": 1}
    result = get_lubw_data(requests.Session(), "measures/json", params)
    assert result == MEASURES


def test_convert_timestamps_epoch():
    df = pd.DataFrame({"datetime": ["2026-12-01 06:00:00"], "PM10": [9.0]})
    result = convert_timestamps(df)

    assert result["datetime_utc"].iloc[0] == "2026-12-01T05:00:00"
    # 2026-12-01 06:00 MEZ == 05:00 UTC
    assert result["unix_time"].iloc[0] == 1796101200