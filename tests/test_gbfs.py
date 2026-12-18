import time

import pytest

from common import gbfs
from conftest import make_station


def test_valid_station_is_normalized():
    record, error = gbfs.normalize_station(make_station(station_id=42, bikes=3))
    assert error is None
    assert record["station_id"] == "42"  # ids are always strings
    assert record["num_bikes_available"] == 3
    assert record["is_renting"] is True


@pytest.mark.parametrize("override, reason", [
    ({"station_id": None}, "missing_station_id"),
    ({"num_bikes_available": -1}, "negative_num_bikes_available"),
    ({"num_docks_available": "10"}, "bad_num_docks_available"),
    ({"num_bikes_available": True}, "bad_num_bikes_available"),
    ({"is_renting": 2}, "bad_is_renting"),
    ({"last_reported": 1000}, "last_reported_out_of_range"),
    ({"last_reported": int(time.time()) + 3600}, "last_reported_out_of_range"),
])
def test_invalid_stations_are_rejected(override, reason):
    record, error = gbfs.normalize_station(make_station(**override))
    assert record is None
    assert error == reason


def test_non_dict_is_rejected():
    assert gbfs.normalize_station("hola") == (None, "not_an_object")


def test_detect_changes_first_poll_sends_everything():
    records = [gbfs.normalize_station(make_station(str(i)))[0] for i in range(3)]
    changed, snapshot = gbfs.detect_changes(records, {})
    assert len(changed) == 3
    assert set(snapshot) == {"0", "1", "2"}


def test_detect_changes_only_sends_stations_that_changed():
    before = [gbfs.normalize_station(make_station("1", bikes=5))[0],
              gbfs.normalize_station(make_station("2", bikes=5))[0]]
    _, snapshot = gbfs.detect_changes(before, {})

    after = [gbfs.normalize_station(make_station("1", bikes=5))[0],
             gbfs.normalize_station(make_station("2", bikes=4))[0]]
    changed, _ = gbfs.detect_changes(after, snapshot)
    assert [r["station_id"] for r in changed] == ["2"]


def test_new_last_reported_alone_is_not_a_change():
    a = gbfs.normalize_station(make_station("1", last_reported=int(time.time()) - 120))[0]
    b = gbfs.normalize_station(make_station("1", last_reported=int(time.time()) - 10))[0]
    assert gbfs.fingerprint(a) == gbfs.fingerprint(b)


def test_station_info_index():
    feed = {"data": {"stations": [
        {"station_id": 1, "name": "CE-710 Molino del Rey", "lat": 19.41, "lon": -99.19, "capacity": 39},
        {"name": "sin id"},
    ]}}
    index = gbfs.station_info_index(feed)
    assert index == {"1": {"name": "CE-710 Molino del Rey", "lat": 19.41, "lon": -99.19, "capacity": 39}}


def test_emit_metrics_uses_emf_format(capsys):
    payload = gbfs.emit_metrics("Test", {"Things": (3, "Count")})
    assert payload["Things"] == 3
    assert payload["_aws"]["CloudWatchMetrics"][0]["Metrics"] == [{"Name": "Things", "Unit": "Count"}]
    assert '"Things": 3' in capsys.readouterr().out
