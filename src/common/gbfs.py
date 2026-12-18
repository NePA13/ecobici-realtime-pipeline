"""Shared helpers: read the Ecobici GBFS feed, validate stations and detect changes.

Everything here is pure (no AWS calls) so it is easy to unit test.
"""
import json
import os
import time
import urllib.request

GBFS_BASE = os.environ.get("GBFS_BASE", "https://gbfs.mex.lyftbikes.com/gbfs/en")
STATION_STATUS_URL = f"{GBFS_BASE}/station_status.json"
STATION_INFO_URL = f"{GBFS_BASE}/station_information.json"

# Fields we keep from station_status and the type each one must have
INT_FIELDS = ("num_bikes_available", "num_bikes_disabled", "num_docks_available", "num_docks_disabled")
FLAG_FIELDS = ("is_installed", "is_renting", "is_returning")

# Oldest timestamp we accept (2020-01-01) and how far in the future we tolerate clock skew
MIN_TIMESTAMP = 1577836800
MAX_FUTURE_SKEW_S = 300


def fetch_json(url, timeout=10):
    """Download a GBFS file and return it as a dict."""
    req = urllib.request.Request(url, headers={"User-Agent": "ecobici-realtime-pipeline"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def normalize_station(raw, now=None):
    """Validate one station from station_status.json.

    Returns (record, None) when it is valid or (None, reason) when it is not.
    """
    now = now or int(time.time())
    if not isinstance(raw, dict):
        return None, "not_an_object"

    station_id = raw.get("station_id")
    if station_id in (None, ""):
        return None, "missing_station_id"

    record = {"station_id": str(station_id)}

    for field in INT_FIELDS:
        value = raw.get(field)
        if isinstance(value, bool) or not isinstance(value, int):
            return None, f"bad_{field}"
        if value < 0:
            return None, f"negative_{field}"
        record[field] = value

    for field in FLAG_FIELDS:
        value = raw.get(field)
        if value not in (0, 1, True, False):
            return None, f"bad_{field}"
        record[field] = bool(value)

    last_reported = raw.get("last_reported")
    if isinstance(last_reported, bool) or not isinstance(last_reported, int):
        return None, "bad_last_reported"
    if last_reported < MIN_TIMESTAMP or last_reported > now + MAX_FUTURE_SKEW_S:
        return None, "last_reported_out_of_range"
    record["last_reported"] = last_reported

    return record, None


def fingerprint(record):
    """Short string that only changes when the station's state changes."""
    return "|".join(
        str(int(record[f])) for f in INT_FIELDS + FLAG_FIELDS
    )


def detect_changes(records, previous_snapshot):
    """Compare this poll with the previous one.

    records: list of valid station records.
    previous_snapshot: {station_id: fingerprint} from the last poll (may be empty).
    Returns (changed_records, new_snapshot).
    """
    changed = []
    snapshot = {}
    for record in records:
        fp = fingerprint(record)
        snapshot[record["station_id"]] = fp
        if previous_snapshot.get(record["station_id"]) != fp:
            changed.append(record)
    return changed, snapshot


def station_info_index(info_feed):
    """Turn station_information.json into {station_id: {name, lat, lon, capacity}}."""
    index = {}
    for s in info_feed.get("data", {}).get("stations", []):
        sid = s.get("station_id")
        if sid is None:
            continue
        index[str(sid)] = {
            "name": s.get("name"),
            "lat": s.get("lat"),
            "lon": s.get("lon"),
            "capacity": s.get("capacity"),
        }
    return index


def emit_metrics(namespace, metrics, dimensions=None):
    """Print CloudWatch Embedded Metric Format (EMF).

    CloudWatch turns this log line into real metrics, so we don't need
    PutMetricData calls (cheaper and faster).
    """
    dimensions = dimensions or {"Service": "ecobici-pipeline"}
    payload = {
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [{
                "Namespace": namespace,
                "Dimensions": [list(dimensions.keys())],
                "Metrics": [{"Name": name, "Unit": unit} for name, (_, unit) in metrics.items()],
            }],
        },
        **dimensions,
        **{name: value for name, (value, _) in metrics.items()},
    }
    print(json.dumps(payload))
    return payload
