"""API (API Gateway HTTP API -> Lambda) used by the dashboard.

GET /health                          -> {"status": "ok"}
GET /stations                        -> current state of every station + summary
GET /stations/{station_id}/history   -> history of one station (?hours=24, max 168)
"""
import json
import os
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

from common import gbfs

STATE_TABLE = os.environ.get("STATE_TABLE", "")
HISTORY_TABLE = os.environ.get("HISTORY_TABLE", "")
INFO_CACHE_SECONDS = 3600
MAX_HISTORY_HOURS = 168

_dynamodb = None
_info_cache = {"loaded_at": 0, "index": {}}


def dynamodb():
    global _dynamodb
    if _dynamodb is None:
        _dynamodb = boto3.resource("dynamodb")
    return _dynamodb


def to_json(value):
    if isinstance(value, Decimal):
        return int(value) if value == int(value) else float(value)
    raise TypeError(f"Not serializable: {type(value)}")


def response(status, body):
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json", "Cache-Control": "max-age=30"},
        "body": json.dumps(body, default=to_json),
    }


def station_info():
    """Names and coordinates barely change, so we cache them for an hour."""
    if time.time() - _info_cache["loaded_at"] > INFO_CACHE_SECONDS or not _info_cache["index"]:
        try:
            _info_cache["index"] = gbfs.station_info_index(gbfs.fetch_json(gbfs.STATION_INFO_URL))
            _info_cache["loaded_at"] = time.time()
        except Exception as exc:  # noqa: BLE001 - keep serving with the old cache
            print(json.dumps({"level": "WARN", "msg": "station_information fetch failed", "error": str(exc)}))
    return _info_cache["index"]


def scan_all(table):
    items, kwargs = [], {}
    while True:
        page = table.scan(**kwargs)
        items.extend(page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return items
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def list_stations():
    info = station_info()
    states = scan_all(dynamodb().Table(STATE_TABLE))
    stations = []
    for s in states:
        meta = info.get(s["station_id"], {})
        stations.append({**s, **meta})

    active = [s for s in stations if s.get("is_installed") and s.get("is_renting")]
    summary = {
        "stations": len(stations),
        "active_stations": len(active),
        "bikes_available": sum(int(s.get("bikes", 0)) for s in active),
        "docks_available": sum(int(s.get("docks", 0)) for s in active),
        "empty_stations": sum(1 for s in active if int(s.get("bikes", 0)) == 0),
        "last_update_ms": max((int(s.get("updated_at_ms", 0)) for s in stations), default=None),
    }
    return {"summary": summary, "stations": stations}


def station_history(station_id, hours):
    since_ms = int((time.time() - hours * 3600) * 1000)
    table = dynamodb().Table(HISTORY_TABLE)
    items, kwargs = [], {"KeyConditionExpression": Key("station_id").eq(station_id) & Key("ts").gte(since_ms)}
    while True:
        page = table.query(**kwargs)
        items.extend(page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            break
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    points = [{"ts": i["ts"], "bikes": i["bikes"], "docks": i["docks"]} for i in items]
    return {"station_id": station_id, "hours": hours, "points": points}


def handler(event, context):
    path = event.get("rawPath", "")
    method = event.get("requestContext", {}).get("http", {}).get("method", "GET")
    if method != "GET":
        return response(405, {"error": "method not allowed"})

    if path == "/health":
        return response(200, {"status": "ok"})

    if path == "/stations":
        return response(200, list_stations())

    params = event.get("pathParameters") or {}
    if path.startswith("/stations/") and path.endswith("/history") and params.get("station_id"):
        query = event.get("queryStringParameters") or {}
        try:
            hours = int(query.get("hours", "24"))
        except ValueError:
            return response(400, {"error": "hours must be an integer"})
        if not 1 <= hours <= MAX_HISTORY_HOURS:
            return response(400, {"error": f"hours must be between 1 and {MAX_HISTORY_HOURS}"})
        return response(200, station_history(params["station_id"], hours))

    return response(404, {"error": "not found"})
