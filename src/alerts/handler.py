"""Alerts: runs every 5 minutes (EventBridge).

Finds active stations that have had 0 bikes for more than EMPTY_ALERT_MINUTES
and sends ONE SNS message listing them. Each station is alerted only once until
it gets bikes again (the consumer then clears empty_since and alert_sent).
"""
import json
import os
import time

import boto3
from boto3.dynamodb.conditions import Attr

from common import gbfs

STATE_TABLE = os.environ.get("STATE_TABLE", "")
TOPIC_ARN = os.environ.get("TOPIC_ARN", "")
EMPTY_ALERT_MINUTES = int(os.environ.get("EMPTY_ALERT_MINUTES", "30"))
METRICS_NAMESPACE = os.environ.get("METRICS_NAMESPACE", "EcobiciPipeline")

_dynamodb = None
_sns = None


def dynamodb():
    global _dynamodb
    if _dynamodb is None:
        _dynamodb = boto3.resource("dynamodb")
    return _dynamodb


def sns():
    global _sns
    if _sns is None:
        _sns = boto3.client("sns")
    return _sns


def find_long_empty(table, cutoff):
    flt = (
        Attr("empty_since").lte(cutoff)
        & Attr("alert_sent").not_exists()
        & Attr("is_installed").eq(True)
        & Attr("is_renting").eq(True)
    )
    items, kwargs = [], {"FilterExpression": flt}
    while True:
        page = table.scan(**kwargs)
        items.extend(page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return items
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def mark_alerted(table, station_id):
    """Conditional write so two overlapping runs never alert the same station twice."""
    try:
        table.update_item(
            Key={"station_id": station_id},
            UpdateExpression="SET alert_sent = :t",
            ConditionExpression="attribute_exists(empty_since) AND attribute_not_exists(alert_sent)",
            ExpressionAttributeValues={":t": True},
        )
        return True
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        return False


def build_message(stations, names, now):
    lines = [f"{len(stations)} Ecobici station(s) have had no bikes for more than {EMPTY_ALERT_MINUTES} minutes:", ""]
    for s in sorted(stations, key=lambda x: int(x["empty_since"])):
        minutes = (now - int(s["empty_since"])) // 60
        name = names.get(s["station_id"], {}).get("name") or f"Station {s['station_id']}"
        lines.append(f"- {name}: empty for {minutes} min")
    return "\n".join(lines)


def handler(event, context):
    now = int(time.time())
    table = dynamodb().Table(STATE_TABLE)
    candidates = find_long_empty(table, now - EMPTY_ALERT_MINUTES * 60)
    to_alert = [s for s in candidates if mark_alerted(table, s["station_id"])]

    if to_alert:
        try:
            names = gbfs.station_info_index(gbfs.fetch_json(gbfs.STATION_INFO_URL))
        except Exception:  # noqa: BLE001 - names are nice to have, not required
            names = {}
        sns().publish(
            TopicArn=TOPIC_ARN,
            Subject=f"Ecobici: {len(to_alert)} station(s) empty",
            Message=build_message(to_alert, names, now),
        )

    gbfs.emit_metrics(METRICS_NAMESPACE, {"EmptyStationAlerts": (len(to_alert), "Count")})
    print(json.dumps({"msg": "alerts run", "candidates": len(candidates), "alerted": len(to_alert)}))
    return {"alerted": len(to_alert)}
