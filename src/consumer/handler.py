"""Consumer: triggered by the SQS FIFO queue.

For every record it:
1. Validates it again (never trust the stream blindly).
2. Updates the station's current state in DynamoDB (StationState table).
   When a station has 0 bikes it remembers since when (empty_since).
3. Appends a row to the history table (expires after HISTORY_TTL_DAYS).

Uses ReportBatchItemFailures: only failed messages go back to the queue.
Because the queue is FIFO, once one message fails we also return every message
after it, so a station's updates are never applied out of order.
Messages that fail 3 times are moved to the dead-letter queue (redrive policy).
"""
import json
import os
import time

import boto3

from common import gbfs

STATE_TABLE = os.environ.get("STATE_TABLE", "")
HISTORY_TABLE = os.environ.get("HISTORY_TABLE", "")
HISTORY_TTL_DAYS = int(os.environ.get("HISTORY_TTL_DAYS", "7"))
METRICS_NAMESPACE = os.environ.get("METRICS_NAMESPACE", "EcobiciPipeline")

_dynamodb = None


def dynamodb():
    global _dynamodb
    if _dynamodb is None:
        _dynamodb = boto3.resource("dynamodb")
    return _dynamodb


def decode(message):
    return json.loads(message["body"])


def update_state(record):
    """Upsert the current state. Idempotent: replaying the same record gives the same result."""
    table = dynamodb().Table(STATE_TABLE)
    values = {
        ":bikes": record["num_bikes_available"],
        ":bikes_disabled": record["num_bikes_disabled"],
        ":docks": record["num_docks_available"],
        ":docks_disabled": record["num_docks_disabled"],
        ":installed": record["is_installed"],
        ":renting": record["is_renting"],
        ":returning": record["is_returning"],
        ":last_reported": record["last_reported"],
        ":ingested": record["ingested_at_ms"],
    }
    expression = (
        "SET bikes = :bikes, bikes_disabled = :bikes_disabled, docks = :docks, "
        "docks_disabled = :docks_disabled, is_installed = :installed, is_renting = :renting, "
        "is_returning = :returning, last_reported = :last_reported, updated_at_ms = :ingested"
    )
    if record["num_bikes_available"] == 0:
        # Keep the first moment we saw it empty
        expression += ", empty_since = if_not_exists(empty_since, :last_reported)"
    else:
        expression += " REMOVE empty_since, alert_sent"

    table.update_item(
        Key={"station_id": record["station_id"]},
        UpdateExpression=expression,
        ExpressionAttributeValues=values,
        # Ignore out-of-order records: never overwrite newer data with older data
        ConditionExpression="attribute_not_exists(updated_at_ms) OR updated_at_ms <= :ingested",
    )


def history_item(record):
    return {
        "station_id": record["station_id"],
        "ts": record["ingested_at_ms"],  # same message redelivered -> same key -> no duplicates
        "bikes": record["num_bikes_available"],
        "docks": record["num_docks_available"],
        "last_reported": record["last_reported"],
        "expires_at": int(record["ingested_at_ms"] / 1000) + HISTORY_TTL_DAYS * 86400,
    }


def handler(event, context):
    failures = []
    processed = invalid = stale = 0
    latencies = []
    history_rows = []
    now_ms = int(time.time() * 1000)

    records = event.get("Records", [])
    for position, msg in enumerate(records):
        msg_id = msg["messageId"]
        try:
            raw = decode(msg)
        except (ValueError, KeyError, TypeError):
            invalid += 1
            print(json.dumps({"level": "WARN", "msg": "undecodable message", "id": msg_id}))
            continue

        record, error = gbfs.normalize_station(raw)
        if record is None or not isinstance(raw.get("ingested_at_ms"), int):
            invalid += 1
            print(json.dumps({"level": "WARN", "msg": "invalid record", "reason": error or "missing_ingested_at_ms", "id": msg_id}))
            continue
        record["ingested_at_ms"] = raw["ingested_at_ms"]

        try:
            update_state(record)
        except dynamodb().meta.client.exceptions.ConditionalCheckFailedException:
            stale += 1  # an older update arrived after a newer one: skip it
            continue
        except Exception as exc:  # noqa: BLE001 - return it (and the rest) to the queue
            print(json.dumps({"level": "ERROR", "msg": "state update failed", "id": msg_id, "error": str(exc)}))
            failures = [{"itemIdentifier": m["messageId"]} for m in records[position:]]
            break

        history_rows.append(history_item(record))
        latencies.append(now_ms - record["ingested_at_ms"])
        processed += 1

    if history_rows:
        with dynamodb().Table(HISTORY_TABLE).batch_writer(overwrite_by_pkeys=["station_id", "ts"]) as batch:
            for row in history_rows:
                batch.put_item(Item=row)

    metrics = {
        "RecordsProcessed": (processed, "Count"),
        "RecordsInvalid": (invalid, "Count"),
        "RecordsStale": (stale, "Count"),
        "RecordsFailed": (len(failures), "Count"),
    }
    if latencies:
        metrics["PipelineLatencyMs"] = (max(latencies), "Milliseconds")
    gbfs.emit_metrics(METRICS_NAMESPACE, metrics)

    return {"batchItemFailures": failures}
