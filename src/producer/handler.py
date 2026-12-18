"""Producer: runs every minute (EventBridge).

1. Downloads station_status.json from Ecobici.
2. Validates every station.
3. Compares with the previous poll (snapshot in S3) and keeps only the
   stations whose state changed.
4. Sends those stations to Kinesis (partition key = station_id).
"""
import json
import os
import time

import boto3

from common import gbfs

STREAM_NAME = os.environ.get("STREAM_NAME", "")
SNAPSHOT_BUCKET = os.environ.get("SNAPSHOT_BUCKET", "")
SNAPSHOT_KEY = os.environ.get("SNAPSHOT_KEY", "producer/last_snapshot.json")
METRICS_NAMESPACE = os.environ.get("METRICS_NAMESPACE", "EcobiciPipeline")
KINESIS_BATCH = 500  # max records per PutRecords call

_kinesis = None
_s3 = None


def kinesis():
    global _kinesis
    if _kinesis is None:
        _kinesis = boto3.client("kinesis")
    return _kinesis


def s3():
    global _s3
    if _s3 is None:
        _s3 = boto3.client("s3")
    return _s3


def load_snapshot():
    try:
        obj = s3().get_object(Bucket=SNAPSHOT_BUCKET, Key=SNAPSHOT_KEY)
        return json.loads(obj["Body"].read())
    except s3().exceptions.NoSuchKey:
        return {}


def save_snapshot(snapshot):
    s3().put_object(
        Bucket=SNAPSHOT_BUCKET,
        Key=SNAPSHOT_KEY,
        Body=json.dumps(snapshot).encode("utf-8"),
        ContentType="application/json",
    )


def send_to_kinesis(records):
    """Send records in batches; retry the ones Kinesis rejects once.

    Returns the set of station_ids that could not be delivered.
    """
    failed_ids = set()
    for start in range(0, len(records), KINESIS_BATCH):
        batch = records[start:start + KINESIS_BATCH]
        pending = batch
        for attempt in range(2):
            entries = [
                {"Data": json.dumps(r).encode("utf-8"), "PartitionKey": r["station_id"]}
                for r in pending
            ]
            resp = kinesis().put_records(StreamName=STREAM_NAME, Records=entries)
            if resp.get("FailedRecordCount", 0) == 0:
                pending = []
                break
            pending = [r for r, res in zip(pending, resp["Records"]) if "ErrorCode" in res]
            time.sleep(0.2 * (attempt + 1))
        failed_ids.update(r["station_id"] for r in pending)
    return failed_ids


def handler(event, context):
    started = time.time()
    feed = gbfs.fetch_json(gbfs.STATION_STATUS_URL)
    stations = feed.get("data", {}).get("stations", [])
    feed_last_updated = feed.get("last_updated")

    valid, invalid = [], 0
    now = int(time.time())
    for raw in stations:
        record, error = gbfs.normalize_station(raw, now=now)
        if record is None:
            invalid += 1
            print(json.dumps({"level": "WARN", "msg": "invalid station", "reason": error,
                              "station_id": raw.get("station_id") if isinstance(raw, dict) else None}))
            continue
        valid.append(record)

    previous = load_snapshot()
    changed, snapshot = gbfs.detect_changes(valid, previous)

    ingested_at_ms = int(time.time() * 1000)
    for record in changed:
        record["feed_last_updated"] = feed_last_updated
        record["ingested_at_ms"] = ingested_at_ms

    failed_ids = send_to_kinesis(changed) if changed else set()

    # Stations we could not send keep their old fingerprint, so the next poll retries them
    for sid in failed_ids:
        if sid in previous:
            snapshot[sid] = previous[sid]
        else:
            snapshot.pop(sid, None)
    save_snapshot(snapshot)

    gbfs.emit_metrics(METRICS_NAMESPACE, {
        "StationsPolled": (len(stations), "Count"),
        "StationsChanged": (len(changed), "Count"),
        "InvalidStations": (invalid, "Count"),
        "KinesisFailedRecords": (len(failed_ids), "Count"),
        "ProducerDurationMs": (int((time.time() - started) * 1000), "Milliseconds"),
    })

    return {
        "polled": len(stations),
        "valid": len(valid),
        "invalid": invalid,
        "changed": len(changed),
        "failed": len(failed_ids),
    }
