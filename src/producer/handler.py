"""Producer: runs every minute (EventBridge).

1. Downloads station_status.json from Ecobici.
2. Validates every station.
3. Compares with the previous poll (snapshot in S3) and keeps only the
   stations whose state changed.
4. Sends those stations to an SQS FIFO queue. MessageGroupId = station_id,
   so messages of the same station are always processed in order.
"""
import json
import os
import time

import boto3

from common import gbfs

QUEUE_URL = os.environ.get("QUEUE_URL", "")
SNAPSHOT_BUCKET = os.environ.get("SNAPSHOT_BUCKET", "")
SNAPSHOT_KEY = os.environ.get("SNAPSHOT_KEY", "producer/last_snapshot.json")
METRICS_NAMESPACE = os.environ.get("METRICS_NAMESPACE", "EcobiciPipeline")
SQS_BATCH = 10  # max messages per SendMessageBatch call

_sqs = None
_s3 = None


def sqs():
    global _sqs
    if _sqs is None:
        _sqs = boto3.client("sqs")
    return _sqs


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


def send_to_queue(records):
    """Send records in batches of 10; retry the ones SQS rejects once.

    Returns the set of station_ids that could not be delivered.
    """
    failed_ids = set()
    for start in range(0, len(records), SQS_BATCH):
        pending = records[start:start + SQS_BATCH]
        for attempt in range(2):
            entries = [
                {
                    "Id": str(i),
                    "MessageBody": json.dumps(r),
                    "MessageGroupId": r["station_id"],
                    # Same station + same poll -> same id, so SQS drops accidental duplicates
                    "MessageDeduplicationId": f'{r["station_id"]}-{r["ingested_at_ms"]}',
                }
                for i, r in enumerate(pending)
            ]
            resp = sqs().send_message_batch(QueueUrl=QUEUE_URL, Entries=entries)
            failed_idx = {int(f["Id"]) for f in resp.get("Failed", [])}
            pending = [r for i, r in enumerate(pending) if i in failed_idx]
            if not pending:
                break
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

    failed_ids = send_to_queue(changed) if changed else set()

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
        "QueueFailedRecords": (len(failed_ids), "Count"),
        "ProducerDurationMs": (int((time.time() - started) * 1000), "Milliseconds"),
    })

    return {
        "polled": len(stations),
        "valid": len(valid),
        "invalid": invalid,
        "changed": len(changed),
        "failed": len(failed_ids),
    }
