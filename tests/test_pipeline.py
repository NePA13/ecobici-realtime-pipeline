"""End-to-end tests on fake AWS (moto): producer -> SQS FIFO -> consumer -> DynamoDB -> API / alerts."""
import json
import time

import boto3
import pytest

import alerts.handler as alerts_h
import api.handler as api_h
import consumer.handler as consumer_h
import producer.handler as producer_h
from conftest import make_station


def feed(*stations):
    return {"last_updated": int(time.time()), "ttl": 10, "data": {"stations": list(stations)}}


_seen = []


@pytest.fixture(autouse=True)
def _reset_seen():
    _seen.clear()


def read_queue():
    """All messages the producer has sent so far, oldest first (like reading a stream)."""
    sqs = boto3.client("sqs")
    while True:
        resp = sqs.receive_message(QueueUrl=producer_h.QUEUE_URL, MaxNumberOfMessages=10,
                                   AttributeNames=["MessageGroupId"])
        msgs = resp.get("Messages", [])
        if not msgs:
            return list(_seen)
        for m in msgs:
            _seen.append({"messageId": m["MessageId"], "body": m["Body"],
                          "group": m["Attributes"]["MessageGroupId"]})
            sqs.delete_message(QueueUrl=producer_h.QUEUE_URL, ReceiptHandle=m["ReceiptHandle"])


def as_lambda_event(messages):
    return {"Records": [{"messageId": m["messageId"], "body": m["body"]} for m in messages]}


def message(msg_id, data):
    return {"messageId": msg_id, "body": data if isinstance(data, str) else json.dumps(data)}


def run_producer(monkeypatch, data):
    monkeypatch.setattr(producer_h.gbfs, "fetch_json", lambda url, timeout=10: data)
    return producer_h.handler({}, None)


# ---------- producer ----------

def test_producer_sends_valid_stations_and_skips_invalid(aws, monkeypatch):
    result = run_producer(monkeypatch, feed(make_station("1"), make_station("2"), make_station("3", num_bikes_available=-5)))
    assert result == {"polled": 3, "valid": 2, "invalid": 1, "changed": 2, "failed": 0}
    records = read_queue()
    assert sorted(r["group"] for r in records) == ["1", "2"]  # MessageGroupId = station_id
    body = json.loads(records[0]["body"])
    assert "ingested_at_ms" in body and "feed_last_updated" in body


def test_producer_second_poll_only_sends_changes(aws, monkeypatch):
    run_producer(monkeypatch, feed(make_station("1", bikes=5), make_station("2", bikes=5)))
    result = run_producer(monkeypatch, feed(make_station("1", bikes=5), make_station("2", bikes=2)))
    assert result["changed"] == 1
    assert len(read_queue()) == 3  # 2 from the first poll + 1 change


def test_producer_keeps_failed_stations_for_retry(aws, monkeypatch):
    monkeypatch.setattr(producer_h, "send_to_queue", lambda records: {"2"})
    run_producer(monkeypatch, feed(make_station("1"), make_station("2")))
    snapshot = json.loads(boto3.client("s3").get_object(Bucket="test-bucket", Key=producer_h.SNAPSHOT_KEY)["Body"].read())
    assert "1" in snapshot and "2" not in snapshot  # station 2 will be sent again next minute


# ---------- consumer ----------

def test_consumer_writes_state_and_history(aws, monkeypatch):
    run_producer(monkeypatch, feed(make_station("1", bikes=0), make_station("2", bikes=7)))
    result = consumer_h.handler(as_lambda_event(read_queue()), None)
    assert result == {"batchItemFailures": []}

    state = boto3.resource("dynamodb").Table("test-state")
    empty = state.get_item(Key={"station_id": "1"})["Item"]
    full = state.get_item(Key={"station_id": "2"})["Item"]
    assert empty["bikes"] == 0 and "empty_since" in empty
    assert full["bikes"] == 7 and "empty_since" not in full

    history = boto3.resource("dynamodb").Table("test-history").scan()["Items"]
    assert len(history) == 2 and all("expires_at" in h for h in history)


def test_consumer_is_idempotent(aws, monkeypatch):
    run_producer(monkeypatch, feed(make_station("1")))
    event = as_lambda_event(read_queue())
    consumer_h.handler(event, None)
    consumer_h.handler(event, None)  # SQS can deliver the same message twice
    assert len(boto3.resource("dynamodb").Table("test-history").scan()["Items"]) == 1


def test_consumer_clears_empty_since_when_bikes_return(aws, monkeypatch):
    run_producer(monkeypatch, feed(make_station("1", bikes=0)))
    consumer_h.handler(as_lambda_event(read_queue()), None)
    run_producer(monkeypatch, feed(make_station("1", bikes=3)))
    consumer_h.handler(as_lambda_event(read_queue()[1:]), None)
    item = boto3.resource("dynamodb").Table("test-state").get_item(Key={"station_id": "1"})["Item"]
    assert item["bikes"] == 3 and "empty_since" not in item


def test_consumer_ignores_older_record_after_newer_one(aws):
    def rec(msg_id, bikes, ingested):
        return message(msg_id, {**make_station("1", bikes=bikes), "ingested_at_ms": ingested})
    consumer_h.handler({"Records": [rec("b", 9, 2000), rec("a", 1, 1000)]}, None)
    item = boto3.resource("dynamodb").Table("test-state").get_item(Key={"station_id": "1"})["Item"]
    assert item["bikes"] == 9


def test_consumer_skips_garbage_without_failing_batch(aws):
    bad = message("1", "not json")
    invalid = message("2", {"station_id": "1"})
    assert consumer_h.handler({"Records": [bad, invalid]}, None) == {"batchItemFailures": []}


def test_consumer_returns_failed_message_and_the_ones_after_it(aws, monkeypatch):
    run_producer(monkeypatch, feed(make_station("1"), make_station("2"), make_station("3")))
    records = read_queue()
    original = consumer_h.update_state

    def flaky(record):
        if record["station_id"] == "2":
            raise RuntimeError("DynamoDB throttled")
        return original(record)

    monkeypatch.setattr(consumer_h, "update_state", flaky)
    result = consumer_h.handler(as_lambda_event(records), None)
    order = [r["group"] for r in records]
    expected = [{"itemIdentifier": r["messageId"]} for r in records[order.index("2"):]]
    # FIFO: the failed message and everything after it go back to the queue
    assert result == {"batchItemFailures": expected}


# ---------- api ----------

def api_event(path, params=None, query=None, method="GET"):
    return {"rawPath": path, "pathParameters": params, "queryStringParameters": query,
            "requestContext": {"http": {"method": method}}}


def test_api_lists_stations_with_names_and_summary(aws, monkeypatch):
    run_producer(monkeypatch, feed(make_station("1", bikes=0), make_station("2", bikes=7)))
    consumer_h.handler(as_lambda_event(read_queue()), None)
    monkeypatch.setattr(api_h.gbfs, "fetch_json", lambda url, timeout=10: {"data": {"stations": [
        {"station_id": "1", "name": "Reforma", "lat": 19.4, "lon": -99.1, "capacity": 20}]}})

    resp = api_h.handler(api_event("/stations"), None)
    body = json.loads(resp["body"])
    assert resp["statusCode"] == 200
    assert body["summary"]["bikes_available"] == 7
    assert body["summary"]["empty_stations"] == 1
    reforma = next(s for s in body["stations"] if s["station_id"] == "1")
    assert reforma["name"] == "Reforma" and reforma["lat"] == 19.4


def test_api_history_and_validation(aws, monkeypatch):
    run_producer(monkeypatch, feed(make_station("1", bikes=4)))
    consumer_h.handler(as_lambda_event(read_queue()), None)

    ok = api_h.handler(api_event("/stations/1/history", {"station_id": "1"}, {"hours": "6"}), None)
    assert json.loads(ok["body"])["points"][0]["bikes"] == 4

    bad = api_h.handler(api_event("/stations/1/history", {"station_id": "1"}, {"hours": "999"}), None)
    assert bad["statusCode"] == 400
    assert api_h.handler(api_event("/nope"), None)["statusCode"] == 404
    assert api_h.handler(api_event("/health"), None)["statusCode"] == 200
    assert api_h.handler(api_event("/stations", method="POST"), None)["statusCode"] == 405


# ---------- alerts ----------

def put_state(station_id, empty_minutes_ago=None, **extra):
    item = {"station_id": station_id, "bikes": 0 if empty_minutes_ago else 5,
            "is_installed": True, "is_renting": True, **extra}
    if empty_minutes_ago:
        item["empty_since"] = int(time.time()) - empty_minutes_ago * 60
    boto3.resource("dynamodb").Table("test-state").put_item(Item=item)


def test_alerts_only_long_empty_stations_once(aws, monkeypatch):
    monkeypatch.setattr(alerts_h.gbfs, "fetch_json", lambda url, timeout=10: {"data": {"stations": []}})
    sent = []
    monkeypatch.setattr(alerts_h, "sns", lambda: type("S", (), {"publish": lambda self, **kw: sent.append(kw)})())

    put_state("1", empty_minutes_ago=45)   # should alert
    put_state("2", empty_minutes_ago=10)   # too recent
    put_state("3")                         # has bikes
    put_state("4", empty_minutes_ago=60, is_renting=False)  # station closed

    assert alerts_h.handler({}, None) == {"alerted": 1}
    assert "Station 1" in sent[0]["Message"]
    assert alerts_h.handler({}, None) == {"alerted": 0}  # no duplicate alert
