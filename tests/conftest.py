import os
import sys
import time

import boto3
import pytest
from moto import mock_aws

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

os.environ.update({
    "AWS_DEFAULT_REGION": "us-east-1",
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "SNAPSHOT_BUCKET": "test-bucket",
    "STATE_TABLE": "test-state",
    "HISTORY_TABLE": "test-history",
    "TOPIC_ARN": "",
})


def make_station(station_id="1", bikes=5, docks=10, **overrides):
    station = {
        "station_id": station_id,
        "num_bikes_available": bikes,
        "num_bikes_disabled": 0,
        "num_docks_available": docks,
        "num_docks_disabled": 0,
        "is_installed": 1,
        "is_renting": 1,
        "is_returning": 1,
        "last_reported": int(time.time()) - 60,
    }
    station.update(overrides)
    return station


@pytest.fixture
def aws():
    """Fake AWS (moto) with the same tables, queue, bucket and topic as Terraform creates."""
    with mock_aws():
        ddb = boto3.client("dynamodb")
        ddb.create_table(
            TableName="test-state",
            KeySchema=[{"AttributeName": "station_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "station_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        ddb.create_table(
            TableName="test-history",
            KeySchema=[
                {"AttributeName": "station_id", "KeyType": "HASH"},
                {"AttributeName": "ts", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "station_id", "AttributeType": "S"},
                {"AttributeName": "ts", "AttributeType": "N"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        queue_url = boto3.client("sqs").create_queue(
            QueueName="test-stations.fifo",
            Attributes={"FifoQueue": "true"},
        )["QueueUrl"]
        boto3.client("s3").create_bucket(Bucket="test-bucket")
        topic = boto3.client("sns").create_topic(Name="test-topic")["TopicArn"]
        os.environ["TOPIC_ARN"] = topic

        # Reset the cached clients so every test uses the fake AWS
        import alerts.handler as alerts_h
        import api.handler as api_h
        import consumer.handler as consumer_h
        import producer.handler as producer_h
        for mod in (producer_h, consumer_h, api_h, alerts_h):
            for attr in ("_sqs", "_s3", "_dynamodb", "_sns"):
                if hasattr(mod, attr):
                    setattr(mod, attr, None)
        alerts_h.TOPIC_ARN = topic
        producer_h.QUEUE_URL = queue_url
        api_h._info_cache.update({"loaded_at": 0, "index": {}})
        yield
