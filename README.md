# Ecobici Real-Time Data Pipeline

Serverless event-driven pipeline on AWS that ingests **live data from Mexico City's Ecobici bike-share stations every minute**, processes it through an SQS FIFO queue and Lambda, stores current state and history in DynamoDB, serves it through an API to a live map, and alerts when stations stay empty.

**Live dashboard:** `<add your CloudFront URL here>`

![Dashboard screenshot](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    GBFS[(Ecobici GBFS feed<br/>station_status.json)]
    EB1[EventBridge<br/>every 1 min] --> P[Lambda<br/>producer]
    GBFS --> P
    P <--> S3[(S3<br/>last snapshot)]
    P -->|only changed stations| K[[SQS FIFO queue<br/>group = station_id]]
    K --> C[Lambda<br/>consumer]
    C --> ST[(DynamoDB<br/>station state)]
    C --> H[(DynamoDB<br/>history · TTL 7 days)]
    K -. after 3 failed tries .-> DLQ[SQS FIFO DLQ]
    EB2[EventBridge<br/>every 5 min] --> A[Lambda<br/>alerts]
    ST --> A --> SNS[SNS email]
    ST --> API[Lambda API]
    H --> API
    APIGW[API Gateway<br/>HTTP API] --> API
    CF[CloudFront + S3<br/>dashboard] --> APIGW
    CW[CloudWatch metrics<br/>and alarms] --> SNS
```

| Step | What happens |
|---|---|
| **Producer** | Downloads the public GBFS feed, validates each station, and compares it with the previous poll (snapshot in S3). Only stations whose state changed are sent to an SQS FIFO queue with `MessageGroupId = station_id`, so each station's updates are processed in order. Messages SQS rejects are retried on the next poll. |
| **Consumer** | Re-validates every message, upserts the station's current state (ignoring out-of-order updates with a conditional write), and appends to a history table with a 7-day TTL. Uses `ReportBatchItemFailures`: if a message fails, it and the ones after it go back to the queue, so ordering is preserved. After 3 failed attempts a message moves to a FIFO dead-letter queue. Writes are idempotent, so redeliveries create no duplicates. |
| **Alerts** | Every 5 minutes it finds stations empty for more than 30 minutes and sends one SNS email. A conditional write guarantees each station is alerted only once. |
| **API + dashboard** | HTTP API (`/stations`, `/stations/{id}/history`, `/health`) feeding a Leaflet map on S3 + CloudFront (private bucket with Origin Access Control). |
| **Observability** | Custom metrics through CloudWatch Embedded Metric Format (stations polled/changed, invalid records, end-to-end latency), a CloudWatch dashboard, and alarms for consumer lag, DLQ messages, Lambda errors and "no data". |

## Engineering decisions

- **Change detection at the source.** Most stations don't change minute to minute, so the producer only sends changes. That cuts queue messages and DynamoDB writes, which is where the cost is.
- **SQS FIFO instead of Kinesis.** At this volume a FIFO queue gives per-station ordering (message groups), retries and a dead-letter queue with no fixed hourly cost. Kinesis would make sense for much higher throughput, multiple independent consumers or replaying data.
- **At-least-once delivery handled with idempotency.** History rows are keyed by `(station_id, ingested_at_ms)`, state updates are conditional and the producer sets a deduplication ID, so redeliveries are harmless.
- **Least-privilege IAM.** Each Lambda has its own role with only the actions and resources it needs.
- **No long-lived AWS keys in CI.** GitHub Actions assumes an IAM role through OIDC, restricted to this repo's `main` branch and pull requests.
- **Arm64 (Graviton) Lambdas.** Cheaper per GB-second than x86.

## Tech stack

Python 3.13 · AWS (SQS FIFO, Lambda, DynamoDB, S3, API Gateway, CloudFront, EventBridge, SNS, CloudWatch) · Terraform · GitHub Actions · pytest + moto · Leaflet

## CI/CD

| Event | Pipeline |
|---|---|
| Pull request | `pytest` (coverage must stay at or above 85%) → `terraform fmt`, `validate`, `plan` |
| Push to `main` | Tests → `terraform apply` → smoke test of `/health` |

## Run it locally

```bash
pip install -r requirements-dev.txt
pytest --cov=src                      # tests run against fake AWS (moto), no account needed
python scripts/local_dashboard.py     # dashboard with fake data on http://localhost:8000
```

## Results

<!-- Fill these with real numbers after a few days running (CloudWatch dashboard) -->
| Metric | Value |
|---|---|
| Stations monitored | [X] |
| Records ingested per day | [X] |
| Messages avoided by change detection | [X]% |
| End-to-end latency (p95) | [X] s |
| Monthly cost | ~$[X] USD |

## Deploy

See [docs/DEPLOY_GUIDE_ES.md](docs/DEPLOY_GUIDE_ES.md) (step-by-step guide, in Spanish).

## Data source

Public GBFS feed of Ecobici (Mexico City), operated by Lyft: `https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json`. Map tiles © OpenStreetMap contributors.
