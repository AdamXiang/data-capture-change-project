# Realtime CDC Pipeline: PostgreSQL → Debezium → Kafka

![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.9%2B-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14-4169E1?logo=postgresql&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium-2.2-FF0000)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.4.0-231F20?logo=apachekafka&logoColor=white)

A production-inspired **Change Data Capture (CDC)** infrastructure that streams row-level database mutations — including hard deletes and field-level deltas — into Kafka in real time, using log-based replication to achieve near-zero impact on the source database.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Key Design Decisions](#key-design-decisions)
- [Prerequisites](#prerequisites)
- [Setup & Installation](#setup--installation)
- [Usage Guide](#usage-guide)
- [Project Structure](#project-structure)
- [Roadmap](#roadmap)

---

## Architecture Overview

```
┌─────────────────────┐
│   Python + Faker    │  Simulates financial transaction data
└────────┬────────────┘
         │ INSERT / UPDATE / DELETE
         ▼
┌─────────────────────┐
│   PostgreSQL 14     │  wal_level=logical
│   financial_db      │  REPLICA IDENTITY FULL
└────────┬────────────┘
         │ Write-Ahead Log (WAL)
         ▼
┌─────────────────────┐
│  Debezium 2.2       │  PostgreSQL Connector (pgoutput plugin)
│  Kafka Connect      │  decimal.handling.mode: string
└────────┬────────────┘
         │ Structured CDC Events (before + after payload)
         ▼
┌─────────────────────┐
│   Apache Kafka      │  Topic: cdc.public.transactions
│   Control Center    │  Visual monitoring at localhost:9021
└────────┬────────────┘
         │
         ▼ (Planned)
┌─────────────────────┐
│   Elasticsearch     │  Real-time full-text search layer
└─────────────────────┘
```

Every CDC event published to Kafka carries a structured payload with the complete row state **before and after** the change:

```json
{
  "payload": {
    "before": {
      "transaction_id": "30dd56cd-...",
      "amount": "720.30",
      "currency": "USD"
    },
    "after": {
      "transaction_id": "30dd56cd-...",
      "amount": "820.30",
      "currency": "USD"
    },
    "op": "u"
  }
}
```

---

## Key Design Decisions

### 1. Log-based CDC vs. Timestamp Polling

This project uses **log-based CDC** (reading PostgreSQL's WAL) rather than the simpler timestamp polling pattern (`SELECT WHERE updated_at > ?`).

| | Log-based CDC (Debezium) | Timestamp Polling |
|---|---|---|
| **Captures Hard Deletes** | ✅ Yes | ❌ No |
| **DB Load** | Minimal (reads WAL as a replica) | High (repeated queries compete with OLTP) |
| **Latency** | Near real-time | Depends on poll interval |
| **Setup Complexity** | Higher | Lower |

The ability to capture `DELETE` events is non-negotiable for financial data pipelines. Debezium's approach of acting as a silent replica also means the CDC process never competes with production traffic for database resources.

### 2. `REPLICA IDENTITY FULL`

```sql
ALTER TABLE transactions REPLICA IDENTITY FULL;
```

By default (`REPLICA IDENTITY DEFAULT`), PostgreSQL's WAL only logs the Primary Key and the new values of changed columns on `UPDATE`. This leaves Debezium with no source for the pre-update row state, causing `before` to appear as `null` in the Kafka payload.

Setting `REPLICA IDENTITY FULL` forces PostgreSQL to write the **entire row** into the WAL on every change.

**Trade-off:** WAL size increases significantly in write-heavy workloads, as all column values are logged on every `UPDATE` regardless of how many fields changed. Enable this selectively — only for tables where full audit trails are a hard requirement.

### 3. `decimal.handling.mode: string`

PostgreSQL's `DECIMAL`/`NUMERIC` types do not map cleanly to JSON. Kafka Connect's JSON Converter defaults to serializing them as Base64-encoded bytes to guarantee lossless precision. This results in unreadable values in the Kafka topic.

Setting `decimal.handling.mode: string` in the Debezium connector config instructs Debezium to serialize decimals as human-readable strings (`"720.30"`), making them immediately consumable by downstream services without additional decoding.

> For production environments requiring strict schema governance, the recommended path is to replace the JSON Converter with **Schema Registry + Avro**.

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Apple Silicon users: ensure Rosetta 2 is enabled)
- Python 3.9+
- [uv](https://github.com/astral-sh/uv) (Python package manager)

> **Note for Apple Silicon (M1/M2/M3) users:** The Debezium image only provides `amd64` builds. The `platform: linux/amd64` flag is already set in `docker-compose.yml` — Docker Desktop will use Rosetta 2 to translate transparently.

---

## Setup & Installation

### Step 1: Clone the Repository

```bash
git clone https://github.com/your-username/data-capture-change-project.git
cd data-capture-change-project
```

### Step 2: Start the Infrastructure

```bash
docker compose up -d
```

Wait for all services to become healthy. You can monitor status with:

```bash
docker compose ps
```

Expected healthy services: `zookeeper`, `broker`, `postgres`, `debezium`, `debezium-ui`, `control-center`.

### Step 3: Install Python Dependencies

```bash
uv sync
```

### Step 4: Create the Table and Insert Sample Data

```bash
uv run python main.py
```

This script will:
1. Connect to `financial_db` on `localhost:5433`
2. Create the `transactions` table if it doesn't exist
3. Generate one synthetic transaction record and insert it

### Step 5: Apply the Audit Schema

Open a psql session and run the SQL scripts:

```bash
docker exec -it postgres psql -U postgres -d financial_db
```

Then inside psql:

```sql
\i /path/to/scripts.sql
```

Or copy and paste the contents of `scripts.sql` directly. This adds:
- `modified_by` and `modified_at` audit columns
- `REPLICA IDENTITY FULL` (enables complete `before` state in CDC events)
- `change_info` JSONB column with field-level delta tracking

### Step 6: Register the Debezium Connector

```bash
curl -i -X POST -H "Accept:application/json" \
  -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d '{
    "name": "postgres-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "plugin.name": "pgoutput",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "postgres",
      "database.password": "postgres",
      "database.dbname": "financial_db",
      "topic.prefix": "cdc",
      "decimal.handling.mode": "string"
    }
  }'
```

A `HTTP/1.1 201 Created` response confirms the connector was registered successfully.

### Step 7: Verify

- **Debezium UI:** [http://localhost:8080](http://localhost:8080) — confirm the connector status is `RUNNING`
- **Confluent Control Center:** [http://localhost:9021](http://localhost:9021) — navigate to Topics → `cdc.public.transactions` → Messages to inspect the CDC event stream

---

## Usage Guide

### Generating Continuous Test Data

To write more records into PostgreSQL and observe CDC events flowing into Kafka, re-run `main.py` multiple times or modify it to loop:

```bash
uv run python main.py
```

### Triggering an UPDATE Event

Connect to PostgreSQL and run an update:

```bash
docker exec -it postgres psql -U postgres -d financial_db
```

```sql
UPDATE transactions
SET amount = amount + 100
WHERE transaction_id = '<your-transaction-id>';
```

Navigate to Control Center and check the `cdc.public.transactions` topic. You should see a new message with a populated `before` field and an updated `after.amount`.

### Verifying Data in PostgreSQL

```bash
docker exec -it postgres psql -U postgres -d financial_db
```

```sql
-- Enable expanded display for wide tables
\x

-- View the most recent records
SELECT transaction_id, amount, change_info, modified_by, modified_at
FROM transactions
ORDER BY modified_at DESC NULLS LAST
LIMIT 5;
```

---

## Project Structure

```
.
├── docker-compose.yml   # Full infrastructure: Zookeeper, Kafka, Debezium,
│                        # PostgreSQL, Control Center
├── main.py              # Transaction data generator + PostgreSQL writer
├── scripts.sql          # Audit columns, REPLICA IDENTITY FULL,
│                        # change_info JSONB trigger
├── pyproject.toml       # Python project metadata and dependencies
└── uv.lock              # Locked dependency versions
```

---

## Roadmap

- [ ] **Kafka Sink Connector → Elasticsearch** — stream CDC events into a search index for real-time full-text search
- [ ] **Schema Registry + Avro** — replace JSON serialization with a versioned schema contract to eliminate type mapping ambiguity
- [ ] **Multi-column delta tracking** — extend the `change_info` trigger to cover all auditable columns, not just `amount`
- [ ] **Kafka Streams / Flink consumer** — move field-level delta computation out of the DB trigger and into a dedicated stream processing layer

---
## Acknowledgments

* CodeWithYu for providing this amazing [project tutorial](https://www.youtube.com/watch?v=IocW3KnMFyI) | [Linkedin](https://www.linkedin.com/in/yusuf-ganiyu-b90140107/)

---
## References

- [Debezium PostgreSQL Connector Documentation](https://debezium.io/documentation/reference/2.2/connectors/postgresql.html)
- [PostgreSQL WAL Level Documentation](https://www.postgresql.org/docs/14/runtime-config-wal.html)
- [PostgreSQL REPLICA IDENTITY](https://www.postgresql.org/docs/14/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY)
- Tutorial: [Realtime Change Data Capture Streaming | End to End Data Engineering Project](https://www.youtube.com/watch?v=your-link)
