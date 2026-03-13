# Snowflake + External Decision Engines: Reference Architecture

Best practices and reference architectures for connecting Snowflake with external decision engines running in containerized environments, serving low-latency features via Hybrid Tables or Snowflake Postgres.

---

## Option 1: Online Feature Tables/Hybrid Tables (Snowflake-native)

Online Feature Tables use Hybrid tables in the background to provide single-to-double digit millisecond point lookups via an embedded row-store, while living inside Snowflake.

### Architecture

```
┌─────────────────────┐       HTTPS (SQL API / REST)         ┌──────────────────────┐
│  Decision Engine    │ ◄──────────────────────────────────► │  Snowflake Online    │
│  (CONTAINER)        │    point lookups by key              │  Feature Tables/     │
│                     │    p99 < 50ms for key lookups        │  Hybrid Tables       │
└─────────────────────┘                                      └──────────────────────┘
         ▲                                                            ▲
         │                                                            │
    feature request                                          batch ETL / streams
    from upstream                                            populate features
```
## APIs for Feature Serving

### Snowflake SQL API

The SQL API (`/api/v2/statements`) is a REST interface for executing SQL statements over HTTPS. It is the primary way to query Hybrid Tables or Online Feature Tables from external containers.

```
POST https://<account>.snowflakecomputing.com/api/v2/statements

{
  "statement": "SELECT * FROM my_online_feature_table WHERE id = ?",
  "timeout": 60,
  "database": "MY_DB",
  "schema": "MY_SCHEMA",
  "warehouse": "MY_WH",
  "bindings": { "1": { "type": "TEXT", "value": "customer_123" } }
}
```

Key characteristics:
- Supports bind variables, async execution, and multi-statement requests.
- Protected by network policies on the account.
- Auth via OAuth tokens or key-pair JWT.
- Results are returned in partitions; use `GET /api/v2/statements/{statementHandle}` to poll or fetch additional partitions.

### Best Practices

- **Use hybrid tables for the feature-serving layer only.** Keep analytical/transformation workloads on standard tables; materialize the final feature vectors into hybrid tables.
- **Primary key design matters.** Hybrid tables require a primary key and serve fast reads on that key. Design keys around your lookup pattern (e.g., `customer_id`, `device_id`).
- **Access via the Snowflake SQL API** (`/api/v2/statements`) with key-pair auth for lowest-overhead programmatic access from containers.
- **Secondary indexes.** Add them for any non-PK lookup patterns. Hybrid tables support secondary indexes updated synchronously on writes.
- **Consistency.** Hybrid tables are ACID-compliant with row-level locking and support single-row upserts for real-time feature updates.
- **Constraints are enforced.** PRIMARY KEY, UNIQUE, and FOREIGN KEY constraints are all enforced, unlike standard tables.
- **Keep feature tables fresh** using [Dynamic Tables](https://docs.snowflake.com/en/user-guide/dynamic-tables-about) with a target lag (e.g., 1 minute) to continuously materialize features from analytical tables into hybrid tables.


### When to Pick This

You want simple and zero etl integration with offline and online feature stores, your decision engine can tolerate ~5-10ms network round trips, and you value operational simplicity over driver flexibility.

### Documentation
- [CREATE ONLINE FEATURE TABLE (SQL Reference)](https://docs.snowflake.com/en/sql-reference/sql/create-online-feature-table)
- [Create and Serve Online Features (Python API)](https://docs.snowflake.com/en/developer-guide/snowflake-ml/feature-store/create-and-serve-online-features-python)
- [Hybrid Tables Overview](https://docs.snowflake.com/en/user-guide/tables-hybrid)
- [CREATE HYBRID TABLE SQL Reference](https://docs.snowflake.com/en/sql-reference/sql/create-hybrid-table)
- [Evaluate Cost for Hybrid Tables](https://docs.snowflake.com/en/user-guide/tables-hybrid-cost)
- [Hybrid Table Pricing Simplification (Mar 2026)](https://docs.snowflake.com/en/release-notes/2026/other/2026-03-02-hybrid-tables-pricing)
- [Snowflake SQL API](https://docs.snowflake.com/en/developer-guide/sql-api/index)

---

## Option 2: Snowflake Postgres (wire-compatible)

Snowflake Postgres provides a PostgreSQL-compatible interface backed by Snowflake-managed infrastructure. Your decision engine can use any standard Postgres driver (libpq, psycopg2, JDBC pg driver, etc.).

### Architecture

```
┌──────────────────────┐                                        ┌──────────────────────┐
│  Snowflake           │        pg_lake (Iceberg sync)          │  Snowflake Postgres  │
│  (offline features)  │ ──────────────────────────────────────► │  (online feature db) │
│                      │   offline → online feature pipeline     │                      │
│  Dynamic Tables /    │                                        │  low-latency lookups │
│  Standard Tables     │                                        │                      │
└──────────────────────┘                                        └──────────────────────┘
                                                                         ▲
                                                                         │
                                                                  Postgres wire
                                                                  protocol (5432)
                                                                         │
                                                                         ▼
                                                                ┌──────────────────────┐
                                                                │  Decision Engine     │
                                                                │  (K8s / ECS / etc.)  │
                                                                │  standard pg driver  │
                                                                │  PgBouncer pooling   │
                                                                └──────────────────────┘
```

### Best Practices

- **Connection pooling is critical.** Use PgBouncer (built-in via `pgbouncer:default_pool_size` setting) or your framework's pool. Decision engines are high-concurrency; Postgres instances have connection limits.
- **Leverage prepared statements.** The Postgres extended query protocol with prepared statements avoids repeated parse overhead for repeated feature lookups.
- **Network proximity.** Deploy containers in the same cloud region as your Snowflake account to minimize round-trip latency.
- **Use PrivateLink** for secure, low-latency connectivity without traversing the public internet.
- **Right-size your instance.** Choose Burstable for dev/test, Standard for general workloads, or Memory-optimized for large indexes and memory-intensive queries.
- **High availability.** Enable `HIGH_AVAILABILITY = TRUE` for production workloads (requires STANDARD or HIGHMEM instance families).
- **Use `pg_lake`** for hybrid access if you also want to query Iceberg/analytical data through the same Postgres interface.
- **Token authentication.** Use `AUTHENTICATION_AUTHORITY = POSTGRES_OR_SNOWFLAKE` to enable short-lived Snowflake access tokens for service-to-service auth.

### Instance Sizes

| Tier | Sizes | Cores | Memory | Max Storage | HA Support |
|---|---|---|---|---|---|
| **Burstable** | BURST_XS, BURST_S, BURST_M | 2 | 1-4 GB | 100 GB | No |
| **Standard** | STANDARD_M to STANDARD_24XL | 1-96 | 4-384 GB | 65 TB | Yes |
| **Memory-optimized** | HIGHMEM_L to HIGHMEM_48XL | 2-192 | 16 GB - 1.5 TB | 65 TB | Yes |

### Limitations

- Burstable instances have CPU credits that can be depleted under sustained load, causing rate limiting.
- A network policy must be attached before the instance can accept connections.
- Available in selected AWS and Azure regions.

### When to Pick This

You are more comfortable with Postgres tooling and operational patterns.

### Documentation

- [Snowflake Postgres Overview](https://docs.snowflake.com/en/user-guide/snowflake-postgres/overview)
- [Creating a Snowflake Postgres Instance](https://docs.snowflake.com/en/user-guide/snowflake-postgres/postgres-create-instance)
- [Snowflake Postgres Instance Sizes](https://docs.snowflake.com/en/user-guide/snowflake-postgres/postgres-instance-sizes)
- [Snowflake Postgres Cost Evaluation](https://docs.snowflake.com/en/user-guide/snowflake-postgres/postgres-cost)
- [Snowflake Postgres Networking](https://docs.snowflake.com/en/user-guide/snowflake-postgres/postgres-networking)
- [Snowflake Postgres Server Settings](https://docs.snowflake.com/en/user-guide/snowflake-postgres/postgres-server-settings)
- [CREATE POSTGRES INSTANCE SQL Reference](https://docs.snowflake.com/en/sql-reference/sql/create-postgres-instance)

---

## Pricing

### Hybrid Tables Pricing

As of March 1, 2026, Snowflake [simplified hybrid table pricing](https://docs.snowflake.com/en/release-notes/2026/other/2026-03-02-hybrid-tables-pricing). Hybrid tables are now billed on **two categories** (previously three):

| Billing Category | How It Works |
|---|---|
| **Hybrid table storage** | Flat monthly rate per GB for data stored in the row-store. This is more expensive than standard Snowflake storage. The columnar copy in object storage is not billed. Time Travel data is billed at standard storage rates. See [Table 3(b) in the Snowflake Service Consumption Table](https://www.snowflake.com/legal-files/CreditConsumptionTable.pdf). |
| **Virtual warehouse compute** | Standard warehouse credit consumption for queries against hybrid tables. Same rates as standard tables (e.g., X-Small = 1 credit/hr, Small = 2, Medium = 4, Large = 8, etc.). |


**Cost optimization tips:**
- Right-size your warehouse for the lookup workload (X-Small or Small is often sufficient for point lookups).
- Warehouse auto-suspend at 60 seconds to avoid idle compute charges.
- Monitor via `HYBRID_TABLE_USAGE_HISTORY` for historical consumption data.

### Snowflake Postgres Pricing

Snowflake Postgres is billed on **thwo categories**:

| Billing Category | How It Works |
|---|---|
| **Instance compute** | Based on the `COMPUTE_FAMILY` chosen for the instance. Metered on a **credits per hour** basis. Larger instance sizes consume more credits per hour. The instance runs continuously while in READY state (similar to an always-on VM). See the [Snowflake Service Consumption Table](https://www.snowflake.com/legal-files/CreditConsumptionTable.pdf) for per-size rates. |
| **Instance storage** | Flat monthly rate per TB for allocated storage across all instances. Metered on a byte-month basis. Storage is billed on the allocated amount, not the used amount. | |

**Cost optimization tips:**
- Use **Burstable instances** (BURST_XS/S/M) for development and intermittent workloads to minimize compute costs.
- Disable **High Availability** (`HIGH_AVAILABILITY = FALSE`) on non-production instances.
- **Suspend instances** when not in use to stop compute charges (`ALTER POSTGRES INSTANCE ... SUSPEND`).
- Right-size storage; you can increase/decrease later via `ALTER POSTGRES INSTANCE`.

### Pricing Comparison at a Glance

| Factor | Hybrid Tables | Snowflake Postgres |
|---|---|---|
| **Compute model** | Pay-per-query (warehouse credits, per-second billing with 60s minimum) | Always-on instance (credits/hour while running) |
| **Storage model** | Per-GB/month (row-store rate, higher than standard) | Per-TB/month (allocated storage) |
| **Idle cost** | Zero (warehouse auto-suspends) | Continuous unless instance is suspended |
| **Best cost profile** | Bursty, intermittent lookups | Sustained, high-throughput workloads |
| **Credit pricing** | ~$2-4/credit depending on Snowflake edition and region | Same credit system, rates in Consumption Table |

For exact per-unit pricing, refer to the [Snowflake Service Consumption Table](https://www.snowflake.com/legal-files/CreditConsumptionTable.pdf) and the [Snowflake Pricing Calculator].

---

## Online Feature Tables

Online feature tables provide a managed path from offline feature pipelines (Dynamic Tables or views) to low-latency online serving backed by Hybrid Tables. They are the recommended way to serve pre-computed features to external decision engines.

### SQL Interface

```sql
CREATE ONLINE FEATURE TABLE my_online_feature_table
  PRIMARY KEY (ID)
  TIMESTAMP_COLUMN = 'TS'
  TARGET_LAG = '30 seconds'
  WAREHOUSE = MY_WAREHOUSE
FROM MY_SOURCE_DYNAMIC_TABLE;
```

- The source must be a **Dynamic Table** or a **view**.
- `TARGET_LAG` controls maximum staleness of the online copy.
- `REFRESH_MODE` can be `AUTO`, `FULL`, or `INCREMENTAL` (default `AUTO`).
- When multiple rows share the same primary key, the row with the most recent `TIMESTAMP_COLUMN` value wins.
- Requires `CREATE ONLINE FEATURE TABLE` privilege on the schema and `USAGE` on the warehouse.

### Python API (Feature Store)

```python
from snowflake.ml.feature_store import FeatureStore, FeatureView, Entity, CreationMode
from snowflake.ml.feature_store.feature_view import OnlineConfig

online_config = OnlineConfig(enable=True, target_lag="30 seconds")

fv = FeatureView(
    name="MY_FV",
    entities=[entity],
    feature_df=my_df,
    timestamp_col="ts",
    refresh_freq="5 minutes",
    online_config=online_config,
)
fv = fs.register_feature_view(feature_view=fv, version="v1")
```

- `OnlineConfig(enable=True)` creates an online feature table behind the scenes.
- `target_lag` on the `OnlineConfig` controls the online table's freshness independently of the offline `refresh_freq`.
- Use `fs.update_feature_view(..., online_config=OnlineConfig(enable=False))` to drop the online table.

### Documentation

- [CREATE ONLINE FEATURE TABLE (SQL Reference)](https://docs.snowflake.com/en/sql-reference/sql/create-online-feature-table)
- [ALTER ONLINE FEATURE TABLE](https://docs.snowflake.com/en/sql-reference/sql/alter-online-feature-table)
- [DESCRIBE ONLINE FEATURE TABLE](https://docs.snowflake.com/en/sql-reference/sql/desc-online-feature-table)
- [Create and Serve Online Features (Python API)](https://docs.snowflake.com/en/developer-guide/snowflake-ml/feature-store/create-and-serve-online-features-python)
- [Use Online Feature Store in Production](https://docs.snowflake.com/en/developer-guide/snowflake-ml/feature-store/use-online-feature-store-in-production)
- [Snowflake Feature Store Overview](https://docs.snowflake.com/en/developer-guide/snowflake-ml/feature-store/overview)
- [Working with Feature Views](https://docs.snowflake.com/en/developer-guide/snowflake-ml/feature-store/feature-views)

---

## APIs for Feature Serving

### Snowflake SQL API

The SQL API (`/api/v2/statements`) is a REST interface for executing SQL statements over HTTPS. It is the primary way to query Hybrid Tables or Online Feature Tables from external containers.

```
POST https://<account>.snowflakecomputing.com/api/v2/statements

{
  "statement": "SELECT * FROM my_online_feature_table WHERE id = ?",
  "timeout": 60,
  "database": "MY_DB",
  "schema": "MY_SCHEMA",
  "warehouse": "MY_WH",
  "bindings": { "1": { "type": "TEXT", "value": "customer_123" } }
}
```

Key characteristics:
- Supports bind variables, async execution, and multi-statement requests.
- Protected by network policies on the account.
- Auth via OAuth tokens or key-pair JWT.
- Results are returned in partitions; use `GET /api/v2/statements/{statementHandle}` to poll or fetch additional partitions.

#### Documentation

- [SQL API Overview](https://docs.snowflake.com/en/developer-guide/sql-api/index)
- [Introduction to the SQL API](https://docs.snowflake.com/en/developer-guide/sql-api/intro)
- [About the SQL API Endpoints](https://docs.snowflake.com/en/developer-guide/sql-api/about-endpoints)
- [Submitting Requests](https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests)
- [Handling Responses](https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses)
- [SQL API Reference](https://docs.snowflake.com/en/developer-guide/sql-api/reference)

### Snowflake REST API

The Snowflake REST API is a separate entity-model API for managing Snowflake objects (databases, schemas, warehouses, tasks, etc.) programmatically. It is useful for automating infrastructure around your feature-serving layer but is **not** the primary path for feature lookups.

#### Documentation

- [Snowflake REST API](https://docs.snowflake.com/en/developer-guide/snowflake-rest-api/snowflake-rest-api)

### Real-time Inference REST API (Model Serving)

If your decision engine needs to call an ML model hosted in Snowflake (via Snowpark Container Services), the Real-time Inference REST API provides HTTP endpoints for online model inference. Models are deployed from the Snowflake Model Registry as managed services with autoscaling.

```bash
curl -X POST "https://<service-endpoint>/predict" \
  -H 'Authorization: Snowflake Token="<pat_token>"' \
  -H 'Content-Type: application/json' \
  -d '{
    "dataframe_records": [
      {"customer_id": 101, "age": 32, "monthly_spend": 85.5}
    ]
  }'
```

Key characteristics:
- Deployed via `ModelVersion.create_service()` onto SPCS compute pools.
- Supports both public ingress endpoints and internal DNS for service-to-service calls.
- Auth via Programmatic Access Tokens (PAT), OAuth, or key-pair JWT.
- Accepts `dataframe_split` or `dataframe_records` input formats.

---

## Decision Matrix

| Requirement | Hybrid Tables | Snowflake Postgres |
|---|---|---|
| **Latency (p99)** | 5-10ms | 5-15ms |
| **Driver compatibility** | Snowflake drivers / SQL API | Any Postgres driver |
| **Operational complexity** | Low | Low-Medium |
| **Feature freshness** | Real-time (upsert) | Real-time (upsert) |
| **Idle cost** | None (auto-suspend) | Continuous (unless suspended) |
| **Best for** | Snowflake-native stacks | sustained workloads |
