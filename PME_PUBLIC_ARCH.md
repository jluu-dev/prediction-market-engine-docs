# Infrastructure & System Architecture Blueprint: Enterprise Event-Driven Intelligence Platform

## 1. System Deployment Architecture & Isolation Policy

- **Fast Path (Low-Latency Execution & Risk Engine):** Cloud-hosted co-located near primary data centers (`us-east-2`) on a dedicated, isolated node for low-latency WebSocket/REST execution (< 5ms internal loop).
- **Slow Path (Asynchronous NLP & Feature Engine):** Decoupled serverless worker invoking pay-per-token or free-tier cloud APIs. Outsources 100% of analytical compute to protect operational execution nodes.
- **Inter-Component State Bridge (Event Bus) [UPDATED]:** Asynchronous event streaming via a 9-topic Kafka-compatible message bus combining short-retention high-speed firehoses (`delete`) with log-compacted stateful profiles (`compact`), decoupling fast-path execution from slow-path intelligence, reconciliation, and telemetry workers.
- **Hot Operational State & Feature Store (Relational Storage):** Relational PostgreSQL storage for active state, rate limits, pre-trade positions, master entities, target state metrics, and historical precursor ledgers.
- **Metrics Calculation Engine:** Dedicated analytical calculation service performing deterministic point-in-time SQL rollups over precursor ledgers to compute domain-specific historical metrics directly onto active target entity records.
- **Asynchronous Operational Telemetry (Tri-Bot Framework):** Dedicated event-driven notification channels running off the event bus to avoid blocking critical execution paths:
  1. `Execution Alert Bot`: Consumes execution streams for real-time transaction placements, completions, and risk cap guardrail rejections.
  2. `Intelligence Telemetry Bot`: Consumes analytics and anomaly streams for text ingestion shifts, model scoring outputs, confidence ratings, and feature dumps.
  3. `System Monitoring Bot`: Consumes dead-letter queues (DLQ) and staging quarantine events for schema drift alerts, parsing fallback warnings, and API changelog updates.
- **Cold Path Analytics (Lakehouse Infrastructure):** Serverless batch backtesting & Delta Lake lakehouse storage for historical strategy evaluation.

---

## 2. Universal Data Ingestion Model (100% ELT Architecture)

To insulate execution pipelines from third-party API entropy and unannounced schema breaks, the architecture enforces a **strict Extract-Load-Transform (ELT) pattern** across all data venues and historical inputs:

### 1. Real-Time Data Ingestion (ELT: Load-Raw-Then-Parse)
* **Rationale:** Third-party data APIs frequently undergo structural updates, unannounced field renames, and dynamic grouping shifts. Direct unmarshaling on the wire risks dropping packets or breaking socket connections.
* **Pipeline:**
  1. **Load (Network Phase):** High-speed wire scrapers capture raw REST and WebSocket JSON payloads, publish raw ticks to telemetry firehoses, and dump raw envelopes directly into JSONB staging buffers. Ingestion processes execute zero business transformation on the critical path.
  2. **Transform, Upsert & Emit Lifecycle Events (Async & Reference Phase):** Worker routines and reference ingestion pipelines pull un-transformed JSONB rows, execute target resolution cascades, populate normalized operational and entity tables via idempotent `ON CONFLICT ... DO UPDATE` writes, transition staged records to `PROCESSED` or `QUARANTINED`, and publish post-commit canonical lifecycle events (`ENTITY_CREATED`, `STATUS_CHANGED`, `OUTCOME_RESOLVED`) with native provenance headers (`event_source`, `trigger_type`, `ingest_timestamp`, `idempotency_key`) to `core.metadata.events` keyed by `entity_id`.
  3. **Safety & Replayability:** If an upstream provider modifies payload schemas, wire scrapers continue recording raw records without downtime. Once downstream parsers are updated, historical raw JSONB staging rows can be reprocessed retroactively with 100% data continuity.

### 2. Historical Backlog & Baseline Ingestion
* **Rationale:** Historical precursor records require strict domain isolation to avoid cross-pollinating metadata across non-equivalent categories or disciplines.
* **Pipeline:** 
  1. **Bulk History Seeding:** Historical statistics and event tables are parsed into normalized ledger tables for baseline backtesting.
  2. **Master Entity Resolution:** Canonical entity matching services assign unique global entity identifiers and resolve baseline attributes.

---

## 3. Redpanda Stream Topology & State Profiles

To keep broker memory and disk utilization flat across long operational lifecycles while giving analytical workers instant stateful memory, the platform separates **high-speed firehose topics** (`cleanup.policy=delete`) from **log-compacted state profiles** (`cleanup.policy=compact`):

### Topic Manifest (Ordered by Pipeline Dependency)

| # | Topic Name | Cleanup Policy / Retention | Partition Key | Role & Upstream Source |
| :--- | :--- | :--- | :--- | :--- |
| **1** | `core.metadata.events` | `compact` (`zstd`) | `entity_id` | Master entity lifecycle and metadata status snapshots. |
| **2** | `telemetry.raw-ingress` | `delete` (24h, `zstd`) | `entity_id + stream_id` | High-throughput raw WebSocket / API event firehose. |
| **3** | `telemetry.transaction-tape` | `delete` (7d, `zstd`) | `transaction_id` | Append-only transactional event tape for volume and velocity tracking. |
| **4** | `analytics.anomaly-triggers` | `compact` (`zstd`) | `event_slug` | **Anomaly Trigger Profile** (derived from #3). Logs volume/velocity surges and cross-references intelligence matches to detect model blind spots or pipeline lag. |
| **5** | `analytics.signals-raw` | `delete` (7d, `zstd`) | `source_id` | Real-time unstructured text/data ingestion firehose processed by decoupled NLP/LLM workers. |
| **6** | `analytics.entity-profiles` | `compact` (`zstd`) | `event_slug` | **Log-Compacted State Profile** (derived from #5). Single rolling snapshot per entity containing milestones, weighted keyword entries, and time-decayed scores. |
| **7** | `execution.commands` | `delete` (24h–72h) | `order_id` | Internal orchestrator command and intent dispatch stream. |
| **8** | `execution.audit-trail` | `delete` (7d) / Postgres | `order_id` | Immutable execution confirmation and state transition audit log (persisted permanently via Archiver worker). |
| **9** | `system.alerts` | `delete` (7d) | `alert_id` | Real-time operational risk thresholds, guardrail breaches, and monitoring dispatches. |

---

## 4. Infrastructure Specs & Provider Cost Breakdown

| Component | Architecture / Deployment | Technical Specifications | Cost Target | Operational Role |
| :--- | :--- | :--- | :--- | :--- |
| **Fast-Path Engine** | Co-located Cloud Container | 2 vCPU (ARM), 0.5 GB RAM, High Bandwidth Network | Low-cost cloud node | 24/7 continuous WebSocket execution, REST API handling, pre-trade risk checks |
| **Alternative Execution Node** | Secondary Regional VPS | 1 vCPU, 1 GB RAM, NVMe Storage | Standard tier | Backup node or secondary regional interface |
| **Hot State & Operational DB** | Managed PostgreSQL | 1 GB Storage, 1 Node, Automated Backups | Managed free tier | Active orders, raw JSON staging buffers, target entity ledgers, tracking state |
| **Event Bus (Message Queue)** | Redpanda / Local Docker | Single-node Kafka-compatible streamer (C++/Seastar, zero JVM) | Serverless / Self-hosted | 9-topic asynchronous event transport & log-compacted state profiles (`analytics.entity-profiles`, `analytics.anomaly-triggers`) |
| **Slow-Path LLM Engine** | Decoupled Cloud API | Pay-per-token / Generous serverless quotas | Usage-based | Event-driven text parsing, continuous scoring, and anomaly surge reconciliation |
| **Tri-Bot Telegram Workers** | Asynchronous Event Workers | Event-driven notification dispatchers | Standard API tier | Real-time human-in-the-loop monitoring, prompt auditing, telemetry, and drift alerts |
| **In-Container NLP Baseline** | CPU-bound Transformer | Compact model (< 100 MB memory footprint) | Embedded compute | Fallback zero-API lexical sentiment scoring directly in execution container |
| **Local Dev LLM Engine** | Local Development Container | Local open-weight models | Development host | Used *strictly on-demand* during local testing; never run continuously in production |
| **Cold Analytics Engine** | Serverless Lakehouse Engine | Distributed batch compute (Serverless auto-sleep) | Serverless free tier | Strategy backtesting, historical tick analysis, slippage modeling |
| **Cold Storage** | Object Storage / Parquet | High-durability S3-compatible storage | Standard free tier | Raw tick logs, historical raw JSON payloads, execution archives |

---

## 5. Operational Performance & Latency Targets

- **Target Latency SLAs:**
  - **Fast-Path Pre-Trade Risk & Execution:** `< 5ms`
  - **Inter-Component Event Bus Transport:** `< 5ms`
  - **End-to-End NLP Sentiment Loop:** `300ms – 2000ms` (Dominated by cloud LLM inference time)
  - **Asynchronous Telemetry Delivery:** `< 500ms` (100% decoupled from critical execution path)

---

## 6. Feature Store Design & Data Enrichment

> **Intellectual Property Notice:** Specific quantitative strategy formulations, signal weighting formulas, feature vector definitions, and proprietary alpha models are intentionally excluded from this document. The patterns below describe the structural data engineering and system architecture capabilities only.

- **Entity & Ledger Decoupling:** Relational database design strictly decouples transactional exchange tables (order books, executions, positions), master entities, target tracking entries, and granular historical ledgers.
- **Point-in-Time Metrics Calculation:** Evaluates historical entity performance strictly filtered by prior temporal bounds ($T_{\text{historical}} < T_{\text{target}}$). Computed metrics are written directly to entity feature records to provide zero-latency reads during live execution loops.
- **Dynamic Monitoring & Tracking Tiers:** Target entities maintain priority status via dynamic tracking tiers and promotion timestamps, providing an audit trail for when candidates transition to active watch lists.

---

## 7. Infrastructure Directives & Compute Optimization

- **Offloaded Slow-Path Compute:** Decouple continuous analytical or text processing logic from primary execution nodes. Outsource non-deterministic compute tasks to serverless endpoints.
- **Process & Resource Isolation:** Prevent co-location of analytical processing engines on execution nodes to eliminate out-of-memory risks and CPU starvation on critical order loops.
- **Event-Driven Execution:** Trigger analytical subroutines strictly via incoming event topics or webhooks during volume/news surges; avoid continuous background polling on tick loops.
- **Hot Database Lifecycle Management & Archiver [UPDATED]:** A lightweight Go Archiver worker consumes transactional topics, commits permanent records to relational audit tables, and commits offsets back to Redpanda. Retention windows on high-velocity topics remain short so Redpanda purges segments aggressively while state profiles stay flat via log compaction. Retain only active operational state, un-parsed staging buffers, and target metadata in primary relational storage.

---

## 8. Schema Drift Detection & Quarantine Architecture

### Threat Definition & Ingestion Surface
Schema drift occurs when external API providers update payload structures without API version updates (e.g., field renames, type conversions, missing keys, or array structural shifts).

### Five-Tier Architectural Defense & Alerting

1. **Tier 1: ELT Staging Isolation (`raw_payload JSONB`):**
   Incoming raw network responses are persisted directly into JSONB staging tables prior to parsing. Ingestion routines never fail due to downstream unmarshaling errors.
2. **Tier 2: Defensive Candidate Resolution Cascade:**
   Parsers evaluate incoming entity metadata via a strict priority cascade (e.g., `Explicit Title` $\rightarrow$ `Short Title` $\rightarrow$ `URL Slug Extraction`).
3. **Tier 3: Quarantine & Real-Time Telemetry Alerts:**
   If a payload fails schema validation or produces an unresolved target entity, the record is flagged as `QUARANTINED` in hot storage. A system alert is dispatched to telemetry channels with the staging ID and raw payload context.
4. **Tier 4: Exchange API Notice Watchdog:**
   A background monitoring process regularly polls developer feeds, RSS endpoints, and corporate action releases for API deprecation notices, triggering automated summaries.
5. **Tier 5: Cold Storage Preservation & Replay:**
   Lakehouse pipelines consume raw payload envelopes directly. Structural API changes do not interrupt cold storage pipelines, allowing historical schema re-parsing after downstream code updates are deployed.

---

## 9. System Architecture & Telemetry Data Flow

```text
+---------------------------------------------------------------------------------+
|                         EXTERNAL DATA FEEDS & VENUES                            |
|            (WebSockets, REST Data Interfaces & Execution Endpoints)             |
+-------------------------------+---------------------------------+---------------+
                                |                                 ^
                                | Ticks & Market Data In          | Orders Out
                                v                                 |
+---------------------------------------------------------------------------------+
|               GO FAST-PATH INGESTION & EXECUTION ENGINE (/cmd & /internal)      |
|                                                                                 |
|  +---------------------------+    +------------------------------------------+  |
|  | Market Data               |    | Risk Management Guardrail Engine         |  |
|  | Ingestion Services        |    |   ---> Execution Order Router            |  |
|  +-------------+-------------+    +----+--------------------------------+----+  |
+----------------|-----------------------|--------------------------------|-------+
                 |                       ^                                |
                 | 1. Publishes Ticks,   | 4. Consumes Approved           | 5. Publishes
                 |    Tape & Triggers    |    Signals & State             |    Commands & Audit
                 v                       |                                v
+---------------------------------------------------------------------------------+
|                       REDPANDA EVENT BUS (9-TOPIC TOPOLOGY)                     |
|                                                                                 |
|  • [Metadata/Tape]  core.metadata.events (compact) · telemetry.raw-ingress      |
|                     telemetry.transaction-tape                                  |
|  • [Profiles]       analytics.anomaly-triggers (compact)                        |
|                     analytics.entity-profiles (compact)                         |
|  • [Signals]        analytics.signals-raw (7d firehose)                         |
|  • [Exec & Risk]    execution.commands · execution.audit-trail · system.alerts  |
+----------------+-----------------------+------------------------+---------------+
                 |                       ^                        |
                 | 2. Consumes Ticks     | 3. Publishes           | Consumes
                 |    & Triggers         |    Scored Signals      | Profiles/Execs
                 v                       |                        v
+----------------------------------------+   +------------------------------------+
|  SLOW-PATH ANALYTICS & NLP SCORING     |   |  TELEMETRY & ALERTING BOTS         |
|                                        |   |                                    |
|  +----------------------------------+  |   |  • Intelligence Bot (Bot 2):       |
|  | Entity Metrics &                 |  |   |    NLP Scoring & Surge Alerts      |
|  | Surge Reconciliation             |  |   |    ---> Channel (#intelligence)    |
|  +----------------+-----------------+  |   |                                    |
|                   |                    |   |  • Execution & System Bot:         |
|                   v                    |   |    Bot 1: Executions               |
|  +----------------------------------+  |   |    Bot 3: Schema Drift & Alerts    |
|  | NLP Sentiment &                  |--+   |    ---> Channel (#execution/#alerts)|
|  | State Aggregator                 |      |                                    |
|  +----------------+-----------------+      +------------------------------------+
+-------------------|-------------------------------------------------------------+
                    |
                    | (Go Archiver Worker + ELT Staging)
                    v
+---------------------------------------------------------------------------------+
|          HOT OPERATIONAL STATE & RELATIONAL FEATURE STORE (PostgreSQL 16)       |
|                                                                                 |
|  • ELT Staging:         Raw Event Buffers (JSONB Staging Isolation)             |
|  • Canonical & Entity:  Master Entity Registry · Active Target Entities         |
|  • Historical Ledgers:  Domain Precursor Event Records                          |
|  • Audit & State:       Operational Order State · Positions · Execution Audit   |
+---------------------------------------------------------------------------------+
```

## 10. Stream Ingestion Integrity & Event Idempotency

### Deterministic Event Provenance (Stream Notation)
- **Problem:** When multiple fast-moving API sources or webhooks hit the system asynchronously, operational database states undergo atomic `UPSERT` overwrites. Relying solely on hot storage state drops interim sub-millisecond price movements and audit context.
- **Architectural Solution:** To guarantee auditability and replayability for downstream backtesting engines, all significant external events, entity lifecycle transitions, and trigger points inject explicit metadata into the event stream (`core.metadata.events`, `telemetry.transaction-tape`, and `telemetry.raw-ingress`) strictly after relational state commits:
  - **Contextual Message Headers:** Native key-value message headers (`event_source`, `trigger_type`, `ingest_timestamp`, `idempotency_key`) attached to message envelopes without modifying core payload structures.
  - **Control/Marker Events:** Explicit delimiter messages published to mark boundaries (e.g., `SNAPSHOT_MARKER` / `TRIGGER_MARKER`) capturing exact market state at the moment analytical pipelines activate.

### Semantic Deduplication & Idempotency Controls
- **Problem:** Multiple news and wire services frequently report the same underlying breaking news event staggered across 1-to-3 minute windows. Evaluating each hit in isolation risks false multi-trigger cascades, unintended order doubling, or resting limit order thrashing.
- **Architectural Solution:** The analytical consumer enforces a strict idempotency and cooldown layer prior to invoking external processing APIs or triggering downstream order flows:
  - **Semantic Fuzzy Hashing (SimHash / MinHash):** Evaluates incoming text against recent content fingerprints to recognize when disparate headlines convey the same fundamental story (e.g., 98% semantic similarity match), filtering duplicates.
  - **Short-Term Fingerprint Cache:** Stores active semantic fingerprints with a rolling temporal Time-To-Live (TTL) to drop recurring wire repeats at zero API cost.
  - **Per-Target Event Cooldown Locks:** Once a valid trigger fires an automated order sequence on a specific contract, a temporal state lock prevents subsequent triggers from compounding exposure within a defined cooldown window. Dropped duplicate events emit audit markers to the event bus for full traceability.

---

## 11. Architectural Decision Log (ADR)

| Date | Decision | Rationale & Trade-offs |
| :--- | :--- | :--- |
| **2026-11-12** | **Adopt 9-Topic Redpanda Topology** | Replaced generic draft streams with domain-separated topics (`core.metadata.events`, `telemetry.raw-ingress`, `telemetry.transaction-tape`, `analytics.anomaly-triggers`, `analytics.signals-raw`, `analytics.entity-profiles`, `execution.commands`, `execution.audit-trail`, `system.alerts`) to isolate backpressure and retention policies. |
| **2026-11-12** | **Log-Compacted State Profiles (`analytics.entity-profiles`)** | Long-running operational cycles bloat LLM context windows and broker disk if scanned raw. Compaction keyed by `event_slug` guarantees a single flat JSON snapshot per target containing milestones, weighted signals, and time-decayed scores. |
| **2026-11-12** | **Go Archiver & Aggressive Broker Purging** | High-velocity transactional topics use short broker retention (24h–7d) while a lightweight Go Archiver worker persists permanent audit records to PostgreSQL, keeping broker RAM and disk footprints minimal. |
| **2026-11-25** | **Modular Multi-Vertical Ingestion Strategy** | Decoupled core ELT orchestration and relational persistence from domain-specific parsing via a pluggable strategy interface, enabling new verticals without modifying core ingestion or streaming code. |
| **2026-12-05** | **Post-Commit Metadata Event Publishing & Header-Aware Consumption** | Decoupled event emission behind a publisher interface so canonical lifecycle events publish to `core.metadata.events` (compacted, `zstd`, keyed by `entity_id`) strictly after relational state commits, utilizing idempotent broker delivery and native message headers for provenance and deduplication. |