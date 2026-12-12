# Event-Driven Prediction Market Data & Streaming Engine

Public system architecture, stream topology manifests, and design decision logs for an asynchronous, event-driven ingestion, state management, and risk/analytics platform targeting regulated prediction market venues (`Kalshi`, `Polymarket US`).

> **Intellectual Property & Repository Scope Notice:** This repository documents the system architecture, data contracts, schema drift defenses, and architectural decision records (`PME_PUBLIC_ARCH.md`). Core execution engines, quantitative feature weightings, scoring models, and exchange adapters reside in a restricted private repository.

---

## 🛠️ System Architecture

The platform is engineered around strict process isolation, Extract-Load-Transform (ELT) ingestion, and decoupled event streaming:

* **ELT Staging & Schema Drift Quarantine:** Asynchronous Go and Python ingestion pipelines capture raw REST and WebSocket payloads directly into PostgreSQL `JSONB` staging buffers (`PROCESSED` / `QUARANTINED`), insulating downstream relational models from upstream exchange API changes and enabling deterministic historical replay.
* **9-Topic Redpanda Event Bus Topology:** Separates short-retention high-throughput firehoses (`cleanup.policy=delete`, `zstd`) from log-compacted stateful entity profiles (`cleanup.policy=compact`, `zstd`), publishing post-commit canonical lifecycle events (`ENTITY_CREATED`, `STATUS_CHANGED`, `OUTCOME_RESOLVED`) with native provenance headers (`idempotency_key`, `ingest_timestamp`, `event_source`) following atomic PostgreSQL `ON CONFLICT` upserts.
* **Hot / Slow / Cold Compute Isolation:** Decouples low-latency fast-path ingestion and pre-trade risk guardrails (`< 5ms`) from asynchronous slow-path analytical workers, a tri-bot Telegram operational telemetry framework, and serverless Parquet/Delta Lake historical backtesting.
* **Point-in-Time Feature Store & Audit Integrity:** Enforces strict temporal bounds ($T_{\text{historical}} < T_{\text{target}}$) across relational precursor ledgers to prevent look-ahead bias, paired with semantic deduplication (SimHash/MinHash) and immutable PostgreSQL audit archiving.

---

## 🧭 Core Design Principles

* **Zero In-Flight Mutation:** Raw exchange payloads land untouched in PostgreSQL `JSONB` buffers prior to relational normalization, guaranteeing lossless auditability and deterministic reprocessing across schema versions.
* **Post-Commit Event Sourcing:** Downstream Redpanda lifecycle events are emitted strictly after atomic PostgreSQL `ON CONFLICT` commits succeed, preventing ghost states and ensuring idempotent consumer recovery.
* **Strict Temporal & Process Isolation:** Historical backtesting enforces hard point-in-time boundaries to eliminate look-ahead bias, while hot-path ingestion remains physically decoupled from slow-path analytical and NLP workloads.

---

## 📊 Implementation Status

| Layer / Component | Status | Stack |
| :--- | :--- | :--- |
| **Relational Schema & ELT `JSONB` Staging** | Implemented | PostgreSQL 16, SQL |
| **Modular Multi-Vertical Reference Ingestion** | Implemented | Go, Python 3.12 |
| **Post-Commit Lifecycle Producer / Consumer (`core.metadata.events`)** | Implemented | Redpanda (`franz-go`), Zstd |
| **Live Exchange WebSocket & REST Market Data Feeds** | Implemented / In Active Integration | Go, WebSockets, REST |
| **Point-in-Time Rollups, Slow-Path NLP/LLM Scoring & Risk Guardrails** | Architected / Phased Buildout | Python, Serverless LLM APIs, Telegram Bot API |

---

## 📂 Repository Contents

* [`PME_PUBLIC_ARCH.md`](./PME_PUBLIC_ARCH.md) — Complete infrastructure blueprint covering deployment isolation, 9-topic Redpanda stream topology, 5-tier schema drift defense, idempotency controls, and Architectural Decision Log (ADR).