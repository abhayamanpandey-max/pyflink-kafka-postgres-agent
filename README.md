# Enterprise Multi-Sink Data Engineering AI Agent (PyFlink + Kafka + PostgreSQL)

## 1. Project Overview
This project presents a containerized, real-time data streaming, cleaning, and storage pipeline engineered using Google's **Agent Development Kit (ADK)** frameworks and **Vibe Coding** inside the **Antigravity IDE**. 

Operating under the architectural principle of **Agent = Model + Harness**, the agent interpreted high-level natural language intent to construct, deploy, and validate a streaming pipeline. The system intercepts raw, unstructured transaction logs from an asynchronous message broker, applies strict parsing/anonymization rules, and simultaneously mirrors transactions into a clean downstream messaging topic, a persistent relational database sink, and an external audit-trail data file.

---

## 2. Core Architecture & Applied Concepts
This capstone submission applies three core tenets of the Google AI Agents course:

1. **Vibe Coding Intent Mapping**: Natural language operational boundaries were mapped to decoupled, multi-container workflows using a Gemini reasoning model loop, avoiding manual configuration of database connectors.
2. **Review-Driven Autonomy Harness**: Strict safety policies were enforced via the IDE's permissions panel. The agent was restricted to a sandbox environment and blocked from terminal executions or system mutations until explicit user authorization checkpoints were cleared.
3. **Dual-Sink Streaming Pipelines**: Implemented advanced data synchronization architectures by piping transforming streaming data paths simultaneously into transient queue infrastructures and relational storage layers.

---

## 3. Technical Implementation Architecture
The agent built out a clean, decoupled microservice workspace consisting of the following modules:

* **`activity_cleaner.py`**: The stream engine using the PyFlink Table API. It maps JSON data shapes from a Kafka topic, trims whitespace, capitalizes string fields, filters empty/corrupt records, and applies a regex mask to anonymize IPv4 headers (`192.168.1.15` -> `192.168.1.xxx`).
* **`generator.py`**: An automated telemetry worker that seeds the Kafka messaging pipeline with split traffic streams (both structurally sound and intentionally malformed logs) for real-time edge-case testing.
* **`Dockerfile` & `docker-compose.yml`**: Provisions an isolated network tier running a KRaft-mode Kafka cluster (`port 9092`), a Flink JobManager node (`port 8081`), a Flink TaskManager worker node, and a persistent **PostgreSQL relational engine (`port 5432`)** linked with a web-accessible **pgAdmin container UI (`port 5050`)**.

---

## 4. Verification & Validation Metrics
The stability and accuracy of the data engine were validated through local telemetry logs:

* **Relational Persistence**: Verified structural database commits via pgAdmin using targeted relational verification statements:
  ```sql
  SELECT COUNT(*) FROM cleaned_activity;
  SELECT * FROM cleaned_activity ORDER BY processed_timestamp DESC LIMIT 1;
  ```
* **Data File Extraction**: A clean snapshot extraction file, **`cleaned_activity.csv`**, was successfully compiled inside the sandbox directory (`c:\Abhay Folder\Data Engineer Agent\`), accurately preserving 232 structured audit records with masked IP segments and standardized metadata timestamps.
