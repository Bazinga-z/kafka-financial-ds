# Financial Transaction Pipeline (Apache Kafka KRaft & Kubernetes)

A distributed, fault-tolerant financial event streaming pipeline deployed on **Kubernetes (Minikube)** using a **3-node Apache Kafka KRaft cluster**, **PostgreSQL**, and three containerized Python microservices.

---

## Architecture Overview

The system processes financial transactions end-to-end with strong durability guarantees and idempotent processing:

```text
[Producer] ──(acks=all)──► [Kafka 3-Node KRaft Cluster]
                                │ (partitions=3, RF=3, min.ISR=2)
                                ├──► [Consumer: Analytics] ──► [PostgreSQL]
                                └──► [Consumer: Fraud]     ──► [PostgreSQL]
```

### Core Components
* **Kafka Cluster (KRaft mode):** 3 broker nodes (`kafka-0`, `kafka-1`, `kafka-2`) running without ZooKeeper.
* **PostgreSQL:** Stores account balances, transaction counts (`tx_count`), and deduplication logs (`processed_events`).
* **Producer:** Publishes financial transaction events with `acks=all`.
* **Consumer – Analytics:** Consumes transactions and updates account aggregates/transaction counts.
* **Consumer – Fraud:** Consumes transactions for validation and fraud monitoring.

---

## Kafka Topic Configuration

| Setting | Value | Purpose |
| :--- | :--- | :--- |
| `partitions` | `3` | Enables parallel consumption and load distribution |
| `replication-factor` | `3` | Replicates every partition across all 3 brokers |
| `min.insync.replicas` | `2` | Ensures writes succeed only when at least 2 replicas are in sync |
| Producer `acks` | `all` | Prevents data loss by waiting for all in-sync replicas to acknowledge |

---

## Container Images (Docker Hub)

All microservice images are built and published publicly on Docker Hub:

* **Repository:** https://hub.docker.com/r/maryamjafary79/kafka-financial-ds

| Service | Image | Digest |
| :--- | :--- | :--- |
| **Producer** | `maryamjafary79/kafka-financial-ds:producer` | `sha256:3daaca489407bc338e6b19e315310565c9552f39653a859d63c191f62107ff1c` |
| **Consumer (Fraud)** | `maryamjafary79/kafka-financial-ds:consumer-fraud` | `sha256:2bb40007457490bf7778024c4aa7ad8629ed366791590ae3e2f48648d8bdbe2b` |
| **Consumer (Analytics)** | `maryamjafary79/kafka-financial-ds:consumer-analytics` | `sha256:1abac8e0d7dd26ee3b76f4f81efe389350fed3a21163f67982d47ede30f4a32c` |

---

## Validation & Experiment Results

End-to-end database validation confirmed **100% data integrity**, with `processed_events` matching `tx_count` across all test scenarios:

| Scenario / Account | Expected / Validated Result | Status |
| :--- | :--- | :--- |
| **Standard Accounts** | `processed_events` = `tx_count` = **5** | Verified |
| **Duplicate Handling (`ACC-DUP`)** | `processed_events` = `tx_count` = **1** (idempotency confirmed) | Verified |
| **BONUS: Broker Failure (`kafka-2`)** | Deleted `kafka-2` pod while producing (`min.insync.replicas=2`, `acks=all`). Partition leaders shifted and `ISR` temporarily dropped to `2` (`0,1`), then recovered to `3` (`0,1,2`). Final count for `ACC-BONUS`: **60/60** persisted with zero data loss. | Verified |

### How the BONUS Broker Failure Test Works
In the **BONUS** scenario, no partition is deleted—the broker pod `kafka-2` itself is terminated (`kubectl delete pod kafka-2`). Because `replication-factor=3` and `min.insync.replicas=2`, the remaining brokers (`kafka-0` and `kafka-1`) retain full copies of all partitions:
1. Leadership of partition `0` fails over to `kafka-0`.
2. In-Sync Replicas (`ISR`) temporarily shrink from `3` to `2` (`0,1`).
3. Writes continue without data loss, and once `kafka-2` recovers, `ISR` returns to `3` (`0,1,2`), achieving **60/60** persisted events.

---

## Getting Started

1. **Pull Container Images (optional — Kubernetes can pull them automatically):**
   ```bash
   docker pull maryamjafary79/kafka-financial-ds:producer
   docker pull maryamjafary79/kafka-financial-ds:consumer-fraud
   docker pull maryamjafary79/kafka-financial-ds:consumer-analytics
   ```

2. **Deploy to Kubernetes:**
   Apply your Kafka KRaft, PostgreSQL, and microservice manifests:
   ```bash
   kubectl apply -f k8s/
   ```
   *(Make sure each Deployment manifest points its `image:` field to the Docker Hub tags above with `imagePullPolicy: Always` or `IfNotPresent`.)*

3. **Verify Pods:**
   ```bash
   kubectl get pods
   ```