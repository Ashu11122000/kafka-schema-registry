# Apache Kafka & Confluent Schema Registry Lab

A hands-on local development lab demonstrating how to enforce data contracts in an event-driven architecture using **Apache Kafka (KRaft mode)**, **Confluent Schema Registry**, **Apache Avro**, and **Python (`confluent-kafka`)**.

---

## Technical Architecture

![Apache Kafka and Confluent Schema Registry Architecture](assets/architecture.png)

### End-to-End Message Flow

1. **Schema Registration:** The Producer Client reads `schemas/user_registration.avsc` and registers it with the Confluent Schema Registry under the subject `user-registrations-value`.
2. **Schema ID Assignment:** The Schema Registry validates the schema, stores it, and returns a unique integer ID (`Schema ID: 1`), which the producer caches locally.
3. **Serialization & Production:** `AvroSerializer` encodes each user registration event into compact binary format, prepending a 5-byte Confluent wire-format header (`[0x00 magic byte][4-byte Schema ID]`), and publishes it to the `user-registrations` Kafka topic.
4. **Consumption:** The Consumer Client polls raw binary messages from the `user-registrations` topic.
5. **Schema ID Extraction:** `AvroDeserializer` extracts the Schema ID from the 5-byte header and requests the corresponding writer schema from the Schema Registry (if not already cached locally).
6. **Deserialization:** Using the retrieved Avro schema, the consumer decodes the binary payload back into a structured Python dictionary.

---

## Project Structure

```text
kafka-schema-registry-lab/
├── assets/
│   └── architecture.png           # Technical architecture diagram
├── schemas/
│   └── user_registration.avsc     # Apache Avro schema definition
├── src/
│   ├── producer.py                # Registers schema, serializes, and produces events
│   └── consumer.py                # Fetches schema by ID, deserializes, and prints events
├── docker-compose.yml             # Local Kafka (KRaft) + Schema Registry stack
├── requirements.txt               # Locked Python dependencies
├── .gitignore                     # Git ignore rules
└── README.md                      # Project documentation & assignment summary
```

---

## Prerequisites

- **Docker Desktop** (with Docker Compose v2+)
- **Python 3.10+** (tested on Python 3.14)

---

## Setup & Execution

### 1. Create & Activate Virtual Environment

```powershell
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Start Kafka & Schema Registry

```powershell
docker compose up -d
docker compose ps
```

Verify Schema Registry is healthy:

```powershell
curl.exe http://localhost:8081/subjects
```

Expected output: `[]`

### 3. Run the Producer

Registers `schemas/user_registration.avsc` under `user-registrations-value` and produces 3 sample events to the `user-registrations` topic:

```powershell
python src/producer.py
```

**Sample Producer Output:**

```text
[SCHEMA REGISTRY] Registered subject 'user-registrations-value' with Schema ID: 1

[DELIVERED] Topic: user-registrations | Partition: 0 | Offset: 0 | Key: USR-1001
[DELIVERED] Topic: user-registrations | Partition: 0 | Offset: 1 | Key: USR-1002
[DELIVERED] Topic: user-registrations | Partition: 0 | Offset: 2 | Key: USR-1003

[DONE] All messages produced successfully.
```

Verify the registered schema via REST API:

```powershell
curl.exe http://localhost:8081/subjects/user-registrations-value/versions/latest
```

### 4. Run the Consumer

Fetches the schema dynamically from Schema Registry using the embedded Schema ID and prints the deserialized events:

```powershell
python src/consumer.py
```

**Sample Consumer Output:**

```text
[CONSUMER] Subscribed to 'user-registrations'. Waiting for messages (Press Ctrl+C to stop)...

[CONSUMED] Partition: 0 | Offset: 0 | Key: USR-1001
{
  "userId": "USR-1001",
  "userEmail": "ananya.sharma@example.com",
  "userName": "Ananya Sharma",
  "registeredAt": "2026-12-04T05:18:33.063705+00:00"
}
--------------------------------------------------
```

### 5. Tear Down Services

```powershell
docker compose down -v
```

---

## Technical Architecture Diagran

```mermaid
flowchart LR
    subgraph Producer["Producer Client"]
        P1["AvroSerializer & Local Cache"]
    end

    subgraph SR["Confluent Schema Registry"]
        S1[("Subject: user-registrations-value<br/>Schema ID: 1")]
    end

    subgraph Kafka["Apache Kafka Broker Cluster"]
        K1["Topic: user-registrations<br/>[0x00 | Schema ID: 1 | Avro Binary Payload]"]
    end

    subgraph Consumer["Consumer Client"]
        C1["AvroDeserializer & Local Cache"]
    end

    P1 -->|"1. Register Avro Schema (.avsc)"| S1
    S1 -->|"2. Return Schema ID (1)"| P1
    P1 -->|"3. Serialize & Produce Binary Message"| K1
    K1 -->|"4. Consume Binary Message"| C1
    C1 -->|"5. Extract Schema ID & Request Schema"| S1
    S1 -->|"6. Return Schema & Deserialize"| C1
```

---

## Enforcing Data Contracts & Schema Evolution (Summary)

A centralized Schema Registry enforces data contracts in event-driven architectures by acting as a single source of truth for message schemas, decoupled from Kafka brokers. Rather than embedding bulky schema definitions inside every event, producers register Avro, Protobuf, or JSON schemas under named subjects and receive a compact 4-byte Schema ID, which is prepended to each serialized binary payload. Before accepting any new schema version, the registry validates it against configured compatibility rules, preventing malformed or breaking changes from reaching downstream consumers.

Two primary evolution modes govern these checks: **backward compatibility** ensures consumers using a newer schema can read historical data written with an older schema (e.g., adding optional fields with default values or deleting fields), requiring consumers to upgrade before producers. Conversely, **forward compatibility** ensures older consumers can safely process messages produced with a newer schema (e.g., adding fields or removing optional fields), allowing producers to upgrade first.

To evolve schemas without causing downstream downtime, teams should enforce **FULL** or **BACKWARD_TRANSITIVE** compatibility in production, always provide default values for new fields, avoid renaming or changing existing field data types, and integrate automated schema compatibility checks directly into CI/CD pipelines before deploying service updates.
