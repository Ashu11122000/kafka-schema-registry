import os
from datetime import datetime, timezone
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField, StringSerializer

# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
TOPIC_NAME = "user-registrations"
SUBJECT_NAME = f"{TOPIC_NAME}-value"
SCHEMA_PATH = os.path.join("schemas", "user_registration.avsc")


def delivery_report(err, msg):
    """Callback triggered once a message is delivered or fails."""
    if err is not None:
        print(f"[ERROR] Delivery failed for key {msg.key()}: {err}")
    else:
        print(
            f"[DELIVERED] Topic: {msg.topic()} | "
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()} | "
            f"Key: {msg.key().decode('utf-8')}"
        )


def main():
    # 1. Load the Avro schema from file
    with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
        schema_str = f.read()

    # 2. Initialize Schema Registry client & explicitly register the schema
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_schema = Schema(schema_str, schema_type="AVRO")
    schema_id = schema_registry_client.register_schema(
        subject_name=SUBJECT_NAME,
        schema=avro_schema,
    )
    print(f"[SCHEMA REGISTRY] Registered subject '{SUBJECT_NAME}' with Schema ID: {schema_id}\n")

    # 3. Create serializers
    key_serializer = StringSerializer("utf_8")
    value_serializer = AvroSerializer(schema_registry_client, schema_str)

    # 4. Initialize Kafka Producer
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

    # 5. Sample user registration events
    sample_events = [
        {
            "userId": "USR-1001",
            "userEmail": "ananya.sharma@example.com",
            "userName": "Ananya Sharma",
            "registeredAt": datetime.now(timezone.utc).isoformat(),
        },
        {
            "userId": "USR-1002",
            "userEmail": "rohan.verma@example.com",
            "userName": "Rohan Verma",
            "registeredAt": datetime.now(timezone.utc).isoformat(),
        },
        {
            "userId": "USR-1003",
            "userEmail": "priya.nair@example.com",
            "userName": "Priya Nair",
            "registeredAt": datetime.now(timezone.utc).isoformat(),
        },
    ]

    # 6. Serialize and produce each event
    for event in sample_events:
        serialized_key = key_serializer(
            event["userId"], SerializationContext(TOPIC_NAME, MessageField.KEY)
        )
        serialized_value = value_serializer(
            event, SerializationContext(TOPIC_NAME, MessageField.VALUE)
        )

        producer.produce(
            topic=TOPIC_NAME,
            key=serialized_key,
            value=serialized_value,
            on_delivery=delivery_report,
        )
        producer.poll(0)

    # Wait for all messages to be delivered
    producer.flush()
    print("\n[DONE] All messages produced successfully.")


if __name__ == "__main__":
    main()