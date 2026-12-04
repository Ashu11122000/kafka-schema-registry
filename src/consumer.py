import json
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField, StringDeserializer

# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
TOPIC_NAME = "user-registrations"
GROUP_ID = "user-registration-consumer-group"


def main():
    # 1. Initialize Schema Registry client & deserializers
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    key_deserializer = StringDeserializer("utf_8")
    # Passing only schema_registry_client lets the deserializer fetch the writer schema by ID
    value_deserializer = AvroDeserializer(schema_registry_client)

    # 2. Initialize Kafka Consumer
    consumer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
    }
    consumer = Consumer(consumer_conf)
    consumer.subscribe([TOPIC_NAME])

    print(f"[CONSUMER] Subscribed to '{TOPIC_NAME}'. Waiting for messages (Press Ctrl+C to stop)...\n")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[ERROR] Consumer error: {msg.error()}")
                break

            # 3. Deserialize key and Avro value
            key = key_deserializer(
                msg.key(), SerializationContext(msg.topic(), MessageField.KEY)
            )
            value = value_deserializer(
                msg.value(), SerializationContext(msg.topic(), MessageField.VALUE)
            )

            print(
                f"[CONSUMED] Partition: {msg.partition()} | "
                f"Offset: {msg.offset()} | Key: {key}"
            )
            print(json.dumps(value, indent=2))
            print("-" * 50)

    except KeyboardInterrupt:
        print("\n[CONSUMER] Stopping consumer...")
    finally:
        consumer.close()
        print("[CONSUMER] Closed cleanly.")


if __name__ == "__main__":
    main()