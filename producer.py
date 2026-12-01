import json
import random
import time

from kafka import KafkaProducer


# Weather source cities used for simulated events.
CITIES = ["Mumbai", "Delhi", "Chennai", "Bangalore", "Kolkata"]
TOPIC_NAME = "weather"
BOOTSTRAP_SERVERS = "localhost:9092"


def create_producer():
    """Create and return a Kafka producer with JSON serialization."""
    print(f"[DEBUG] Connecting producer to Kafka broker at {BOOTSTRAP_SERVERS}")
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    print("[DEBUG] Kafka producer created successfully")
    return producer


def generate_weather_data():
    """Build a random weather payload."""
    data = {
        "temperature": random.randint(20, 45),
        "humidity": random.randint(30, 90),
        "rainfall": random.randint(0, 20),
        "city": random.choice(CITIES),
    }
    print(f"[DEBUG] Generated payload: {data}")
    return data


def main():
    """Continuously send weather data to Kafka every 2 seconds."""
    producer = create_producer()
    print(f"[INFO] Starting weather data producer for topic '{TOPIC_NAME}'")

    try:
        while True:
            message = generate_weather_data()
            producer.send(TOPIC_NAME, value=message)
            producer.flush()
            print(f"[SENT] {message}")
            time.sleep(2)
    except KeyboardInterrupt:
        print("\n[INFO] Producer stopped by user")
    except Exception as exc:
        print(f"[ERROR] Producer failed: {exc}")
        raise
    finally:
        print("[DEBUG] Closing Kafka producer")
        producer.close()


if __name__ == "__main__":
    main()
