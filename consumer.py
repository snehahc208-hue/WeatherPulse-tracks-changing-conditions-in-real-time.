import csv
from pathlib import Path

from kafka import KafkaConsumer


BASE_DIR = Path(__file__).resolve().parent
DATA_FILE = BASE_DIR / "data.csv"

consumer = KafkaConsumer(
    'weather',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='streamlit-group',
    value_deserializer=lambda x: x.decode('utf-8')
)

file_exists = DATA_FILE.exists() and DATA_FILE.stat().st_size > 0

with DATA_FILE.open("a", newline="", encoding="utf-8") as file:
    writer = csv.writer(file)

    if not file_exists:
        writer.writerow(["value"])

    print("Listening...")

    try:
        for message in consumer:
            print("Received:", message.value)
            writer.writerow([message.value])
            file.flush()
    except KeyboardInterrupt:
        print("Consumer stopped by user")
    finally:
        consumer.close()
