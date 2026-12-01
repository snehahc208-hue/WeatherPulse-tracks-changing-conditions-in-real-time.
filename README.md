# WeatherPulse: Real-Time Weather Alerts with Kafka

WeatherPulse is a small Python project that streams simulated weather readings through Apache Kafka and displays collected readings in a Streamlit dashboard. It includes a sample-data fallback for trying the dashboard without a running Kafka broker.

## Components

- `producer.py` generates a weather reading every two seconds and publishes it to the `weather` Kafka topic.
- `consumer.py` reads that topic and appends JSON messages to `data.csv` beside the script.
- `app.py` displays live consumer output when available, otherwise it loads `weather.csv`.
- `consumer_spark.py` is an alternate Spark Structured Streaming consumer that prints weather alerts.
- `dashboard.py` is a standalone dashboard with manually controlled or simulated readings.

## Requirements

- Python 3.10 or newer
- Apache Kafka running at `localhost:9092`
- Java and a compatible PySpark installation only if you plan to run `consumer_spark.py`

Install Python packages:

```bash
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# macOS/Linux:
# source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Run the Kafka pipeline

Start a Kafka broker using your Kafka installation or local Kafka service. Create the topic if it does not already exist:

```bash
kafka-topics --create --if-not-exists --topic weather --bootstrap-server localhost:9092
```

In separate terminals, run the consumer, producer, and dashboard:

```bash
python consumer.py
python producer.py
streamlit run app.py
```

Stop either long-running process with Ctrl+C. The dashboard refreshes when Streamlit reruns; enable its live-data auto-refresh option to reload every 10 seconds.

## Run without Kafka

Install the requirements and run:

```bash
streamlit run app.py
```

When no live Kafka records are available, the dashboard loads the included `weather.csv` sample.

## Weather alert thresholds

The dashboard labels readings as a heat alert above 40 °C, heavy rain above 10 mm, or high humidity above 80%. The first matching condition is shown, in that order.
