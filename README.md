# spark-streaming

PySpark Structured Streaming job for the Spark IoT Platform.

## Purpose

- Consumes IoT sensor data from Kafka topic `iot.sensors`
- Parses JSON messages
- Converts timestamps
- Writes processed data to Parquet for downstream services (API, dashboard)

## Data Flow

Kafka → PySpark Structured Streaming → Parquet (`/data/iot/processed.parquet`)

## Environment variables

- `SPARK_MASTER_URL` (default: `spark://spark-master:7077`)
- `APP_NAME` (default: `spark-iot-streaming`)
- `DATA_PATH` (default: `/data/iot/processed.parquet`)
- `CHECKPOINT_PATH` (default: `/data/checkpoints/iot`)

## Run locally (simple local master)

```bash
export SPARK_MASTER_URL=local[*]
python app/main.py
```

## Docker

```bash
docker build -t spark-streaming .
docker run --network=spark-net spark-streaming
```
