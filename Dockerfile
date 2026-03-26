FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

ENV PYTHONUNBUFFERED=1

# Variables típicas para conectar al Spark master
ENV SPARK_MASTER_URL=spark://spark-master:7077
ENV APP_NAME=spark-iot-streaming

# Directorios de datos (montados por docker-compose)
ENV DATA_PATH=/data/iot/processed.parquet
ENV CHECKPOINT_PATH=/data/checkpoints/iot

CMD ["python", "app/main.py"]
