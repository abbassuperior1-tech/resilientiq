FROM python:3.12-slim
RUN useradd -r -u 10001 riq && mkdir -p /data && chown riq /data
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY gateway.py sensors.py experiment.py bench.py ./
COPY static ./static
ENV RIQ_DB=/data/riq.db RIQ_OUTBOX=/data/outbox RIQ_DEADLETTER=/data/deadletter.jsonl MQTT_HOST=mosquitto
USER riq
CMD ["uvicorn", "gateway:app", "--host", "0.0.0.0", "--port", "8000"]
