FROM python:3.12-slim
WORKDIR /opt/flink-job
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY jobs/sensor_anomaly_job.py ./sensor_anomaly_job.py
CMD ["python", "-u", "sensor_anomaly_job.py"]
