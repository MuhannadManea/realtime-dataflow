FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY kafka_to_bigquery.py kafka_to_redis.py ./

CMD ["python", "kafka_to_bigquery.py"] 

