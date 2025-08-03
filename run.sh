docker compose build
docker compose up -d

echo "Waiting for Flink JobManager to be ready..."
sleep 20

echo "Running Flink SQL job..."
docker exec -it realtime-dataflow-jobmanager-1 ./bin/sql-client.sh -f /opt/flink/sql-jobs/jop.sql

echo "Starting Python consumers..."
docker compose up kafka-to-bigquery kafka-to-redis
