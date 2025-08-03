# Overview

This project implements a real-time data pipeline that streams change data capture (CDC) events from a PostgreSQL database through Apache Flink SQL, delivering enriched and transformed data to Kafka, and finally into Redis and BigQuery for real-time caching and analytical storage.

![Architecture picture](Architecture.png "Architecture picture")

# Data Flow

- **PostgreSQL CDC**  
  The pipeline starts by capturing change events (inserts, updates, deletes) from a PostgreSQL database using Flink’s native CDC connector. This enables streaming of database changes continuously and efficiently without batch polling.

- **Flink CDC Tables in Flink SQL**  
  Flink SQL is used to define CDC source tables that represent live Postgres tables, allowing you to process and enrich data with powerful, declarative SQL queries. This step enables complex transformations and filtering before pushing data downstream.

- **Kafka as a Messaging Backbone**  
  The enriched data stream is published to Kafka topics, providing a scalable, fault-tolerant buffer that decouples data producers (Flink) from consumers.

- **Redis and BigQuery Sinks**  
  Lightweight Python Kafka consumers consume the processed events:
  
  - Redis serves as a real-time cache or fast-access data store for low-latency queries.
  - BigQuery is used as a scalable analytical data warehouse for large-scale reporting and analytics.

# Benefits of this Approach

- **Near Real-Time Data Synchronization:** Continuously capture and process Postgres changes without delay.

- **Declarative SQL Processing:** Use Flink SQL CDC tables to simplify stream processing logic and avoid complex code.

- **Scalable and Decoupled Architecture:** Kafka buffers and decouples processing, allowing independent scaling of ingestion and downstream services.

- **Multi-Sink Delivery:** Supports both fast-access (Redis) and analytical (BigQuery) use cases simultaneously.


# Why This Approach is Both Simple and Powerful

This architecture leverages the best of Apache Flink's CDC capabilities combined with declarative SQL, making it both **easy to build** and **highly scalable**:

- **Simplicity through Flink SQL:**  
  Instead of writing complex streaming code in Java or Scala, you can define CDC source tables and transformations using familiar SQL syntax. This lowers the barrier to entry, speeds up development, and makes the pipeline easier to maintain.

- **Native CDC Integration:**  
  Flink’s built-in CDC connectors provide reliable, incremental streaming of database changes without manual polling or batch jobs, ensuring your data stays fresh with minimal overhead.

- **Scalable and Fault-Tolerant:**  
  By streaming through Kafka, the system decouples ingestion from processing, allowing independent scaling and resilience to failures. This ensures high availability and throughput.

- **Multi-Destination Delivery:**  
  The approach naturally supports multiple sinks (Redis for low-latency lookups, BigQuery for analytics), enabling different use cases from the same data pipeline without duplication.

Together, these features make the solution **powerful** enough for production-grade workloads yet **simple** enough to develop, deploy, and maintain efficiently.

## 🔐 Credentials & Environment Setup

**Important:** Before running the project, please ensure the following:

- You have the Google Cloud credentials JSON file located at:  
  `./keys/stellar-code-467820-j9-de4244e8b596.json`

- You have a `.env` file in the project root directory containing all necessary environment variables for Kafka, Redis, and BigQuery connections.


## Running the Pipeline

Use the included `run.sh` script to start the entire pipeline:


```bash
chmod +x run.sh
./run.sh

