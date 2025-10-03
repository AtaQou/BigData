# Vehicle Streaming Pipeline (UXSIM → Kafka → Spark → MongoDB)

Author: Σωτήριος Αντωνίου (AM: 1067512)

End-to-end data pipeline:
- UXSIM generates vehicle telemetry.
- A Python producer publishes JSON messages to Kafka at fixed intervals.
- Spark Structured Streaming consumes from Kafka, prints raw and aggregated results.
- Aggregations and raw data are stored in MongoDB.
- SQL-style analytics run over the stored data.

## Repository contents

- main.py — Runs UXSIM and writes CSV (simulation_data.csv).
- producer.py — Implements data sending logic and timestamp alignment; publishes JSON to Kafka.
- topic.py — Creates and manages the Kafka topic.
- kafka_consumer.py — Simple consumer for verification.
- spark_proc.py — Defines JSON schema, sets up Spark session with Kafka; prints raw stream and aggregates:
  - Creates processing-time column (aggtime).
  - Groups by aggtime and link.
  - Computes vcount (distinct vehicles) and vspeed (average speed).
- write2mongoscript.py — Same processing as spark_proc.py but writes to MongoDB instead of printing:
  - DB: bigdata
  - Collections: raw_data (raw), processed_data (aggregates)
  - Uses foreachBatch and writeStream (append); includes checkpoint handling.
- sqlqueries.py — Runs the required queries over data read from MongoDB (time-windowed).
- requirements.txt — Python dependencies.
- docker-compose.yml — Optional orchestration (adjust as needed).
- simulation_data.csv — CSV exported from UXSIM.

Primary flow: main.py → producer.py → spark_proc.py → write2mongoscript.py → sqlqueries.py

## Requirements

- Runtime
  - Python 3.8+
  - Java 11
  - Kafka 3.9.0
  - Spark 3.2.0 (Scala 2.13)
  - MongoDB 8.0.4

- Python packages (pip install -r requirements.txt)
  - confluent-kafka==2.8.0
  - kafka-python==2.0.2
  - pyspark==3.5.4
  - pymongo==4.11
  - pandas==2.2.3
  - numpy==2.0.2
  - matplotlib==3.9.4
  - scipy==1.13.1
  - tqdm==4.67.1
  - uxsim==1.7.2
  - plus transitive helpers: findspark, py4j, PyQt5, etc.

- Spark submit packages
  - org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0
  - org.mongodb.spark:mongo-spark-connector_2.13:10.4.0

Note: pyspark in the Python env is for local tooling; the streaming jobs are launched with spark-submit and the correct connector coordinates above.

## Environment

- CPU: 1.6 GHz Dual-Core Intel Core i5 (2 cores / 4 threads)
- RAM: 8 GB
- Storage: SSD/HDD

Note: For convenience, some scripts may include hardcoded paths (e.g., JAVA_HOME, Spark). Adjust or comment them to suit your system.

## Setup

1) Kafka (Docker example)
- docker pull apache/kafka:3.9.0
- docker run -p 9092:9092 --name kafka apache/kafka:3.9.0
- Verify via a test topic and JSON messages (optional).

2) UXSIM simulation
- Run main.py to initialize and execute the simulation as per the simulator’s README.
- Use vehicles_to_pandas to export data to CSV (simulation_data.csv).

3) Producer
- Run producer.py
  - Connects to Kafka.
  - Sends UTF-8 JSON messages with a wall-clock timestamp derived from simulation t.
  - Logs how many vehicles are published every N seconds.
  - Early messages appear around T=15 (first vehicle), then additional vehicles follow; trip_end marks completion per vehicle.

4) Consumer (optional)
- Use kafka_consumer.py or Kafka CLI to validate end-to-end publish/consume.

## Streaming with Spark

- Start Spark with Java 11 and the Kafka package.
- spark_proc.py:
  - Reads from the vehicle_positions topic from the beginning.
  - Uses micro-batches (e.g., 1000 records per batch).
  - Prints raw JSON as received.
  - Adds aggtime (processing time) and aggregates by aggtime and link to compute vcount and vspeed.
  - Prints aggregated results.

Example invocation (adjust paths as needed):
- JAVA_HOME=/path/to/java11 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0 spark_proc.py

## MongoDB storage

1) MongoDB (Docker example)
- docker pull mongo:8.0.4
- docker run -d --name mongodb -p 27017:27017 mongo:8.0.4
- In mongosh:
  - use bigdata
  - db.createCollection("raw_data")
  - db.createCollection("processed_data")

2) Write streams to MongoDB
- write2mongoscript.py:
  - Raw stream: writeStream in append mode to bigdata.raw_data.
  - Aggregated stream: foreachBatch to bigdata.processed_data.
  - Uses mongo-spark-connector. Checkpoint directories can be deleted between runs:
    - /tmp/raw_spark_checkpoint
    - /tmp/processed_spark_checkpoint

Example invocation:
- JAVA_HOME=/path/to/java11 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0,org.mongodb.spark:mongo-spark-connector_2.13:10.4.0 write2mongoscript.py

## Analytics

- sqlqueries.py:
  - Reads raw_data from MongoDB via Spark.
  - Casts time to timestamp and registers a temp SQL table.
  - Queries:
    1) Link with the fewest vehicles (excluding trip_end) in a given time window.
    2) Link with the highest average speed in a given time window.
    3) Vehicle with the greatest total distance in a given time window.

Run:
- python3 sqlqueries.py

## Useful commands (examples)

- Kafka consume from beginning:
  - kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic vehicle_positions --from-beginning
- Create/delete topics:
  - kafka-topics.sh --create --topic test_topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
  - kafka-topics.sh --delete --topic vehicle_positions --bootstrap-server localhost:9092
- Spark shell with packages:
  - JAVA_HOME=/path/to/java11 pyspark --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0
  - JAVA_HOME=/path/to/java11 pyspark --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0,org.mongodb.spark:mongo-spark-connector_2.13:10.4.0
- Clean checkpoints (Python):
  - import shutil; shutil.rmtree('/tmp/processed_spark_checkpoint', ignore_errors=True); shutil.rmtree('/tmp/raw_spark_checkpoint', ignore_errors=True)

## Notes and lessons learned

- Setup and cross-service networking can be challenging; using consistent versions (Spark 3.2.0, Scala 2.13, connector 10.4.0) helps stability.
- Spark’s error diagnostics can be terse; verify schema and package coordinates carefully.
- MongoDB integration is straightforward for schemaless JSON and quick iterative development.
- Kafka partitioning and streaming semantics fit naturally with time-series telemetry.

## Potential improvements

- Parameterize topic names, batch sizes, bootstrap servers, Mongo URIs/collections, and checkpoint paths via CLI flags or env vars.
- Add retries/backoff and structured logging to producer and streaming jobs.
- Provide a ready-to-run docker-compose with Kafka, MongoDB, and (optionally) Spark.
- Include minimal sample outputs and expected schemas in the README.