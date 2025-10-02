import os
import findspark

# Set Java Home for Spark
os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home"

# Initialize PySpark
findspark.init("./spark-3.2.0-bin-hadoop3.2-scala2.13")

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg, count, max
from datetime import datetime

# Initialize Spark session with MongoDB Connector
spark = SparkSession.builder \
    .appName("MongoDB-Spark") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.13:10.4.0") \
    .getOrCreate()

# Load MongoDB collection into Spark DataFrame
df = spark.read.format("mongodb") \
    .option("connection.uri", "mongodb://127.0.0.1/") \
    .option("database", "bigdata") \
    .option("collection", "raw_data") \
    .load()

# Show data
# df.show()

# Convert 'time' field to timestamp
df = df.withColumn("time", col("time").cast("timestamp"))

# Register as temporary SQL table
df.createOrReplaceTempView("raw_data")

# Define start and end times for queries
start_time = '2025-02-07 00:00:00'
end_time = '2025-02-08 00:00:00'

# Define SQL queries
queries = {
    "smallest_vehicle_count": f"""
        SELECT link, COUNT(name) AS vcount
        FROM raw_data
        WHERE time BETWEEN '{start_time}' AND '{end_time}'
        AND link != 'trip_end'
        GROUP BY link
        ORDER BY vcount ASC
        LIMIT 1
    """,
    "highest_avg_speed": f"""
        SELECT link, AVG(speed) AS avg_speed
        FROM raw_data
        WHERE time BETWEEN '{start_time}' AND '{end_time}'
        AND link != 'trip_end'
        GROUP BY link
        ORDER BY avg_speed DESC
        LIMIT 1
    """,
    "longest_route": f"""
        WITH vehicle_distances AS (
            SELECT name AS vehicle, SUM(max_position) AS total_distance
            FROM (
                SELECT name, link, MAX(position) AS max_position
                FROM raw_data
                WHERE time BETWEEN '{start_time}' AND '{end_time}'
                GROUP BY name, link
            ) AS max_positions
            GROUP BY name
        )
        SELECT vehicle, total_distance
        FROM vehicle_distances
        ORDER BY total_distance DESC
        LIMIT 1
    """
}

# Execute queries and display results
for name, query in queries.items():
    print(f"\n{name.replace('_', ' ').title()}:")
    result = spark.sql(query)
    result.show()

# Stop Spark session
spark.stop()
