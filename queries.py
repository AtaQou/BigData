import os
import findspark

# Set Java Home for Spark
os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home"

# Initialize PySpark
findspark.init("./spark-3.2.0-bin-hadoop3.2-scala2.13")

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from datetime import datetime
from pyspark.sql import SparkSession

# Initialize Spark session with MongoDB Connector
spark = SparkSession.builder \
    .appName("MongoDB-Spark") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.13:10.4.0") \
    .getOrCreate()

# Load MongoDB collection into Spark DataFrame
df = spark.read.format("mongodb") \
    .option("connection.uri", "mongodb://127.0.0.1/") \
    .option("database", "bigdata") \
    .option("collection", "processed_data") \
    .load()

# Show data
df.show()

# Convert 'time' field to timestamp if it's not already
df = df.withColumn("time", col("time").cast("timestamp"))

# Register as temporary SQL table
df.createOrReplaceTempView("processed_data")

# Define SQL queries
queries = {
    "smallest_vehicle_count": """
        SELECT link, MIN(vcount) AS min_vcount
        FROM processed_data
        WHERE time BETWEEN '2025-02-07 00:00:00' AND '2025-02-08 00:00:00'
        AND link != 'trip_end'
        GROUP BY link
        ORDER BY min_vcount ASC
        LIMIT 1
    """,
    "highest_avg_speed": """
        SELECT link, AVG(vspeed) AS avg_speed
        FROM processed_data
        WHERE time BETWEEN '2025-02-07 00:00:00' AND '2025-02-08 00:00:00'
        GROUP BY link
        ORDER BY avg_speed DESC
        LIMIT 1
    """,
    "longest_route": """
        SELECT link, SUM(vcount) AS total_vcount
        FROM processed_data
        WHERE time BETWEEN '2025-02-07 00:00:00' AND '2025-02-08 00:00:00'
        GROUP BY link
        ORDER BY total_vcount DESC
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
