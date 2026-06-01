# Monolithic PySpark Pipeline - 100 lines
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg, sum, count, lit, to_date, datediff, current_date
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType

spark = SparkSession.builder.appName("FlightDelayPipeline").getOrCreate()

# Load raw data
raw_df = spark.createDataFrame([
    ("FL001", "AUH", "LHR", "2024-01-01", 120, 145, "InFlight"),
    ("FL002", "AUH", "JFK", "2024-01-01", 480, 460, "InFlight"),
    ("FL003", "AUH", "CDG", "2024-01-02", 300, 350, "InFlight"),
    ("FL004", "AUH", "SYD", "2024-01-02", 840, 900, "InFlight"),
    ("FL005", "AUH", "DXB", "2024-01-03", 60, 55, "InFlight"),
    ("FL006", "AUH", "LHR", "2024-01-03", 120, 180, "InFlight"),
    ("FL007", "AUH", "JFK", "2024-01-04", 480, 500, "InFlight"),
    ("FL008", "AUH", "CDG", "2024-01-04", 300, 290, "InFlight"),
    ("FL009", "AUH", "SYD", "2024-01-05", 840, 840, "InFlight"),
    ("FL010", "AUH", "DXB", "2024-01-05", 60, 75, "InFlight"),
], ["flight_id", "origin", "destination", "flight_date", "scheduled_duration", "actual_duration", "status"])

# Convert date
raw_df = raw_df.withColumn("flight_date", to_date(col("flight_date")))

# Calculate delay
raw_df = raw_df.withColumn("delay_minutes", col("actual_duration") - col("scheduled_duration"))

# Categorize delay
raw_df = raw_df.withColumn("delay_category",
    when(col("delay_minutes") < 0, "Early")
    .when(col("delay_minutes") == 0, "OnTime")
    .when(col("delay_minutes") <= 15, "Minor")
    .when(col("delay_minutes") <= 60, "Moderate")
    .otherwise("Severe"))

# Filter valid flights
valid_df = raw_df.filter(col("status") == "InFlight")

# Calculate route stats
route_stats = valid_df.groupBy("origin", "destination").agg(
    count("flight_id").alias("total_flights"),
    avg("delay_minutes").alias("avg_delay"),
    sum(when(col("delay_minutes") > 15, 1).otherwise(0)).alias("delayed_flights")
)

# Calculate delay rate
route_stats = route_stats.withColumn("delay_rate",
    col("delayed_flights") / col("total_flights") * 100)

# Flag high delay routes
route_stats = route_stats.withColumn("high_delay_flag",
    when(col("delay_rate") > 30, True).otherwise(False))

# Daily stats
daily_stats = valid_df.groupBy("flight_date").agg(
    count("flight_id").alias("total_flights"),
    avg("delay_minutes").alias("avg_delay"),
    sum(when(col("delay_minutes") > 15, 1).otherwise(0)).alias("delayed_flights")
)

# Print results
print("Route Statistics:")
route_stats.show()
print("Daily Statistics:")
daily_stats.show()
print("Delay Distribution:")
valid_df.groupBy("delay_category").count().show()
