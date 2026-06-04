try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import from_json, col, window, to_timestamp
    from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType, LongType
except ImportError:
    pass

def main():
    # Initialize Spark (Run this in Azure Databricks)
    spark = SparkSession.builder \
        .appName("AzureFinancialTradePipeline") \
        .getOrCreate()

    # 1. Define schema of incoming streaming JSON data
    schema = StructType() \
        .add("symbol", StringType()) \
        .add("price", DoubleType()) \
        .add("volume", IntegerType()) \
        .add("timestamp", LongType())

    # 2. Read live stream from Azure Event Hubs (Using Kafka protocol)
    # Event Hubs can expose a Kafka-compatible endpoint
    eh_sasl = 'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="$ConnectionString" password="Endpoint=sb://YOUR_NAMESPACE.servicebus.windows.net/;SharedAccessKeyName=YOUR_KEY_NAME;SharedAccessKey=YOUR_KEY";'

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "YOUR_NAMESPACE.servicebus.windows.net:9093") \
        .option("subscribe", "financial-trades") \
        .option("kafka.sasl.mechanism", "PLAIN") \
        .option("kafka.security.protocol", "SASL_SSL") \
        .option("kafka.sasl.jaas.config", eh_sasl) \
        .load()

    # Parse JSON payload and convert timestamp
    parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_time", to_timestamp(col("timestamp") / 1000))

    # ---------------------------------------------------------
    # 3. WRITE TO BRONZE LAYER (Raw Data Lake in ADLS Gen2)
    # Azure path: "abfss://my-container@myaccount.dfs.core.windows.net/bronze/trades/"
    # ---------------------------------------------------------
    bronze_query = parsed_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "abfss://my-lake@mystorage.dfs.core.windows.net/checkpoints/bronze/") \
        .start("abfss://my-lake@mystorage.dfs.core.windows.net/bronze/trades/")

    # ---------------------------------------------------------
    # 4. CREATE ANALYTICAL LAYER (Gold Layer in ADLS Gen2)
    # Calculate 1-minute aggregations (e.g., Total Volume, Average Price)
    # ---------------------------------------------------------
    gold_df = parsed_df \
        .withWatermark("event_time", "1 minute") \
        .groupBy(
            window(col("event_time"), "1 minute"),
            col("symbol")
        ) \
        .agg(
            {"price": "avg", "volume": "sum"}
        ) \
        .withColumnRenamed("avg(price)", "avg_price") \
        .withColumnRenamed("sum(volume)", "total_volume")

    # Write Aggregated stream to Gold Layer
    gold_query = gold_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "abfss://my-lake@mystorage.dfs.core.windows.net/checkpoints/gold/") \
        .start("abfss://my-lake@mystorage.dfs.core.windows.net/gold/trade_aggregates/")

    # Await termination of streams
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    # main()
    print("This is sample PySpark code to be run in Azure Databricks.")
