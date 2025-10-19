from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, LongType

spark = (
    SparkSession.builder
    .appName("CDC Debezium Stream Reader")
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.streaming.stopGracefullyOnShutdown", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

kafka_bootstrap = "kafka:9092"
topic = "sourcedb.public.customer1"

df_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap)
    .option("subscribe", topic)
    .option("startingOffsets", "latest")  # dùng "earliest" nếu muốn đọc cả snapshot
    .load()
)

df_value = df_raw.selectExpr("CAST(value AS STRING) AS json_str")

# --- Định nghĩa schema Debezium đầy đủ ---
schema = StructType([
    StructField("payload", StructType([
        StructField("before", StructType([
            StructField("id", StringType()),
            StructField("name", StringType()),
            StructField("email", StringType()),
            StructField("action", StringType()),
            StructField("inserted_timestamp", StringType())
        ])),
        StructField("after", StructType([
            StructField("id", StringType()),
            StructField("name", StringType()),
            StructField("email", StringType()),
            StructField("action", StringType()),
            StructField("inserted_timestamp", LongType())
        ])),
        StructField("op", StringType()),
        StructField("source", StructType([
            StructField("ts_ms", LongType()),
            StructField("db", StringType()),
            StructField("table", StringType())
        ]))
    ]))
])

# --- Parse và trích các trường cần ---
df_parsed = (
    df_value
    .select(from_json(col("json_str"), schema=schema).alias("data"))
    .select(
        col("data.payload.op").alias("operation"),
        col("data.payload.after.id").alias("id"),
        col("data.payload.after.name").alias("name"),
        col("data.payload.after.email").alias("email"),
        col("data.payload.after.action").alias("action"),
        to_timestamp(col("data.payload.after.inserted_timestamp") / 1000000).alias("inserted_timestamp"),
        to_timestamp(col("data.payload.source.ts_ms") / 1000).alias("updated_timestamp")
    )
    .filter(col("operation").isNotNull())
)

query = (
    df_parsed.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option("checkpointLocation", f"/tmp/spark-checkpoints/customer_cdc_{topic}")
    .start()
)

query.awaitTermination()
