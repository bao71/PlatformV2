from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, to_date
from pyspark.sql.types import StructType, StructField, StringType, LongType
from core import  util
from pyspark.sql import DataFrame

class CDC:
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
    def create_spark():
        spark = (
            SparkSession.builder
            .appName("CDC Debezium Stream Reader")
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.streaming.stopGracefullyOnShutdown", "true")
            .config("spark.jars.packages", "org.postgresql:postgresql:42.2.27")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(
                "spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog"
            )
            .config("spark.sql.catalog.iceberg.type", "hive")
            .config("spark.sql.catalog.iceberg.uri", "thrift://hive-metastore:9083")
            .config("spark.sql.catalog.iceberg.warehouse", "s3a://warehouse")
            .getOrCreate()
        )
        return spark
    
    def read_cdc_stream(spark: SparkSession, args: dict):
        df_raw = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args["kafka_bootstrap"])
            .option("subscribe", args["topic"])
            .option("startingOffsets", args["mode"])  # dùng "earliest" nếu muốn đọc cả snapshot
            .load()
        )
        df_value = df_raw.selectExpr("CAST(value AS STRING) AS json_str")
        return df_value
    def transform_cdc_stream( df: DataFrame):
        df_parsed = (
            df
            .select(from_json(col("json_str"), schema=CDC.schema).alias("data"))
            .select(
                col("data.payload.op").alias("operation"),
                col("data.payload.after.id").alias("id"),
                col("data.payload.after.name").alias("name"),
                col("data.payload.after.email").alias("email"),
                col("data.payload.after.action").alias("action"),
                to_timestamp(col("data.payload.after.inserted_timestamp") / 1000000).alias("inserted_timestamp"),
                to_timestamp(col("data.payload.source.ts_ms") / 1000).alias("updated_timestamp")
            ).withColumn("partition_date", to_date(col("updated_timestamp")))
            .filter(col("operation").isNotNull())
        )
        return df_parsed
    def write_cdc_stream(spark: SparkSession, df: DataFrame, args: dict):
        query = (
            df.writeStream
            .format(args["format"])
            .option("path", args["path"])
            .option("checkpointLocation", f"/tmp/spark-checkpoints/customer_cdc_{args['topic']}")
            .partitionBy(args["partition_by"])
            .outputMode("append")
            .start()
        )
        return query
    def run_cdc_stream(spark: SparkSession, json_conf):
        df_raw = CDC.read_cdc_stream(spark, json_conf["extract"])
        df_transformed = CDC.transform_cdc_stream( df_raw)
        query = CDC.write_cdc_stream(spark, df_transformed, json_conf["load"])
        query.awaitTermination()

def run(json_path: str):
    spark = CDC.create_spark()
    conf = util.read_json(json_path)
    CDC.run_cdc_stream(spark, conf)

