from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from datetime import date, timedelta
import json
from core import reader, iceberg_writer, parquet_writer, util


Reader = reader.Reader

Parquet = parquet_writer.ParquetWriter

Iceberg = iceberg_writer.IcebergWriter


class ETL:

    def create_spark():
        spark = (
            SparkSession.builder.appName("PostgresToBronze")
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

    def extract_df(spark: SparkSession, args: list):
        ds_df = {}
        for source in args:
            function_name = source.pop("type")
            name = source.pop("name")
            func = getattr(ETL, function_name)
            ds_df[name] = func(spark, source)
        return ds_df

    def extract(spark: SparkSession, args: dict):
        function_name = args.pop("type")
        func = getattr(Reader, function_name)
        df = func(spark, args)
        return df

    def tranform(spark: SparkSession, df: DataFrame, transform_conf: list):
        for step in transform_conf:
            func_name = step["op"]
            args = step.get("args", {})
            for k, v in args.items():
                 if isinstance(v, str) and v.startswith("F."):
                    args[k] = eval(v)
            df = getattr(df, func_name)(**args)
        return df

    def load(spark: SparkSession, df, args: dict):
        function_name = "write_" + args.pop("type")
        format_type = args.get("format")
        executor = None
        if format_type == "parquet":
            executor = Parquet
        elif format_type == "iceberg":
            executor = Iceberg
        func = getattr(executor, function_name)
        return func(spark, df, args)

    def run(spark: SparkSession, json_conf):
        df_raw = ETL.extract(spark, json_conf["extract"])
        df_trans = ETL.tranform(spark, df_raw, json_conf["transform"])
        ETL.load(spark, df_trans, json_conf["load"])


def run(json_path: str):
    spark = ETL.create_spark()
    conf = util.read_json(json_path)
    ETL.run(spark, conf)
