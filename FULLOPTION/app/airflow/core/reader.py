from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from datetime import date, timedelta
import json


class Reader:
    @staticmethod
    def read_file(spark: SparkSession, args):
        return spark.read.format(args["file_format"]).load(args["file_path"])

    @staticmethod
    def read_jdbc(spark: SparkSession, args):
        return spark.read.jdbc(**args)
