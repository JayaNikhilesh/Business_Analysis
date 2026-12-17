from pyspark.sql import SparkSession


def create_spark():
    spark = (
        SparkSession.builder
        .appName("MySpark")
        .master("local[*]")
        .getOrCreate()
    )
    return spark


sparks = create_spark()