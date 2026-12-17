from business_analytics_project.Utility import create_spark
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
import logging

print("1")
logger = logging.getLogger("pipeline")
print("11")
spark = create_spark()
spark.sparkContext.setLogLevel("ERROR")
print("111")


def validate_columns(df: DataFrame, required_columns: list, dataset_name: str):

    missing_columns = set(required_columns) - set(df.columns)

    print("11111")

    if missing_columns:
        raise ValueError(
            f"{dataset_name} is missing columns: {missing_columns}"
        )

def clean_orders(orders: DataFrame) -> DataFrame:


    logger.info("Order data cleaning started")

    print("111111")


    validate_columns(
        orders,
        [
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "order_date"
        ],
        "Orders"
    )

    print("1")

    for column in orders.columns:


        orders = orders.withColumn(
            column,
            F.trim(F.col(column))
        )

    print("2")


    orders = orders.withColumn(
        "quantity",
        F.col("quantity").cast("integer")
    )

    print("3")


    # Step 1: Convert dates safely
    orders = orders.withColumn(
        "parsed_date",
        F.to_date(
            F.col("order_date"),
            "yyyy-MM-dd"
        )
    )

    print("4")

    # # Step 2: Identify invalid dates
    # bad_dates = orders.filter(
    #     F.col("parsed_date").isNull()
    # )

    # Step 3: Log invalid dates
    # for row in bad_dates.toLocalIterator():
    #     logger.error(
    #         "Invalid date: %s | Order ID: %s",
    #         row["order_date"],
    #         row["order_id"]
    #     )

    # Step 4: Remove invalid records
    orders = orders.filter(
        F.col("parsed_date").isNotNull()
    )

    print("5")

    # # Step 5: Replace order_date
    orders = orders.drop("order_date").withColumnRenamed(
        "parsed_date", "order_date"
    )

    print("6")

    orders = orders.filter(
        F.col("order_id").isNotNull()
        & (F.col("order_id") != "")
        & F.col("customer_id").isNotNull()
        & (F.col("customer_id") != "")
        & F.col("product_id").isNotNull()
        & (F.col("product_id") != "")
        & F.col("quantity").isNotNull()
        & (F.col("quantity") > 0)
        & F.col("order_date").isNotNull()
    )

    print("7")

    orders = orders.dropDuplicates(
        ["order_id"]
    )

    print("8")

    logger.info("Order data cleaning completed")

    return orders