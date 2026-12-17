from business_analytics_project.Utility import sparks
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
import logging

logger = logging.getLogger("pipeline")


def validate_columns(df: DataFrame, required_columns: list, dataset_name: str):

    missing_columns = set(required_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"{dataset_name} is missing columns: {missing_columns}"
        )

def clean_customers(customers: DataFrame) -> DataFrame:

    logger.info("Customer data cleaning started")

    validate_columns(
        customers,
        ["customer_id", "customer_name", "email", "city"],
        "Customers"
    )

    for column in customers.columns:
 
        customers = customers.withColumn(
            column,
            F.trim(F.col(column))
        )

    customers = customers.filter(
        F.col("customer_id").isNotNull()
        & (F.col("customer_id") != "")
        & F.col("customer_name").isNotNull()
        & (F.col("customer_name") != "")
    )

    customers = customers.dropDuplicates(
        ["customer_id"]
    )

    logger.info("Customer data cleaning completed!!!")


    return customers


