from business_analytics_project.Utility import sparks
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
import logging


logger = logging.getLogger("pipeline")

def validate_columns(df: DataFrame, required_columns: list, dataset_name: str):

    missing_columns = set(required_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"{dataset_name} is missing columns: {missing_columns}"
        )

def clean_products(products: DataFrame) -> DataFrame:

    logger.info("Product data cleaning started")

    validate_columns(
        products,
        ["product_id", "product_name", "category", "unit_price"],
        "Products"
    )


    for column in products.columns:

        products = products.withColumn(
            column,
            F.trim(F.col(column))
        )

    products = products.withColumn(
        "unit_price",
        F.col("unit_price").cast("decimal(12,2)")
    )

    products = products.filter(
        F.col("product_id").isNotNull()
        & (F.col("product_id") != "")
        & F.col("product_name").isNotNull()
        & (F.col("product_name") != "")
        & F.col("category").isNotNull()
        & (F.col("category") != "")
        & F.col("unit_price").isNotNull()
        & (F.col("unit_price") > 0)
    )

    products = products.dropDuplicates(
        ["product_id"]
    )

    logger.info("Product data cleaning completed")

    return products