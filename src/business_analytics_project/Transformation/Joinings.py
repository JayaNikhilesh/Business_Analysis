from business_analytics_project.Utility import sparks
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
import logging

logger = logging.getLogger("pipeline")


def create_sales_details(
    customers_df: DataFrame,
    products_df: DataFrame,
    orders_df: DataFrame) -> DataFrame:

    logger.info("Sales data joining started")

    sales_df = orders_df.join(
        customers_df,
        on="customer_id",
        how="inner"
    )

    sales_df = sales_df.join(
        products_df,
        on="product_id",
        how="inner"
    )

    sales_df = sales_df.withColumn(
    "revenue",
    (
        F.col("quantity") * F.col("unit_price")
    ).cast("decimal(18,2)")
    )


    sales_df = sales_df.withColumn(
        "order_month",
        F.date_format(F.col("order_date"), "yyyy-MM")
    )

    logger.info("Sales data joining completed")

    return sales_df