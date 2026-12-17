from business_analytics_project.Utility import create_spark
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
import logging

logger = logging.getLogger("pipeline")



def calculate_monthly_revenue(sales_df: DataFrame) -> DataFrame:

    logger.info("Monthly revenue calculation started")

    monthly_revenue_df = (
        sales_df
        .groupBy("order_month")
        .agg(
            F.sum("revenue").alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders")
        )
        .orderBy("order_month")
    )

    logger.info("Monthly revenue calculation completed")

    return monthly_revenue_df


def calculate_product_sales(sales_df: DataFrame) -> DataFrame:

    logger.info("Product sales calculation started")

    product_sales_df = (
        sales_df
        .groupBy(
            "product_id",
            "product_name",
            "category"
        )
        .agg(
            F.sum("quantity").alias("total_quantity_sold"),
            F.sum("revenue").alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders")
        )
        .orderBy(F.desc("total_revenue"))
    )

    logger.info("Product sales calculation completed")

    return product_sales_df



def calculate_customer_sales(sales_df: DataFrame) -> DataFrame:

    logger.info("Customer sales calculation started")

    customer_sales_df = (
        sales_df
        .groupBy(
            "customer_id",
            "customer_name",
            "city"
        )
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_quantity_purchased"),
            F.sum("revenue").alias("total_spending")
        )
        .orderBy(F.desc("total_spending"))
    )

    logger.info("Customer sales calculation completed")

    return customer_sales_df