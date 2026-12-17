import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

def validate_columns(df: DataFrame, required_columns: list, dataset_name: str):

    missing_columns = set(required_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"{dataset_name} is missing columns: {missing_columns}"
        )

def clean_customers(customers_df: DataFrame) -> DataFrame:

    logger.info("Customer data cleaning started")

    validate_columns(
        customers_df,
        ["customer_id", "customer_name", "email", "city"],
        "Customers"
    )

    # To remove spaces
    for column in customers_df.columns:
 
        customers_df = customers_df.withColumn(
            column,
            F.trim(F.col(column))
        )

    # Remove missing values
    customers_df = customers_df.filter(
        F.col("customer_id").isNotNull()
        & (F.col("customer_id") != "")
        & F.col("customer_name").isNotNull()
        & (F.col("customer_name") != "")
    )

    # Remove duplicate customer IDS
    customers_df = customers_df.dropDuplicates(
        ["customer_id"]
    )

    logger.info("Customer data cleaning completed!!!")

    return customers_df

# cleam product data

def clean_products(products_df: DataFrame) -> DataFrame:

    logger.info("Product data cleaning started")

    validate_columns(
        products_df,
        ["product_id", "product_name", "category", "price"],
        "Products"
    )

    # Remove spaces
    for column in products_df.columns:

        products_df = products_df.withColumn(
            column,
            F.trim(F.col(column))
        )

    # convert price from string to decimal
    products_df = products_df.withColumn(
        "price",
        F.col("price").cast("decimal(12,2)")
    )

    # remove invalid product records
    products_df = products_df.filter(
        F.col("product_id").isNotNull()
        & (F.col("product_id") != "")
        & F.col("product_name").isNotNull()
        & (F.col("product_name") != "")
        & F.col("category").isNotNull()
        & (F.col("category") != "")
        & F.col("price").isNotNull()
        & (F.col("price") > 0)
    )

    # Remove duplicate product IDS
    products_df = products_df.dropDuplicates(
        ["product_id"]
    )

    logger.info("Product data cleaning completed")

    return products_df

#Clean order data
def clean_orders(orders_df: DataFrame) -> DataFrame:

    logger.info("Order data cleaning started")

    validate_columns(
        orders_df,
        [
            "order_id",
            "customer_id",
            "product_id",
            "quantity",
            "order_date"
        ],
        "Orders"
    )

    # Remove spaces
    for column in orders_df.columns:

        orders_df = orders_df.withColumn(
            column,
            F.trim(F.col(column))
        )

    # Convert quantity into integer
    orders_df = orders_df.withColumn(
        "quantity",
        F.col("quantity").cast("integer")
    )

    # onvert order_date into date
    orders_df = orders_df.withColumn(
        "order_date",
        F.to_date(F.col("order_date"), "yyyy-MM-dd")
    )

    # Remove invalid orders
    orders_df = orders_df.filter(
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

    # Remove duplicate order IDs
    orders_df = orders_df.dropDuplicates(
        ["order_id"]
    )

    logger.info("Order data cleaning completed")

    return orders_df


#Joining all three datasets for sale_details
def create_sales_details(
    customers_df: DataFrame,
    products_df: DataFrame,
    orders_df: DataFrame
) -> DataFrame:

    logger.info("Sales data joining started")

    # Join orders with customers
    sales_df = orders_df.join(
        customers_df,
        on="customer_id",
        how="inner"
    )

    # Join sales with products
    sales_df = sales_df.join(
        products_df,
        on="product_id",
        how="inner"
    )

    # Calculate revenue
    sales_df = sales_df.withColumn(
        "revenue",
        (
            F.col("quantity") * F.col("price")
        ).cast("decimal(18,2)")
    )

    # Extract month from order date
    sales_df = sales_df.withColumn(
        "order_month",
        F.date_format(F.col("order_date"), "yyyy-MM")
    )

    logger.info("Sales data joining completed")

    return sales_df


# MONTHLY REVENUE REPORT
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


# PRODUCT SALES REPORT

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


# CUSTOMER SALES REPORT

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


# MAIN TRANSFORMATION FUNCTION

def transform_all_data(
    customers_df: DataFrame,
    products_df: DataFrame,
    orders_df: DataFrame
):

    logger.info("Sales transformation pipeline started")

    # Clean source data
    cleaned_customers_df = clean_customers(customers_df)

    cleaned_products_df = clean_products(products_df)

    cleaned_orders_df = clean_orders(orders_df)

    # Join datasets and calculate revenue
    sales_details_df = create_sales_details(
        cleaned_customers_df,
        cleaned_products_df,
        cleaned_orders_df
    )

    # Generate analytical reports
    monthly_revenue_df = calculate_monthly_revenue(
        sales_details_df
    )

    product_sales_df = calculate_product_sales(
        sales_details_df
    )

    customer_sales_df = calculate_customer_sales(
        sales_details_df
    )

    logger.info("Sales transformation pipeline completed")

    # Return all transformed DataFrames
    return {
        "customers": cleaned_customers_df,
        "products": cleaned_products_df,
        "orders": cleaned_orders_df,
        "sales_details": sales_details_df,
        "monthly_revenue": monthly_revenue_df,
        "product_sales": product_sales_df,
        "customer_sales": customer_sales_df
    }