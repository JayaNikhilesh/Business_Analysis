from business_analytics_project.Utility import sparks
from business_analytics_project.Extraction.Extract import extract
from business_analytics_project.Transformation.Customer_Transform import validate_columns, clean_customers
from business_analytics_project.Transformation.Products_Transform import clean_products
from business_analytics_project.Transformation.Orders_Transform import clean_orders
from business_analytics_project.Transformation.Joinings import create_sales_details
from business_analytics_project.Loading.Load import insert_customer_data, insert_orders_data, insert_products_data, insert_sales_data
import logging


# Pipeline Logger
pipeline_logger = logging.getLogger("pipeline")
pipeline_handler = logging.FileHandler("Pipeline.log")

pipeline_formatter = logging.Formatter(
    "%(asctime)s - %(levelname)s - %(message)s"
)

pipeline_handler.setFormatter(pipeline_formatter)

pipeline_logger.addHandler(pipeline_handler)
pipeline_logger.setLevel(logging.INFO)


# Data Logger
data_logger = logging.getLogger("data")
data_handler = logging.FileHandler("Data.log")

data_formatter = logging.Formatter(
    "%(asctime)s - %(levelname)s - %(message)s"
)

data_handler.setFormatter(data_formatter)

data_logger.addHandler(data_handler)
data_logger.setLevel(logging.INFO)

try:
    orders, customers, products = extract()

    cust = clean_customers(customers)
    prod = clean_products(products)
    ordr = clean_orders(orders)
    sales = create_sales_details(customers, products, orders)
    # insert_customer_data(cust)
    insert_orders_data(ordr)
    insert_products_data(prod)
    insert_sales_data(sales)

    calculate_monthly_revenue(sales)
    calculate_product_sales(sales)
    calculate_customer_sales(sales)


except Exception as e:

    logging.error("ETL Pipeline Failed: %s", e)

sparks.stop()