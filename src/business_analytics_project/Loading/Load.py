import mysql.connector
import logging
import os
from dotenv import load_dotenv

logger = logging.getLogger("pipeline")
logger1 = logging.getLogger("data")

load_dotenv()

connection = mysql.connector.connect(
    host=os.getenv("host"),
    user=os.getenv("user"),
    password=os.getenv("password"),
    database=os.getenv("database")
)

cursor = connection.cursor()

def insert_customer_data(Customers):

    try:

        logger.info("Connected to MySQL")

        for item in Customers.toLocalIterator():

            query = """INSERT INTO customers (customer_id,customer_name,email,city,country,signup_date) values (%s,%s,%s,%s,%s,%s)"""   # %s = Place holders

            values = (item[0], item[1], item[2], item[3], item[4], item[5])

            cursor.execute(query, values)

            logger1.info("Inserted customer_id- %s,customer_name- %s,email- %s,city- %s,country- %s,signup_date- %s",
            item[0], item[1], item[2], item[3], item[4], item[5])

        connection.commit()

        logger.info("Data loaded successfully")

    except Exception as e:

        connection.rollback()

        logger.error("Error while loading data: %s", e)

        raise

    finally:

        logger.info("Data inserted successfully")
        connection.commit()


def insert_orders_data(orders):

    try:

        logger.info("Connected to MySQL")

        for item in orders.toLocalIterator():

            query = """INSERT INTO orders (order_id,order_date,customer_id,product_id,quantity,status) values (%s,%s,%s,%s,%s,%s)"""   # %s = Place holders

            values = (item[0], item[1], item[2], item[3], item[4], item[5])

            cursor.execute(query, values)

            logger1.info("Inserted order_id- %s,order_date- %s,customer_id- %s,product_id- %s,quantity- %s,status- %s",
            item[0], item[1], item[2], item[3], item[4], item[5], item[6])

        connection.commit()

        logger.info("Data loaded successfully")

    except Exception as e:

        connection.rollback()

        logger.error("Error while loading data: %s", e)

        raise

    finally:

        logger.info("Data inserted successfully")
        connection.commit()


def insert_products_data(products):

    try:

        logger.info("Connected to MySQL")

        for item in products.toLocalIterator():

            query = """INSERT INTO products (product_id,product_name,category,unit_price) values (%s,%s,%s,%s)"""   # %s = Place holders

            values = (item[0], item[1], item[2], item[3])

            cursor.execute(query, values)

            logger1.info("Inserted product_id- %s,product_name- %s,category- %s,unit_price- %s",
            item[0], item[1], item[2], item[3])

        connection.commit()

        logger.info("Data loaded successfully")

    except Exception as e:

        connection.rollback()

        logger.error("Error while loading data: %s", e)

        raise

    finally:

        logger.info("Data inserted successfully")
        connection.commit()


def insert_sales_data(sales):

    try:

        logger.info("Connected to MySQL")

        for item in sales.toLocalIterator():

            query = """INSERT INTO sales (customer_id, customer_name, product_id, order_id, quantity, unit_price, Revenue, order_date) values (%s,%s,%s,%s,%s,%s,%s,%s)""" 

            values = (item[0], item[1], item[2], item[3], item[4], item[5], item[6], item[7])

            cursor.execute(query, values)

            logger1.info("Inserted customer_id- %s, customer_name- %s, product_id- %s, order_id- %s, quantity- %s, unit_price- %s, Revenue- %s, order_date- %s",
            item[0], item[1], item[2], item[3], item[4], item[5], item[6], item[7])

        connection.commit()

        logger.info("Data loaded successfully")

    except Exception as e:

        connection.rollback()

        logger.error("Error while loading data: %s", e)

        raise

    finally:

        logger.info("Data inserted successfully")
        connection.commit()