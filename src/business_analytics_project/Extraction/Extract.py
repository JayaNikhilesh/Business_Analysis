from business_analytics_project.Utility import sparks
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pathlib import Path
import logging

logger = logging.getLogger("pipeline")


def extract():

    logger.info("Extraction started!")
    customers = sparks.read.csv(r"D:\Antigravity IDE\Analytics Project\data\raw\customers.csv", header=True, inferSchema=True)

    orders = sparks.read.csv(r"D:\Antigravity IDE\Analytics Project\data\raw\orders.csv", header=True, inferSchema=True)

    products = sparks.read.csv(r"D:\Antigravity IDE\Analytics Project\data\raw\products.csv", header=True, inferSchema=True)

    logger.info("Extraction ended!")


    return orders, customers, products

