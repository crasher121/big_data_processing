"""Создание SparkSession"""

from pyspark.sql import SparkSession
from onetl.connection import Postgres

def get_spark(config: dict) -> SparkSession:
    """Создает спарк-сессию с jdbc драйвером для постгреса"""
    #get_packages() отдает maven координаты нужного jdbc драйвера
    maven_packages = Postgres.get_packages()

    spark = (
        SparkSession.builder
        .appName(config["spark"]["app_name"])
        .master(config["spark"]["master"])
        .config("spark.jars.packages",  ",".join(maven_packages))
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )

    return spark
