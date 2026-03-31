"""Подключения к БД через onETL"""

from onetl.connection import Postgres
from pyspark.sql import SparkSession
from src.config import get_pg_credentials


def get_postgres_connection(spark: SparkSession,  config_section: dict) -> Postgres:
    """Создает коннект к постгресу. config_section -- это config["source"] или config["target"]"""
    creds = get_pg_credentials()

    conn = Postgres(
        host=config_section["host"],
        port=config_section["port"],
        user=creds["user"],
        password=creds["password"],
        database=config_section["database"],
        spark=spark,
    )
    conn.check() # проверяет что БД доступна
    return conn
