"""
Full Snapshot -- полная загрузка.

Читаем все из источника, трансформируем, перезаписываем целевую таблицу
"""

import logging
import time

from onetl.connection import Postgres
from onetl.db import DBReader,  DBWriter
from pyspark.sql import SparkSession

from src.connections import get_postgres_connection
from src.transformations import apply_all_transformations

logger = logging.getLogger(__name__)

def run_full_snapshot(spark: SparkSession, config: dict) -> dict:
    """Читает всё, трансформирует, пишет с replace. Возвращет метрики."""
    start_time = time.time()

    # подключения
    source_conn = get_postgres_connection(spark, config["source"])
    target_conn = get_postgres_connection(spark, config["target"])

    source_table = f"{config['source']['schema']}.{config['source']['table']}"
    target_table = f"{config['target']['schema']}.{config['target']['table']}"

    # 1. Чтение всех данных
    logger.info(f"Чтение данных из {source_table}...")
    reader = DBReader(
        connection=source_conn,
        source=source_table,
    )
    df = reader.run()
    df.cache()

    input_count = df.count()
    logger.info(f"Прочитано записей: {input_count}")

    if input_count == 0:
        logger.warning("Источник пуст, нет данных для обработки")
        return {
            "mode": "full_snapshot",
            "input_count": 0,
            "output_count": 0,
            "elapsed_seconds":  round(time.time() - start_time, 2),
        }

    # 2. Трансформации
    logger.info("Применение трансформаций...")
    result = apply_all_transformations(df)
    result.cache()

    output_count = result.count()
    logger.info(f"После трансформаций: {output_count} записей")

    # 3. Запись (полная перезапись таблицы)
    logger.info(f"Запись в {target_table} (replace)...")
    writer = DBWriter(
        connection=target_conn,
        target=target_table,
        options=Postgres.WriteOptions(if_exists="replace_entire_table"),
    )
    writer.run(result)

    elapsed = time.time()  - start_time

    metrics = {
        "mode": "full_snapshot",
        "input_count": input_count,
        "output_count": output_count,
        "elapsed_seconds": round(elapsed, 2),
    }
    logger.info(f"Full snapshot завершён: {metrics}")
    return metrics
