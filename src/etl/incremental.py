"""
Incremental Load -- инкрементальная загрузка

Читает только НОВЫЕ данные (step > последнего HWM)
и ДОБАВЛЯЕТ их в целевую таблицу.

Логика:
1. Читаем HWM из YAMLHWMStore
2. Если HWM есть -> WHERE step > last_hwm (только новые данные)
3. Если HWM нет -> первая загрузка, читаем всё
4. Применяем трнасформации
5. Записываем в целевую таблицу (append)
6. Обновляем HWM ТОЛЬКО после успешной записи
"""

import logging
import time

from onetl.connection import Postgres
from onetl.db import DBReader, DBWriter
from pyspark.sql import SparkSession

from src.connections import get_postgres_connection
from src.hwm_store import YAMLHWMStore
from src.transformations import apply_all_transformations

logger = logging.getLogger(__name__)

def run_incremental(spark: SparkSession, config: dict) -> dict:
    """Загружает только новые данные (step > hwm), возвращет метрики."""
    start_time = time.time()

    # инициализация HWM Store
    hwm_store = YAMLHWMStore(config["hwm"]["store_path"])
    hwm_name = config["hwm"]["name"]
    hwm_column  = config["hwm"]["column"]

    last_hwm = hwm_store.get(hwm_name)

    # формируем WHERE для фильтрации по HWM
    if last_hwm is not None:
        where_clause = f"{hwm_column} > {last_hwm}"
        logger.info(f"Инкрементальная загрузка: WHERE {where_clause}")
    else:
        where_clause = None
        logger.info("Первая загрузка: HWM не найден, читаем все данные")

    # подключения
    source_conn = get_postgres_connection(spark, config["source"])
    target_conn = get_postgres_connection(spark, config["target"])

    source_table = f"{config['source']['schema']}.{config['source']['table']}"
    target_table = f"{config['target']['schema']}.{config['target']['table']}"

    # 1. Чтение новых данных
    reader = DBReader(
        connection=source_conn,
        source=source_table,
        where=where_clause,
    )
    df = reader.run()
    df.cache()

    input_count = df.count()

    if input_count == 0:
        elapsed = time.time() - start_time
        logger.info("Новых данных нет")
        return {
            "mode": "incremental",
            "input_count": 0,
            "output_count": 0,
            "elapsed_seconds": round(elapsed, 2),
            "hwm_value":  last_hwm,
        }

    logger.info(f"Прочитано новых записей: {input_count}")

    # 2. Трансформации
    logger.info("Применение трансформаций...")
    result = apply_all_transformations(df)
    result.cache()

    output_count = result.count()
    logger.info(f"После трансформаций: {output_count} записей")

    # 3. Запись (добавление к существующим данным)
    logger.info(f"Запись в {target_table} (append)...")
    writer = DBWriter(
        connection=target_conn,
        target=target_table,
        options=Postgres.WriteOptions(if_exists="append"),
    )
    writer.run(result)

    # 4. Обновляем HWM ТОЛЬКО после успешной записи
    new_hwm = df.agg({hwm_column: "max"}).collect()[0][0]
    hwm_store.set(hwm_name, new_hwm)
    logger.info(f"HWM обновлён: {last_hwm} -> {new_hwm}")

    elapsed = time.time() - start_time

    metrics = {
        "mode": "incremental",
        "input_count": input_count,
        "output_count": output_count,
        "elapsed_seconds": round(elapsed, 2),
        "hwm_value": new_hwm,
    }
    logger.info(f"Incremental load завершён: {metrics}")
    return metrics
