"""
Скрипт загрузки датасета PaySim из Kaggle в PostgreSQL.

Использование:
    python scripts/load_kaggle_data.py                   # полная загрузка (~6M записей)
    python scripts/load_kaggle_data.py --limit 3000000   # загрузить первые 3M
    python scripts/load_kaggle_data.py --append           # добавить новые данные (для теста incremental)

Для работы нужны:
    - Запущеный PostgreSQL (docker-compose up -d)
"""

import argparse
import logging
import os
import time
from pathlib import Path

import kagglehub
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

load_dotenv()

#маппинг колонок из оригинальных camelCase в snake_case
COLUMN_MAPPING = {
    "step": "step",
    "type": "type",
    "amount": "amount",
    "nameOrig": "name_orig",
    "oldbalanceOrg": "oldbalance_org",
    "newbalanceOrig": "newbalance_orig",
    "nameDest": "name_dest",
    "oldbalanceDest": "oldbalance_dest",
    "newbalanceDest": "newbalance_dest",
    "isFraud": "is_fraud",
    "isFlaggedFraud": "is_flagged_fraud",
}


def load_config() -> dict:
    config_path = Path(__file__).parent.parent / "config" / "config.yaml"
    with open(config_path) as f:
        return yaml.safe_load(f)

def get_engine(config: dict):
    """Создает SQLAlchemy engine для PostgreSQL"""
    src = config["source"]
    user = os.getenv("POSTGRES_USER", "etl_user")
    password = os.getenv("POSTGRES_PASSWORD", "etl_password")
    url = f"postgresql://{user}:{password}@{src['host']}:{src['port']}/{src['database']}"
    return create_engine(url)


def download_dataset() -> str:
    """Скачивает датасет PaySim через kagglehub и возвращет путь к CSV"""
    logger.info("Скачиваем датасет с Kaggle...")
    path = kagglehub.dataset_download("ealaxi/paysim1")
    logger.info(f"Датасет скачан в: {path}")

    # ищем CSV в скачаной директории
    for root, _, files in os.walk(path):
        for f in files:
            if f.endswith(".csv"):
                return os.path.join(root, f)

    raise FileNotFoundError("CSV файл не найден в скачаном датасете")


def create_table(engine):
    """Создает таблицу transactions в PostgreSQL"""
    with engine.connect() as conn:
        conn.execute(
            text("""
            CREATE TABLE IF NOT EXISTS transactions (
                step            INTEGER,
                type            VARCHAR(20),
                amount          DOUBLE PRECISION,
                name_orig       VARCHAR(50),
                oldbalance_org  DOUBLE PRECISION,
                newbalance_orig DOUBLE PRECISION,
                name_dest       VARCHAR(50),
                oldbalance_dest DOUBLE PRECISION,
                newbalance_dest DOUBLE PRECISION,
                is_fraud        INTEGER,
                is_flagged_fraud INTEGER
            )
        """)
        )
        conn.commit()
    logger.info("Таблица transactions готова")


def load_data(engine, csv_file: str,  append: bool = False, limit: int | None = None):
    """
    Загружает данные из CSV в PostgreSQL.

    append=False: очищает таблицу и грузит всё
    append=True:  добавляет только записи с step > текущего макисмума в БД
    """
    # определяем фильтр для append-режима
    min_step_filter = None
    if append:
        with engine.connect() as conn:
            result = conn.execute(text("SELECT COALESCE(MAX(step), -1) FROM transactions"))
            current_max = result.scalar()
        min_step_filter = current_max
        logger.info(f"Режим append: загрузим записи с step > {current_max}")
    else:
        # полная загрузка — очищаем таблицу
        with engine.connect() as conn:
            conn.execute(text("TRUNCATE TABLE transactions"))
            conn.commit()
        logger.info("Таблица очищена для полной загрузки")

    # читаем и загружаем CSV чанками
    chunksize = 50_000
    total_rows = 0
    chunks_read = 0
    start_time = time.time()

    for chunk in pd.read_csv(csv_file, chunksize=chunksize):
        chunks_read += 1
        chunk = chunk.rename(columns=COLUMN_MAPPING)

        # в append-режиме берём только новые данные
        if min_step_filter is not None:
            chunk = chunk[chunk["step"] > min_step_filter]

        if len(chunk) == 0:
            if chunks_read % 20 == 0:
                logger.info(f"  Прочитано {chunks_read * chunksize:,} строк CSV, пока подходящих: {total_rows:,}...")
            continue

        # применяем лимит
        if limit and total_rows + len(chunk) > limit:
            chunk = chunk.head(limit - total_rows)

        chunk.to_sql("transactions", engine, if_exists="append", index=False)
        total_rows += len(chunk)

        elapsed = time.time() - start_time
        logger.info(f"  Загружено {total_rows:,} записей... ({elapsed:.1f} сек)")

        if limit and total_rows >= limit:
            break

    elapsed = time.time() - start_time
    logger.info("=" * 50)
    logger.info(f"Загрузка завершена:")
    logger.info(f"  Прочитано чанков CSV:  {chunks_read}")
    logger.info(f"  Строк CSV просмотрено: {chunks_read * chunksize:,}")
    logger.info(f"  Записей загружено:     {total_rows:,}")
    logger.info(f"  Общее время:           {elapsed:.1f} сек")
    logger.info("=" * 50)
    return total_rows


def main():
    parser = argparse.ArgumentParser(description="Загрузка PaySim в PostgreSQL")
    parser.add_argument(
        "--append",
        action="store_true",
        help="Добавить данные с step > текущего максимума (для теста incremental)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Ограничить количество загружаемых записей",
    )
    args = parser.parse_args()

    config = load_config()
    engine = get_engine(config)

    csv_file = download_dataset()

    create_table(engine)
    load_data(engine, csv_file, append=args.append,  limit=args.limit)


if __name__ == "__main__":
    main()
