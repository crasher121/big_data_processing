"""
Запуск ETL из командной строки
    python run_etl.py full
    python run_etl.py incremental
"""

import argparse
import logging

from src.config import load_config
from src.etl.full_snapshot import run_full_snapshot
from src.etl.incremental import run_incremental
from src.spark_session import get_spark


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

def main():
    parser = argparse.ArgumentParser(description="PaySim ETL")
    parser.add_argument("mode",  choices=["full", "incremental"])
    args = parser.parse_args()

    config = load_config()
    spark = get_spark(config)

    try:
        if args.mode == "full":
            metrics = run_full_snapshot(spark, config)
        else:
            metrics = run_incremental(spark, config)

        print(f"\nРезультат: {metrics}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
