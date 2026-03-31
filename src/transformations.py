"""
Трансформации данных PaySim.

3 типа трнасформаций:
1. фильтрация невалидных записей
2. вычисляемые поля
3. классификация сумм
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def filter_invalid_records(df: DataFrame) -> DataFrame:
    """Убираем записи где amount <= 0 или пустые поля"""
    return (
        df
        .filter(F.col("amount") > 0)
        .filter(F.col("type").isNotNull())
        .filter(F.col("name_orig").isNotNull())
        .filter(F.col("name_dest").isNotNull())
    )

def add_computed_columns(df: DataFrame) -> DataFrame:
    """Добавляем вычисляемые колонки: изменение баланса, час/день, флаг мерчанта"""
    return (
        df
        .withColumn(
            "balance_change_orig",
            F.col("newbalance_orig") - F.col("oldbalance_org"),
        )
        .withColumn(
            "balance_change_dest",
            F.col("newbalance_dest") - F.col("oldbalance_dest"),
        )
        # step -- это час симуляции (0..743), переводим в час дня и день
        .withColumn("transaction_hour",  F.col("step") % 24)
        .withColumn("transaction_day", (F.col("step") / 24).cast("integer"))
        # получатель-мерчант -- имя начинается с M
        .withColumn("is_merchant", F.col("name_dest").startswith("M"))
    )


def classify_amount(df: DataFrame) -> DataFrame:
    """Категоризация суммы тарнзакции: Small / Medium / Large / Massive"""
    return df.withColumn(
        "amount_category",
        F.when(F.col("amount") < 1000, "Small")
        .when(F.col("amount") < 10000, "Medium")
        .when(F.col("amount") < 200000, "Large")
        .otherwise("Massive"),
    )

def apply_all_transformations(df: DataFrame) -> DataFrame:
    """Прогоняем все 3 трансформации по очереди"""
    df = filter_invalid_records(df)
    df = add_computed_columns(df)
    df = classify_amount(df)
    return df
