# PaySim ETL Pipeline

ETL-пайплайн для обработки финансовых транзакций из датасета PaySim.
Данные обрабатываются через Apache Spark и onETL, хранятся в PostgreSQL.

## Как это работает

```
CSV (Kaggle) → PostgreSQL (источник) → Spark + onETL → PostgreSQL (приёмник)
                 transactions              трансформации    transactions_processed
```

Основные части проекта:
- **Загрузчик данных** — скрипт `scripts/load_kaggle_data.py`, загружает PaySim в PostgreSQL
- **ETL модуль** — два режима работы: full snapshot (всё целиком) и incremental (только новое)
- **HWM Store** — yaml-файл где храним последний обработанный step для инкрементальных загрузок
- **Web API** — FastAPI сервис, можно запускать ETL через HTTP

## Структура

```
├── docker-compose.yml          # PostgreSQL в Docker
├── .env.example                # шаблон переменных окружения
├── config/
│   └── config.yaml             # параметры подключений и настройки
├── scripts/
│   └── load_kaggle_data.py     # загрузчик датасета в PostgreSQL
├── src/
│   ├── config.py               # чтение конфига
│   ├── spark_session.py        # создание SparkSession
│   ├── connections.py          # onETL подключения к PostgreSQL
│   ├── transformations.py      # 3 трансформации данных
│   ├── hwm_store.py            # HWM Store (YAML)
│   ├── models.py               # Pydantic модели
│   └── etl/
│       ├── full_snapshot.py    # полная загрузка
│       └── incremental.py      # инкрементальная загрузка
├── api/
│   └── app.py                  # FastAPI веб-сервис
├── run_etl.py                  # CLI запуск
└── requirements.txt
```

## Что нужно для запуска

- Python 3.10+
- Java 8+ (нужна для Apache Spark)
- Docker и Docker Compose (для PostgreSQL)

## Установка и запуск

### 1. Настроить окружение

```bash
python -m venv .venv
source .venv/bin/activate    # Linux/Mac

pip install -r requirements.txt

# создать .env из шаблона
cp .env.example .env
```

### 2. Поднять PostgreSQL

```bash
docker-compose up -d
docker-compose ps   # проверить что работает
```

### 3. Загрузить данные

```bash
# скачает датасет с Kaggle через kagglehub и загрузит в PostgreSQL
python scripts/load_kaggle_data.py

# можно ограничить кол-во записей для быстрого теста
python scripts/load_kaggle_data.py --limit 100000
```

### 4. Запустить ETL

**CLI:**
```bash
python run_etl.py full           # полная загрузка
python run_etl.py incremental    # инкрементальная
```

**API:**
```bash
uvicorn api.app:app --reload

# в другом терминале:
curl -X POST http://localhost:8000/etl/full
curl -X POST http://localhost:8000/etl/incremental
curl http://localhost:8000/etl/status/{task_id}
curl http://localhost:8000/etl/history

# или Swagger UI: http://localhost:8000/docs
```

## Как протестировать инкрементальную загрузку

```bash
# 1. загрузить часть данных
python scripts/load_kaggle_data.py --limit 1000000

# 2. запустить full snapshot
python run_etl.py full

# 3. добавить остальные данные (имитируем новые транзакции)
python scripts/load_kaggle_data.py --append

# 4. запустить incremental -- загрузит только новые записи
python run_etl.py incremental
```

## Трансформации

| # | Тип | Что делает |
|---|-----|------------|
| 1 | Фильтрация | Убирает записи с amount <= 0 и пустыми полями |
| 2 | Вычисляемые поля | balance_change_orig/dest, transaction_hour/day, is_merchant |
| 3 | Классификация | amount_category: Small / Medium / Large / Massive |

## Про датасет

PaySim — синтетические данные мобильных финансовых транзакций.
Около 6 млн транзакций за 30 дней симуляции.

Источник: https://www.kaggle.com/datasets/ealaxi/paysim1

Колонки: step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig, nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud

## Стек

- Python 3.10+
- Apache Spark 3.5
- onETL (DBReader/DBWriter)
- PostgreSQL 15
- FastAPI
- Docker Compose

## API эндпоинты

| Метод | URL | Описание |
|-------|-----|----------|
| POST | `/etl/full` | Запуск full snapshot |
| POST | `/etl/incremental` | Запуск incremental load |
| GET | `/etl/status/{id}` | Статус задачи |
| GET | `/etl/history` | История запусков |
