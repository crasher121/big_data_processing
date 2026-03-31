"""
FastAPI сервис для запуска ETL.
Запуск: uvicorn api.app:app --reload
Доки:   http://localhost:8000/docs
"""

import logging
import uuid
from datetime import datetime

from fastapi import BackgroundTasks, FastAPI, HTTPException

from src.config import load_config
from src.etl.full_snapshot import run_full_snapshot
from src.etl.incremental import run_incremental
from src.models import TaskInfo, TaskStatus
from src.spark_session import get_spark

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

app = FastAPI(title="PaySim ETL API",  version="1.0.0")

# задачи храним в памяти, при перезапуске сервера они сбрасываются
tasks: dict[str, TaskInfo] = {}

def _execute_etl(task_id: str, mode: str):
    """Запускает ETL в фоне (вызывается через BackgroundTasks)"""
    tasks[task_id].status = TaskStatus.RUNNING

    try:
        config = load_config()
        spark = get_spark(config)

        if mode == "full":
            metrics = run_full_snapshot(spark, config)
        else:
            metrics = run_incremental(spark, config)

        tasks[task_id].status = TaskStatus.SUCCESS
        tasks[task_id].metrics = metrics
        tasks[task_id].finished_at = datetime.now()
        spark.stop()

    except Exception as e:
        logger.error(f"ETL ошибка: {e}",  exc_info=True)
        tasks[task_id].status = TaskStatus.FAILED
        tasks[task_id].error = str(e)
        tasks[task_id].finished_at = datetime.now()


@app.post("/etl/full")
def start_full_snapshot(background_tasks: BackgroundTasks):
    """Запустить полную загрузку"""
    task_id = str(uuid.uuid4())[:8]
    tasks[task_id] = TaskInfo(
        id=task_id,
        mode="full",
        status=TaskStatus.PENDING,
        created_at=datetime.now(),
    )
    background_tasks.add_task(_execute_etl, task_id, "full")
    return {"task_id": task_id, "message":  "Full snapshot запущен"}

@app.post("/etl/incremental")
def start_incremental(background_tasks: BackgroundTasks):
    """Запустить инкрементальную загрузку"""
    task_id = str(uuid.uuid4())[:8]
    tasks[task_id] = TaskInfo(
        id=task_id,
        mode="incremental",
        status=TaskStatus.PENDING,
        created_at=datetime.now(),
    )
    background_tasks.add_task(_execute_etl, task_id,  "incremental")
    return {"task_id": task_id, "message": "Incremental load запущен"}


@app.get("/etl/status/{task_id}")
def get_status(task_id: str):
    """Статус задачи по id"""
    if task_id not in tasks:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return tasks[task_id]

@app.get("/etl/history")
def get_history():
    """Все запуски"""
    return list(tasks.values())
