"""Модели для API (статусы задач и тд)"""

from datetime import datetime
from enum import Enum
from pydantic import BaseModel


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"

class TaskInfo(BaseModel):
    """Инфа о запущеной ETL задаче"""
    id: str
    mode: str
    status: TaskStatus
    created_at: datetime
    finished_at:  datetime | None = None
    metrics: dict | None = None
    error: str | None = None
