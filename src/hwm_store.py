"""
HWM Store — хранилище High Water Mark для инкрементальных загрузок.

это последнее обработанное значение ключевой колонки.
Для PaySim это колонка `step` -->> временной шаг 1 step = 1 час

При каждом инкрементальном запуске:
1. Читаем HWM из файла --> знаем, до какого степа уже обработали
2. Загружаем только данные WHERE step > last_hwm
3. Только поосле успешной записи обновляем HWM
"""

from pathlib import Path
import yaml


class YAMLHWMStore:
    """Простое хранилище HWM значений в YAML файле"""

    def __init__(self, path: str):
        self.dir = Path(path)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.file = self.dir / "hwm.yaml"

    def get(self, name: str):
        """
        Получить текущее значение HWM.
        Возвращает None если HWM ещё не сохранялся (первая загрузка).
        """
        if not self.file.exists():
            return None
        with open(self.file) as f:
            data = yaml.safe_load(f) or {}
        return data.get(name)

    def set(self, name: str,  value):
        """Сохранить новое значение HWM после успешной загрузки"""
        data = {}
        if self.file.exists():
            with open(self.file) as f:
                data = yaml.safe_load(f) or {}
        data[name] = value
        with open(self.file, "w") as f:
            yaml.dump(data, f)

    def reset(self, name: str):
        """Сбросить HWM (для повторной полной загрузки)"""
        if not self.file.exists():
            return
        with open(self.file) as f:
            data = yaml.safe_load(f) or {}
        data.pop(name, None)
        with open(self.file, "w") as f:
            yaml.dump(data, f)
