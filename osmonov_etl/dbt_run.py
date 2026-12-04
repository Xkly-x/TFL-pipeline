"""Запуск dbt build из Airflow. Логин и пароль берутся из Connection и передаются dbt через переменные окружения."""
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

from airflow.hooks.base import BaseHook

from .common import CONN_ID, ROOT, run_logged

DBT_DIR = ROOT / "dbt"
SELECT = "source:core+"
WORK_DIR = Path("/tmp/dbt_osmonov")
RESULTS = WORK_DIR / "target" / "run_results.json"
OK_STATUSES = {"success", "pass", "warn"}


def _read_results(started):
    """Список (узел, статус) из run_results.json; None, если файла нет или он старше этого запуска."""
    if not RESULTS.exists() or RESULTS.stat().st_mtime < started:
        return None
    data = json.loads(RESULTS.read_text(encoding="utf-8"))
    return [(r["unique_id"], r["status"]) for r in data.get("results", [])]


def dbt_build(ds, task_instance, **_):
    def work():
        dbt = shutil.which("dbt")
        if not dbt:
            raise RuntimeError("dbt не найден в окружении Airflow (проверь `dbt --version`)")
        c = BaseHook.get_connection(CONN_ID)
        env = {
            **os.environ,
            "DBT_PG_USER": c.login,
            "DBT_PG_PASSWORD": c.password or "",
            "DBT_TARGET_PATH": str(WORK_DIR / "target"),
            "DBT_LOG_PATH": str(WORK_DIR / "logs"),
        }
        WORK_DIR.mkdir(parents=True, exist_ok=True)
        RESULTS.unlink(missing_ok=True)
        started = time.time()

        cmd = [dbt, "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR), "-s", SELECT]
        r = subprocess.run(cmd, cwd=DBT_DIR, env=env, capture_output=True, text=True, timeout=540)
        out = (r.stdout or "") + (r.stderr or "")
        print(out[-8000:])

        results = _read_results(started)
        if results is None:
            raise RuntimeError(
                f"dbt build завершился с кодом {r.returncode} и не записал run_results.json, подробности в логе выше")
        bad = [f"{uid}: {st}" for uid, st in results if st not in OK_STATUSES]
        if bad or not results:
            raise RuntimeError("dbt build: не прошли узлы: " + ("; ".join(bad[:10]) or "ничего не выполнено"))
        if r.returncode != 0:
            if "MessageToJson" not in out:
                raise RuntimeError(f"dbt build вернул код {r.returncode} по неизвестной причине, см. лог выше")
            print(f"ВНИМАНИЕ: dbt вернул код {r.returncode} уже после сборки (в образе Airflow dbt-common несовместим "
                  f"с protobuf: TypeError в MessageToJson). По run_results.json все {len(results)} узлов успешны.")
        return sum(1 for _, st in results if st in ("success", "pass"))

    run_logged(task_instance, "dbt:build", ds, work)
