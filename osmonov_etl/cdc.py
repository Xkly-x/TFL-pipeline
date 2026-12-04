import json
import time

import requests
from airflow.hooks.base import BaseHook

from .common import CONN_ID, ROOT, run_logged

CONNECT_URL = "http://kafka-connect:8083"
BOOTSTRAP = "kafka:19092"
SOURCE = "line_status-source-osmonov"
SINK = "sink-osmonov"
TOPIC = "osmonov.osmonov.line_status"
STG_TABLE = "osmonov_stg.stg_line_status"
SOURCE_FILE = ROOT / "cdc" / "line_status_source_osmonov.json"
SINK_FILE = ROOT / "cdc" / "line_status_sink_osmonov.json"


def _source_config():
    """Статичная часть — из JSON (без секретов), подключение к Postgres — из Airflow Connection."""
    cfg = json.loads(SOURCE_FILE.read_text(encoding="utf-8"))
    c = BaseHook.get_connection(CONN_ID)
    if not c.password:
        raise ValueError(f"В Connection {CONN_ID} не задан пароль")
    cfg.update({
        "database.hostname": c.host,
        "database.port": str(c.port or 5432),
        "database.user": c.login,
        "database.password": c.password,
        "database.dbname": c.schema,
    })
    return cfg, c.password


def _sink_config():
    """Для sink те же правила: JSON без секретов + подключение к Postgres из Airflow Connection."""
    cfg = json.loads(SINK_FILE.read_text(encoding="utf-8"))
    c = BaseHook.get_connection(CONN_ID)
    if not c.password:
        raise ValueError(f"В Connection {CONN_ID} не задан пароль")
    cfg.update({
        "connection.url": f"jdbc:postgresql://{c.host}:{c.port or 5432}/{c.schema}",
        "connection.username": c.login,
        "connection.password": c.password,
    })
    return cfg, c.password


def _put(name, cfg, secret):
    """PUT .../config создаёт коннектор или обновляет его; повторный запуск безопасен."""
    r = requests.put(f"{CONNECT_URL}/connectors/{name}/config", json=cfg, timeout=30)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Kafka Connect ответил {r.status_code}: {r.text.replace(secret, '***')[:500]}")
    return 1


def _wait_running(name, seconds=300):
    """Ждёт, пока коннектор и все его задачи перейдут в RUNNING."""
    deadline = time.monotonic() + seconds
    while True:
        r = requests.get(f"{CONNECT_URL}/connectors/{name}/status", timeout=30)
        if r.status_code != 404:  # сразу после регистрации коннектора может ещё не быть
            r.raise_for_status()
            st = r.json()
            tasks = st.get("tasks", [])
            states = [st["connector"]["state"]] + [t["state"] for t in tasks]
            print(f"{name}: {states}")
            if tasks and all(s == "RUNNING" for s in states):
                return len(states)
            if "FAILED" in states:
                trace = next((t.get("trace", "") for t in tasks if t["state"] == "FAILED"), "")
                raise RuntimeError(f"Коннектор {name} в состоянии FAILED: {trace[:800]}")
        if time.monotonic() > deadline:
            raise TimeoutError(f"Коннектор {name} не перешёл в RUNNING за {seconds} секунд")
        time.sleep(5)


def register_connector(ds, task_instance, **_):
    def work():
        cfg, secret = _source_config()
        return _put(SOURCE, cfg, secret)

    run_logged(task_instance, f"kafka-connect:{SOURCE}", ds, work)


def check_connector(ds, task_instance, **_):
    run_logged(task_instance, f"kafka-connect:{SOURCE}", ds, lambda: _wait_running(SOURCE))


def register_sink(ds, task_instance, **_):
    def work():
        cfg, secret = _sink_config()
        return _put(SINK, cfg, secret)

    run_logged(task_instance, f"kafka-connect:{SINK}", ds, work)


def check_sink(ds, task_instance, **_):
    run_logged(task_instance, f"kafka-connect:{SINK}", ds, lambda: _wait_running(SINK))


def peek_topic(ds, task_instance, **_):
    """Читает топик с начала так же, как на занятии: без consumer group,
    assign + seek_to_beginning. Печатает типы событий: r / c / u / d."""
    def work():
        from kafka import KafkaConsumer, TopicPartition 

        consumer = KafkaConsumer(
            bootstrap_servers=BOOTSTRAP,
            group_id=None,
            enable_auto_commit=False,
            consumer_timeout_ms=5000,
        )
        try:
            parts = None
            for _ in range(6):
                parts = consumer.partitions_for_topic(TOPIC)
                if parts:
                    break
                time.sleep(5)
            if not parts:
                raise ValueError(f"Топика {TOPIC} нет на {BOOTSTRAP}")
            tps = [TopicPartition(TOPIC, p) for p in sorted(parts)]
            consumer.assign(tps)
            consumer.seek_to_beginning(*tps)

            ops, total = {}, 0
            for msg in consumer:
                total += 1
                if msg.value is None:
                    ops["tombstone"] = ops.get("tombstone", 0) + 1
                    continue
                payload = json.loads(msg.value.decode("utf-8")).get("payload") or {}
                op = payload.get("op")
                ops[op] = ops.get(op, 0) + 1
                if total <= 5:
                    after = payload.get("after") or {}
                    print("offset =", msg.offset, "| op =", op,
                          "| line_id =", after.get("line_id"),
                          "| status =", after.get("status_description"))
                if total >= 5000:
                    break
        finally:
            consumer.close()
        print(f"Сообщений: {total}; по типам: {ops}")
        if total == 0:
            raise ValueError(f"В топике {TOPIC} нет событий")
        return total

    run_logged(task_instance, f"kafka:{TOPIC}", ds, work)


def check_stg_rows(ds, task_instance, **_):
    """Ждёт до 60 с, пока JDBC sink запишет события в osmonov_stg.stg_line_status."""
    def work():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        deadline = time.monotonic() + 60
        while True:
            rows = hook.get_records(
                f"select coalesce(__op, '?'), count(*) from {STG_TABLE} group by 1 order by 1")
            total = sum(n for _, n in rows)
            if total:
                print(f"{STG_TABLE}: {total} строк; по типам: {dict(rows)}")
                return total
            if time.monotonic() > deadline:
                raise TimeoutError(f"За 60 секунд в {STG_TABLE} ничего не появилось")
            time.sleep(5)

    run_logged(task_instance, f"stg:{STG_TABLE}", ds, work)
