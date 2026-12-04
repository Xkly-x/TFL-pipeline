"""final_osmonov_cdc_connector: Debezium source и JDBC sink для статуса линий, проверка потока."""
import sys
from datetime import timedelta
from pathlib import Path

import pendulum

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from _lib.tenant import student_dag 
from airflow.operators.python import PythonOperator 
from osmonov_etl import cdc, status_poll 

RETRY = dict(retries=2, retry_delay=timedelta(seconds=30))

with student_dag(
    caller_file=__file__,
    dag_id="final_osmonov_cdc_connector",
    description="Финальный проект: Debezium source + JDBC sink статуса линий",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bishkek"),
    schedule=None,
    catchup=False,
    tags=["students", "final", "tfl", "cdc"],
) as dag:

    t_src = PythonOperator(task_id="ensure_cdc_source", python_callable=status_poll.ensure_source)
    t_reg = PythonOperator(task_id="register_connector", python_callable=cdc.register_connector, **RETRY)
    t_chk = PythonOperator(task_id="check_connector", python_callable=cdc.check_connector)
    t_sink = PythonOperator(task_id="register_sink", python_callable=cdc.register_sink, **RETRY)
    t_chk_sink = PythonOperator(task_id="check_sink", python_callable=cdc.check_sink)
    t_peek = PythonOperator(task_id="peek_topic", python_callable=cdc.peek_topic)
    t_stg = PythonOperator(task_id="check_stg_rows", python_callable=cdc.check_stg_rows)

    t_src >> t_reg >> t_chk >> t_sink >> t_chk_sink >> t_peek >> t_stg
