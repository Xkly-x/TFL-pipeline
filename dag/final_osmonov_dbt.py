"""final_osmonov_dbt: dbt build — тесты Core, витрины dbt и сверка с витринами DAG."""
import sys
from pathlib import Path

import pendulum

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from _lib.tenant import student_dag 
from airflow.operators.python import PythonOperator 
from osmonov_etl import dbt_run 

with student_dag(
    caller_file=__file__,
    dag_id="final_osmonov_dbt",
    description="Финальный проект: dbt build витрин и сверка с витринами DAG",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bishkek"),
    schedule=None,
    catchup=False,
    tags=["students", "final", "tfl", "dbt"],
) as dag:

    PythonOperator(task_id="dbt_build", python_callable=dbt_run.dbt_build)
