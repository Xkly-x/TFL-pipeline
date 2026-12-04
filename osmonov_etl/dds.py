"""dds.py: вызов процедур слоя DDS"""
from .common import DDS, ODS, call_and_count, run_logged, snapshot_ts


def load_reference(ds, task_instance, **_):
    run_logged(task_instance, f"{ODS}.ods_line/ods_stop", ds, lambda: call_and_count(
        f"{DDS}.sp_load_reference", (), f"select count(*) from {DDS}.dds_stop"))


def load_arrival(ds, data_interval_end, task_instance, **_):
    snap = snapshot_ts(data_interval_end)
    run_logged(task_instance, f"{ODS}.ods_arrival", ds, lambda: call_and_count(
        f"{DDS}.sp_load_arrival", (snap,),
        f"select count(*) from {DDS}.dds_arrival where snapshot_ts = %s", (snap,)))


def load_line_status(ds, task_instance, **_):
    """SCD2 статуса линий: пересобирает историю версий из событий CDC в osmonov_stg.stg_line_status."""
    run_logged(task_instance, "osmonov_stg.stg_line_status", ds, lambda: call_and_count(
        f"{DDS}.sp_load_dds_line_status", (), f"select count(*) from {DDS}.dds_line_status"))
