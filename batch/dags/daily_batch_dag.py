"""BAT-T4: DAG Airflow điều phối luồng Batch hằng ngày (Bronze -> Silver -> Data Quality)."""
import json
import logging
import os
import sys
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

for candidate in (Path(__file__).resolve().parents[2], Path("/opt/workspace")):
    if (candidate / "batch").is_dir() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))

from batch.config import BatchConfig, load_config
from batch.storage import list_parquet_files, resolve_pyarrow_fs_and_path

log = logging.getLogger("gbfs.batch.airflow")


def bronze_partition_exists(
    target_date: str,
    dataset: str = "station_status",
    cfg: Optional[BatchConfig] = None,
) -> bool:
    """Kiểm tra phân vùng `year=YYYY/month=MM/day=DD` trong Bronze đã có Parquet chưa."""
    dt = datetime.strptime(target_date, "%Y-%m-%d")
    cfg = cfg or load_config()
    fs, part_root = resolve_pyarrow_fs_and_path(
        cfg,
        "bronze",
        dataset,
        f"year={dt.year:04d}",
        f"month={dt.month:02d}",
        f"day={dt.day:02d}",
    )
    return bool(list_parquet_files(fs, part_root))


def notify_task_failure(context: dict) -> None:
    """Callback ghi log lỗi và gửi cảnh báo Telegram nếu có `TELEGRAM_BOT_TOKEN`."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", context.get("dag_id", "gbfs_daily_batch_pipeline"))
    task_id = getattr(ti, "task_id", context.get("task_id", "unknown"))
    ds = context.get("ds", "unknown")
    exc = context.get("exception", "")
    msg = f"[GBFS Batch FAIL] dag={dag_id} task={task_id} date={ds} error={exc}"
    log.error(msg)

    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if token and chat_id:
        try:
            payload = json.dumps({"chat_id": chat_id, "text": msg}).encode("utf-8")
            req = urllib.request.Request(
                f"https://api.telegram.org/bot{token}/sendMessage",
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            urllib.request.urlopen(req, timeout=10).read()
        except Exception as send_err:
            log.warning("Gửi cảnh báo Telegram thất bại: %s", send_err)


dag = None
try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
    from airflow.sensors.python import PythonSensor

    default_args = {
        "owner": "batch-layer-nhom18",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_task_failure,
    }

    dag = DAG(
        dag_id="gbfs_daily_batch_pipeline",
        description="Pipeline Batch hằng ngày: Bronze -> Silver -> Data Quality -> Gold -> ClickHouse",
        default_args=default_args,
        start_date=datetime(2026, 11, 1),
        schedule="15 0 * * *",
        catchup=False,
        max_active_runs=1,
        tags=["gbfs", "batch", "medallion"],
    )

    with dag:
        wait_for_bronze_partition = PythonSensor(
            task_id="wait_for_bronze_partition",
            python_callable=bronze_partition_exists,
            op_kwargs={"target_date": "{{ ds }}"},
            poke_interval=60,
            timeout=3600,
            mode="reschedule",
        )

        bronze_to_silver = BashOperator(
            task_id="bronze_to_silver",
            bash_command="cd /opt/workspace && python -m batch.bronze_to_silver --date {{ ds }}",
        )

        data_quality_report = BashOperator(
            task_id="data_quality_report",
            bash_command="cd /opt/workspace && python -m batch.data_quality --date {{ ds }}",
        )

        silver_to_gold = BashOperator(
            task_id="silver_to_gold",
            bash_command='cd /opt/workspace && python -m batch.silver_to_gold --date {{ ds }} $([ "${BATCH_SKIP_PROFILE_24H:-false}" = "true" ] && echo "--skip-profile")',
        )

        forecast_features = BashOperator(
            task_id="forecast_features",
            bash_command='cd /opt/workspace && if [ "${BATCH_SKIP_ML_FEATURES:-false}" = "true" ]; then echo "Skipping forecast_features (BATCH_SKIP_ML_FEATURES=true)"; else python -m batch.forecast_features --date {{ ds }}; fi',
        )

        gold_to_clickhouse = BashOperator(
            task_id="gold_to_clickhouse",
            bash_command="cd /opt/workspace && python -m batch.gold_to_clickhouse --date {{ ds }}",
        )

        (
            wait_for_bronze_partition
            >> bronze_to_silver
            >> data_quality_report
            >> silver_to_gold
            >> forecast_features
            >> gold_to_clickhouse
        )

except ImportError:
    log.debug("apache-airflow chưa cài cục bộ; bỏ qua đăng ký DAG.")
