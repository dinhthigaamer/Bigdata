"""ML-08: DAG Airflow huấn luyện lại mô hình hằng đêm và đánh giá độ chính xác dự báo."""
import json
import logging
import os
import sys
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

for candidate in (Path(__file__).resolve().parents[2], Path("/opt/workspace")):
    if (candidate / "batch").is_dir() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))

log = logging.getLogger("gbfs.ml.airflow")


def notify_task_failure(context: dict) -> None:
    """Callback ghi log lỗi và gửi cảnh báo Telegram nếu có `TELEGRAM_BOT_TOKEN`."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", context.get("dag_id", "gbfs_nightly_ml_retrain"))
    task_id = getattr(ti, "task_id", context.get("task_id", "unknown"))
    ds = context.get("ds", "unknown")
    exc = context.get("exception", "")
    msg = f"[GBFS ML FAIL] dag={dag_id} task={task_id} date={ds} error={exc}"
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

WORKSPACE_DIR = os.getenv("GBFS_WORKSPACE_DIR", "/opt/workspace")

dag = None
try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator

    default_args = {
        "owner": "ml-layer-nhom18",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_task_failure,
    }

    dag = DAG(
        dag_id="gbfs_nightly_ml_retrain",
        description="ML-08: Đánh giá độ chính xác dự báo và huấn luyện lại mô hình mỗi 7 ngày (chỉ promote khi vượt baseline và models/latest)",
        default_args=default_args,
        start_date=datetime(2026, 11, 1),
        schedule=timedelta(days=7),
        catchup=False,
        max_active_runs=1,
        tags=["gbfs", "ml", "retrain", "evaluation"],
    )

    with dag:
        evaluate_forecast_accuracy = BashOperator(
            task_id="evaluate_forecast_accuracy",
            bash_command=(
                f"cd {WORKSPACE_DIR} && "
                "if [ -n \"${ML_FORECASTS_PATH:-}\" ] && [ -n \"${ML_ACTUALS_PATH:-}\" ]; then "
                "python -m ml.forecast_accuracy --forecasts \"$ML_FORECASTS_PATH\" "
                "--actuals \"$ML_ACTUALS_PATH\" --output \"/tmp/forecast_accuracy_{{ ds }}.json\"; "
                "else "
                "python -m ml.forecast_accuracy --synthetic --output \"/tmp/forecast_accuracy_{{ ds }}.json\"; "
                "fi"
            ),
        )

        retrain_and_register_model = BashOperator(
            task_id="retrain_and_register_model",
            bash_command=(
                f"cd {WORKSPACE_DIR} && "
                "REGISTER_FLAGS=\"--register --run-id {{ run_id }}\" && "
                "if [ -n \"${ML_STORE_DIR:-}\" ]; then "
                "REGISTER_FLAGS=\"$REGISTER_FLAGS --store-dir $ML_STORE_DIR\"; "
                "fi && "
                "if [ \"${ML_WRITE_CH:-0}\" = \"1\" ]; then "
                "REGISTER_FLAGS=\"$REGISTER_FLAGS --write-ch\"; "
                "fi && "
                "if [ -n \"${ML_FEATURES_PATH:-}\" ]; then "
                "python -m ml.forecasting --input \"$ML_FEATURES_PATH\" $REGISTER_FLAGS; "
                "else "
                "python -m ml.forecasting --synthetic $REGISTER_FLAGS; "
                "fi"
            ),
        )

        recluster_stations = BashOperator(
            task_id="recluster_stations",
            bash_command=(
                f"cd {WORKSPACE_DIR} && "
                "CLUSTER_FLAGS=\"--model-output ml/artifacts/cluster_model.pkl\" && "
                "if [ \"${ML_WRITE_CH:-0}\" = \"1\" ]; then "
                "CLUSTER_FLAGS=\"$CLUSTER_FLAGS --write-ch\"; "
                "fi && "
                "if [ -n \"${ML_FEATURES_PATH:-}\" ]; then "
                "python -m ml.clustering --input \"$ML_FEATURES_PATH\" $CLUSTER_FLAGS; "
                "elif [ \"${ML_WRITE_CH:-0}\" = \"1\" ]; then "
                "python -m ml.clustering --from-ch --lookback-days \"${ML_CLUSTER_LOOKBACK_DAYS:-7}\" $CLUSTER_FLAGS; "
                "else "
                "python -m ml.clustering --synthetic $CLUSTER_FLAGS; "
                "fi"
            ),
        )

        evaluate_forecast_accuracy >> retrain_and_register_model >> recluster_stations

except ImportError:
    log.debug("apache-airflow chưa cài cục bộ; bỏ qua đăng ký DAG ML-08.")
