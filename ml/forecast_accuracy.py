"""ML-08: Đánh giá độ chính xác dự báo theo phiên bản mô hình (Forecast vs Actuals).

So sánh giá trị dự báo (`forecast_rt`) với số xe thực tế (`station_status_rt` hoặc
bảng Gold/Silver) theo từng cặp `(model_version, horizon_minutes)` để tạo bảng
đánh giá độ chính xác (`bigdata.forecast_accuracy`).
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

import numpy as np
import pandas as pd

HORIZONS_MINUTES: tuple[int, ...] = (15, 30, 60)

ACCURACY_TABLE_COLUMNS: tuple[str, ...] = (
    "eval_date",
    "model_version",
    "horizon_minutes",
    "mae",
    "rmse",
    "bias",
    "n_samples",
    "evaluated_at",
)


def _normalize_forecasts(forecasts_df: pd.DataFrame) -> pd.DataFrame:
    """Chuẩn hóa bảng dự báo về dạng long: (system_id, station_id, model_version, target_ts, horizon_minutes, predicted_bikes)."""
    if forecasts_df.empty:
        return pd.DataFrame(
            columns=[
                "system_id",
                "station_id",
                "model_version",
                "target_ts",
                "horizon_minutes",
                "predicted_bikes",
            ]
        )

    df = forecasts_df.copy()
    if "model_version" not in df.columns:
        df["model_version"] = "unknown"

    # Nếu đã ở dạng long (có cột horizon_minutes & predicted_bikes)
    if "horizon_minutes" in df.columns and "predicted_bikes" in df.columns:
        if "target_ts" not in df.columns:
            ts_col = "forecast_ts" if "forecast_ts" in df.columns else "feature_ts"
            df["target_ts"] = pd.to_datetime(df[ts_col], utc=True) + pd.to_timedelta(
                df["horizon_minutes"], unit="m"
            )
        else:
            df["target_ts"] = pd.to_datetime(df["target_ts"], utc=True)
        out = df[
            [
                "system_id",
                "station_id",
                "model_version",
                "target_ts",
                "horizon_minutes",
                "predicted_bikes",
            ]
        ].copy()
        out["horizon_minutes"] = out["horizon_minutes"].astype(int)
        out["predicted_bikes"] = pd.to_numeric(out["predicted_bikes"], errors="coerce")
        return out.dropna(subset=["target_ts", "predicted_bikes"])

    # Dạng wide: pred_bikes_15m, pred_bikes_30m, pred_bikes_60m
    ts_col = next(
        (c for c in ("forecast_ts", "feature_ts", "predicted_at") if c in df.columns),
        None,
    )
    if ts_col is None:
        raise ValueError("forecasts_df phải có cột thời gian (forecast_ts, feature_ts hoặc predicted_at).")

    df[ts_col] = pd.to_datetime(df[ts_col], utc=True)
    parts: list[pd.DataFrame] = []
    for h in HORIZONS_MINUTES:
        col = f"pred_bikes_{h}m"
        if col not in df.columns:
            continue
        part = df[["system_id", "station_id", "model_version"]].copy()
        part["horizon_minutes"] = h
        part["target_ts"] = df[ts_col] + pd.to_timedelta(h, unit="m")
        part["predicted_bikes"] = pd.to_numeric(df[col], errors="coerce")
        parts.append(part)

    if not parts:
        raise ValueError("forecasts_df không có cột dự báo nào (pred_bikes_15m/30m/60m hoặc predicted_bikes).")

    return pd.concat(parts, ignore_index=True).dropna(subset=["target_ts", "predicted_bikes"])


def _normalize_actuals(actuals_df: pd.DataFrame) -> pd.DataFrame:
    """Chuẩn hóa bảng số xe thực tế về (system_id, station_id, actual_ts, actual_bikes)."""
    if actuals_df.empty:
        return pd.DataFrame(columns=["system_id", "station_id", "actual_ts", "actual_bikes"])

    df = actuals_df.copy()
    ts_col = next(
        (c for c in ("actual_ts", "ts", "feature_ts", "last_reported") if c in df.columns),
        None,
    )
    if ts_col is None:
        raise ValueError("actuals_df phải có cột thời gian (actual_ts, ts, feature_ts hoặc last_reported).")

    bike_col = next(
        (c for c in ("actual_bikes", "bikes_available", "num_bikes_available") if c in df.columns),
        None,
    )
    if bike_col is None:
        raise ValueError("actuals_df phải có cột số xe (actual_bikes, bikes_available hoặc num_bikes_available).")

    out = pd.DataFrame(
        {
            "system_id": df["system_id"].astype(str),
            "station_id": df["station_id"].astype(str),
            "actual_ts": pd.to_datetime(df[ts_col], utc=True),
            "actual_bikes": pd.to_numeric(df[bike_col], errors="coerce"),
        }
    )
    return out.dropna(subset=["actual_ts", "actual_bikes"])


def evaluate_forecast_accuracy(
    forecasts_df: pd.DataFrame,
    actuals_df: pd.DataFrame,
    *,
    tolerance_minutes: int = 5,
    eval_date: str | None = None,
    evaluated_at: datetime | None = None,
) -> pd.DataFrame:
    """Khớp dự báo với số xe thực tế và tính MAE, RMSE, Bias theo `(model_version, horizon_minutes)`."""
    norm_f = _normalize_forecasts(forecasts_df)
    norm_a = _normalize_actuals(actuals_df)

    if norm_f.empty or norm_a.empty:
        return pd.DataFrame(columns=list(ACCURACY_TABLE_COLUMNS))

    norm_f["system_id"] = norm_f["system_id"].astype(str)
    norm_f["station_id"] = norm_f["station_id"].astype(str)
    norm_f = norm_f.sort_values("target_ts").reset_index(drop=True)
    norm_a = norm_a.sort_values("actual_ts").reset_index(drop=True)

    merged = pd.merge_asof(
        norm_f,
        norm_a,
        left_on="target_ts",
        right_on="actual_ts",
        by=["system_id", "station_id"],
        direction="nearest",
        tolerance=pd.Timedelta(minutes=tolerance_minutes),
    ).dropna(subset=["actual_bikes"])

    if merged.empty:
        return pd.DataFrame(columns=list(ACCURACY_TABLE_COLUMNS))

    now_utc = evaluated_at or datetime.now(timezone.utc)
    eval_date_str = eval_date or now_utc.strftime("%Y-%m-%d")

    merged["error"] = merged["predicted_bikes"] - merged["actual_bikes"]
    merged["abs_error"] = merged["error"].abs()
    merged["sq_error"] = merged["error"] ** 2

    rows: list[dict[str, Any]] = []
    for (version, horizon), grp in merged.groupby(["model_version", "horizon_minutes"], sort=True):
        rows.append(
            {
                "eval_date": eval_date_str,
                "model_version": str(version),
                "horizon_minutes": int(horizon),
                "mae": float(grp["abs_error"].mean()),
                "rmse": float(np.sqrt(grp["sq_error"].mean())),
                "bias": float(grp["error"].mean()),
                "n_samples": int(len(grp)),
                "evaluated_at": now_utc.isoformat(),
            }
        )

    return pd.DataFrame(rows, columns=list(ACCURACY_TABLE_COLUMNS))


def format_clickhouse_rows(accuracy_df: pd.DataFrame) -> list[dict[str, Any]]:
    """Chuyển đổi bảng đánh giá thành danh sách dict sẵn sàng ghi vào ClickHouse `bigdata.forecast_accuracy`."""
    if accuracy_df.empty:
        return []
    return accuracy_df.to_dict(orient="records")


def load_forecasts_and_actuals_from_clickhouse(
    client: object | None = None,
    database: str | None = None,
    lookback_days: int = 7,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Đọc dữ liệu dự báo (`forecast_rt`) và thực tế (`station_status_rt`) từ ClickHouse."""
    db = database or os.getenv("CH_DATABASE") or os.getenv("CH_DB") or "bigdata"
    if client is None:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=os.getenv("CH_HOST", "localhost"),
            port=int(os.getenv("CH_PORT", "8123")),
            username=os.getenv("CH_USER", "bigdata"),
            password=os.getenv("CH_PASSWORD", "bigdata123"),
            database=db,
        )

    now_utc = datetime.now(timezone.utc)
    since = now_utc - timedelta(days=max(1, int(lookback_days)))
    actuals_since = since - timedelta(hours=1)

    forecasts_sql = f"""
    SELECT
        system_id,
        station_id,
        if(model_version != '', model_version, model_name) AS model_version,
        target_ts,
        horizon_min AS horizon_minutes,
        pred_bikes AS predicted_bikes
    FROM {db}.forecast_rt FINAL
    WHERE target_ts >= {{since:DateTime64(3, 'UTC')}}
      AND target_ts <= {{now_utc:DateTime64(3, 'UTC')}}
    """
    f_res = client.query(forecasts_sql, parameters={"since": since, "now_utc": now_utc})
    forecasts_df = pd.DataFrame(f_res.result_rows, columns=f_res.column_names)

    actuals_sql = f"""
    SELECT
        system_id,
        station_id,
        event_ts AS actual_ts,
        num_bikes_available AS bikes_available
    FROM {db}.station_status_rt FINAL
    WHERE event_ts >= {{since:DateTime64(3, 'UTC')}}
    """
    a_res = client.query(actuals_sql, parameters={"since": actuals_since})
    actuals_df = pd.DataFrame(a_res.result_rows, columns=a_res.column_names)

    return forecasts_df, actuals_df


def _generate_synthetic_pair(n_stations: int = 5, n_steps: int = 24) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Tạo dữ liệu giả lập (forecasts, actuals) để kiểm thử nhanh."""
    rng = np.random.default_rng(42)
    base_ts = datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc)
    f_rows: list[dict[str, Any]] = []
    a_rows: list[dict[str, Any]] = []

    for s_idx in range(n_stations):
        sid = f"st_{s_idx:03d}"
        for step in range(n_steps + 12):
            ts = base_ts + timedelta(minutes=5 * step)
            actual = float(max(0, 10 + 4 * np.sin(step / 4.0) + rng.normal(0, 0.8)))
            a_rows.append(
                {
                    "system_id": "nyc",
                    "station_id": sid,
                    "actual_ts": ts,
                    "bikes_available": actual,
                }
            )
            if step < n_steps:
                for ver, noise in (("v1", 1.8), ("v2", 0.9)):
                    f_rows.append(
                        {
                            "system_id": "nyc",
                            "station_id": sid,
                            "forecast_ts": ts,
                            "model_version": ver,
                            "pred_bikes_15m": max(0.0, actual + float(rng.normal(0, noise))),
                            "pred_bikes_30m": max(0.0, actual + float(rng.normal(0, noise * 1.2))),
                            "pred_bikes_60m": max(0.0, actual + float(rng.normal(0, noise * 1.5))),
                        }
                    )

    return pd.DataFrame(f_rows), pd.DataFrame(a_rows)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="ML-08: Đánh giá độ chính xác dự báo theo phiên bản.")
    parser.add_argument("--forecasts", type=Path, help="Đường dẫn file Parquet/CSV chứa dự báo.")
    parser.add_argument("--actuals", type=Path, help="Đường dẫn file Parquet/CSV chứa số xe thực tế.")
    parser.add_argument("--from-ch", action="store_true", help="Đọc dữ liệu dự báo và thực tế từ ClickHouse.")
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=7,
        help="Số ngày dữ liệu lấy từ ClickHouse khi dùng --from-ch (mặc định: 7).",
    )
    parser.add_argument("--output", type=Path, help="Đường dẫn lưu bảng đánh giá (JSON hoặc Parquet).")
    parser.add_argument("--tolerance-minutes", type=int, default=5, help="Ngưỡng khớp thời gian (phút).")
    parser.add_argument("--synthetic", action="store_true", help="Chạy với dữ liệu giả lập.")
    args = parser.parse_args(argv)

    if args.synthetic:
        forecasts_df, actuals_df = _generate_synthetic_pair()
    elif args.from_ch:
        forecasts_df, actuals_df = load_forecasts_and_actuals_from_clickhouse(
            lookback_days=args.lookback_days
        )
        if forecasts_df.empty or actuals_df.empty:
            print(
                f"Không đủ dữ liệu thật trong ClickHouse "
                f"(forecast_rt={len(forecasts_df)}, station_status_rt={len(actuals_df)}); "
                f"bỏ qua đánh giá độ chính xác (KHÔNG chạy synthetic)."
            )
            return
    elif args.forecasts and args.actuals:
        forecasts_df = (
            pd.read_parquet(args.forecasts)
            if args.forecasts.suffix == ".parquet"
            else pd.read_csv(args.forecasts)
        )
        actuals_df = (
            pd.read_parquet(args.actuals)
            if args.actuals.suffix == ".parquet"
            else pd.read_csv(args.actuals)
        )
    else:
        parser.error("Cần truyền --from-ch, --synthetic hoặc cả --forecasts và --actuals.")
        return

    acc_df = evaluate_forecast_accuracy(
        forecasts_df,
        actuals_df,
        tolerance_minutes=args.tolerance_minutes,
    )

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        if args.output.suffix == ".parquet":
            acc_df.to_parquet(args.output, index=False)
        else:
            args.output.write_text(
                json.dumps(format_clickhouse_rows(acc_df), indent=2),
                encoding="utf-8",
            )

    print(acc_df.to_string(index=False))


if __name__ == "__main__":
    main()
