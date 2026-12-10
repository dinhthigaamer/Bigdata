"""BAT-T3: Làm sạch dữ liệu từ Bronze sang Silver (`bronze_to_silver`) và cách ly bản ghi lỗi."""
import argparse
import json
import logging
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from batch.config import ALL_DATASETS, BatchConfig, load_config
from batch.storage import ensure_local_layout, list_parquet_files, resolve_pyarrow_fs_and_path
from common.envelope import (
    StationInfoEnvelope,
    StationStatusEnvelope,
    WeatherEnvelope,
    parse_envelope,
)

log = logging.getLogger("gbfs.batch.silver")

DEDUP_KEYS = {
    "station_status": (["system_id", "station_id", "last_reported"], "ingest_ts"),
    "station_information": (["system_id", "station_id", "event_date"], "updated_at"),
    "weather": (["location_id", "time"], "fetch_time"),
}

# File parquet hợp lệ tối thiểu: "PAR1" + footer + "PAR1" (> 12 bytes)
MIN_PARQUET_SIZE = 12


def _quarantine_date(fetched_at: Optional[str], fallback: str) -> str:
    if fetched_at:
        cand = str(fetched_at)[:10]
        try:
            datetime.strptime(cand, "%Y-%m-%d")
            return cand
        except ValueError:
            pass
    return fallback


def _read_bronze_file(fs: pafs.FileSystem, fpath: str) -> Optional[List[dict]]:
    """Đọc 1 file Bronze Parquet. Trả về None nếu file hỏng/rỗng/không đọc được."""
    try:
        info = fs.get_file_info(fpath)
        if info.size is not None and info.size < MIN_PARQUET_SIZE:
            log.error("File parquet rỗng/quá nhỏ (%s bytes), bỏ qua: %s", info.size, fpath)
            return None
    except Exception as e:  # không lấy được metadata thì vẫn thử đọc
        log.debug("Không lấy được metadata của %s: %s", fpath, e)

    try:
        return pq.read_table(fpath, filesystem=fs).to_pylist()
    except (pa.ArrowException, OSError) as e:
        # ArrowInvalid (thiếu footer/magic bytes), lỗi I/O, lỗi kết nối S3...
        log.error("File parquet hỏng/không đọc được, bỏ qua: %s (%s)", fpath, str(e).splitlines()[0][:200])
        return None


def _parse_to_silver_row(dataset: str, raw_envelope: str) -> dict:
    """Parse envelope và chuẩn hóa `event_date` về UTC."""
    env = parse_envelope(raw_envelope)
    p = env.payload

    if dataset == "station_status":
        if not isinstance(env, StationStatusEnvelope):
            raise ValueError(f"record_type không khớp: {env.record_type}")
        if p.last_reported is None:
            raise ValueError("missing_last_reported")
        row = p.model_dump(exclude={"extra", "vehicle_types_available"})
        row["fetched_at"] = env.fetched_at
        row["event_date"] = p.last_reported.astimezone(timezone.utc).strftime("%Y-%m-%d")
        return row

    if dataset == "station_information":
        if not isinstance(env, StationInfoEnvelope):
            raise ValueError(f"record_type không khớp: {env.record_type}")
        row = p.model_dump(exclude={"extra"})
        row["fetched_at"] = env.fetched_at
        row["event_date"] = p.updated_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
        return row

    if dataset == "weather":
        if not isinstance(env, WeatherEnvelope):
            raise ValueError(f"record_type không khớp: {env.record_type}")
        row = p.model_dump()
        row["fetched_at"] = env.fetched_at
        row["event_date"] = p.time.astimezone(timezone.utc).strftime("%Y-%m-%d")
        return row

    raise ValueError(f"dataset không hợp lệ: {dataset}")


def process_dataset(cfg: BatchConfig, dataset: str, target_date: Optional[str] = None) -> dict:
    """Đọc Bronze Parquet, lọc lỗi sang quarantine và khử trùng lặp ghi Silver."""
    fs, bronze_root = resolve_pyarrow_fs_and_path(cfg, "bronze", dataset)
    files = list_parquet_files(fs, bronze_root)

    valid_rows: List[dict] = []
    quarantine_rows: List[dict] = []
    corrupt_files: List[str] = []
    errors: Counter = Counter()
    now_utc = datetime.now(timezone.utc)
    today_str = now_utc.strftime("%Y-%m-%d")
    bronze_count = 0

    for fpath in files:
        rows = _read_bronze_file(fs, fpath)
        if rows is None:
            corrupt_files.append(fpath)
            errors["corrupt_parquet_file"] += 1
            continue

        for r in rows:
            bronze_count += 1
            raw = r.get("raw_envelope") or ""
            try:
                clean = _parse_to_silver_row(dataset, raw)
                if not target_date or clean["event_date"] == target_date:
                    valid_rows.append(clean)
            except Exception as e:
                reason = (str(e).splitlines() or [type(e).__name__])[0][:120]
                errors[reason] += 1
                quarantine_rows.append({
                    "dataset": dataset,
                    "error_reason": reason,
                    "raw_envelope": str(raw),
                    "message_key": r.get("message_key"),
                    "source_file": fpath,
                    "quarantined_at": now_utc,
                    "event_date": target_date or _quarantine_date(r.get("fetched_at"), today_str),
                })

    if corrupt_files:
        log.warning("[%s] %d/%d file bronze bị hỏng và đã bị bỏ qua: %s",
                    dataset, len(corrupt_files), len(files), corrupt_files)

    if quarantine_rows:
        q_fs, q_root = resolve_pyarrow_fs_and_path(cfg, "silver", "quarantine", dataset)
        by_date: Dict[str, List[dict]] = {}
        for item in quarantine_rows:
            by_date.setdefault(item["event_date"], []).append(item)
        for ev_date, items in by_date.items():
            part_dir = f"{q_root}/date={ev_date}"
            if isinstance(q_fs, pafs.LocalFileSystem):
                Path(part_dir).mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pylist(items), f"{part_dir}/quarantine.parquet", filesystem=q_fs)

    dedup_removed = 0
    silver_written = 0
    if valid_rows:
        df = pd.DataFrame(valid_rows)
        subset_cols, order_col = DEDUP_KEYS[dataset]
        before = len(df)
        df = df.sort_values([order_col, "fetched_at"]).drop_duplicates(subset=subset_cols, keep="last")
        dedup_removed = before - len(df)
        silver_written = len(df)

        s_fs, silver_root = resolve_pyarrow_fs_and_path(cfg, "silver", dataset)
        for ev_date, group_df in df.groupby("event_date"):
            part_dir = f"{silver_root}/date={ev_date}"
            if isinstance(s_fs, pafs.LocalFileSystem):
                Path(part_dir).mkdir(parents=True, exist_ok=True)
            out_table = pa.Table.from_pandas(group_df, preserve_index=False)
            pq.write_table(out_table, f"{part_dir}/data.parquet", filesystem=s_fs, compression="snappy")

    log.info(
        "[%s] files=%d | corrupt_files=%d | bronze=%d | valid=%d | quarantine=%d | dedup_removed=%d | silver=%d",
        dataset, len(files), len(corrupt_files), bronze_count, len(valid_rows),
        len(quarantine_rows), dedup_removed, silver_written,
    )
    return {
        "dataset": dataset,
        "bronze_files": len(files),
        "corrupt_files": corrupt_files,
        "bronze_rows": bronze_count,
        "valid_rows": len(valid_rows),
        "quarantined_rows": len(quarantine_rows),
        "duplicates_removed": dedup_removed,
        "silver_rows_written": silver_written,
        "errors": dict(errors),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T3: Làm sạch và khử trùng lặp Bronze -> Silver")
    ap.add_argument("--dataset", choices=list(ALL_DATASETS) + ["all"], default="all")
    ap.add_argument("--date", default=None)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    ensure_local_layout(cfg)

    datasets = list(ALL_DATASETS) if args.dataset == "all" else [args.dataset]
    stats = [process_dataset(cfg, ds, target_date=args.date) for ds in datasets]
    print("\nTổng kết bronze_to_silver:", json.dumps(stats, indent=2, ensure_ascii=False))

    total_corrupt = sum(len(s["corrupt_files"]) for s in stats)
    if total_corrupt:
        print(f"\nCẢNH BÁO: {total_corrupt} file bronze hỏng đã bị bỏ qua (xem 'corrupt_files' ở trên).")


if __name__ == "__main__":
    main()