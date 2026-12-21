"""BAT-T3: Làm sạch dữ liệu từ Bronze sang Silver theo lô tiết kiệm RAM."""
import argparse
import gc
import json
import logging
import re
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from batch.config import ALL_DATASETS, SILVER_CHUNK_SIZE, BatchConfig, load_config
from batch.storage import (
    ensure_local_layout,
    list_parquet_files,
    parse_silver_row_fast,
    read_parquet_table_safe,
    resolve_pyarrow_fs_and_path,
)

log = logging.getLogger("gbfs.batch.silver")

DEDUP_KEYS = {
    "station_status": (["system_id", "station_id", "last_reported"], "ingest_ts"),
    "station_information": (["system_id", "station_id", "event_date"], "updated_at"),
    "weather": (["location_id", "time"], "fetch_time"),
}

BRONZE_COLUMNS = ["raw_envelope", "message_key", "fetched_at"]
QUARANTINE_FLUSH_SIZE = 20000
MAX_PENDING_TABLES = 6
_DATE_PART_RE = re.compile(r"year=(\d{4})/month=(\d{2})/day=(\d{2})")


def _quarantine_date(fetched_at: Optional[str], fallback: str) -> str:
    if fetched_at:
        cand = str(fetched_at)[:10]
        try:
            datetime.strptime(cand, "%Y-%m-%d")
            return cand
        except ValueError:
            pass
    return fallback


def _discover_bronze_groups(
    cfg: BatchConfig,
    fs: pafs.FileSystem,
    dataset: str,
    target_date: Optional[str],
) -> List[Tuple[str, List[str]]]:
    """Lọc đúng phân vùng ngày ở Bronze khi có `--date`, hoặc gom từng ngày để xử lý cuốn chiếu."""
    if target_date:
        dt = datetime.strptime(target_date, "%Y-%m-%d")
        next_dt = dt + timedelta(days=1)
        _, day_root = resolve_pyarrow_fs_and_path(
            cfg, "bronze", dataset, f"year={dt.year:04d}", f"month={dt.month:02d}", f"day={dt.day:02d}"
        )
        _, next_h0_root = resolve_pyarrow_fs_and_path(
            cfg, "bronze", dataset,
            f"year={next_dt.year:04d}", f"month={next_dt.month:02d}", f"day={next_dt.day:02d}", "hour=00",
        )
        files = sorted(set(list_parquet_files(fs, day_root) + list_parquet_files(fs, next_h0_root)))
        return [(target_date, files)] if files else []

    _, bronze_root = resolve_pyarrow_fs_and_path(cfg, "bronze", dataset)
    all_files = list_parquet_files(fs, bronze_root)
    if not all_files:
        return []
    grouped: Dict[str, List[str]] = defaultdict(list)
    for fpath in all_files:
        m = _DATE_PART_RE.search(fpath.replace("\\", "/"))
        key = f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else "unknown"
        grouped[key].append(fpath)
    return [(k, grouped[k]) for k in sorted(grouped)]


def _dedup_dataframe(df: pd.DataFrame, dataset: str) -> Tuple[pd.DataFrame, int]:
    subset_cols, order_col = DEDUP_KEYS[dataset]
    before = len(df)
    deduped = df.sort_values([order_col, "fetched_at"]).drop_duplicates(subset=subset_cols, keep="last")
    return deduped, before - len(deduped)


def _compact_tables(tables: List[pa.Table], dataset: str) -> Tuple[pa.Table, int]:
    df = pd.concat([t.to_pandas() for t in tables], ignore_index=True)
    deduped, removed = _dedup_dataframe(df, dataset)
    return pa.Table.from_pandas(deduped, preserve_index=False), removed


def _flush_silver_chunk(
    chunk_rows: List[dict],
    dataset: str,
    pending_silver: Dict[str, List[pa.Table]],
) -> int:
    if not chunk_rows:
        return 0
    df = pd.DataFrame(chunk_rows)
    chunk_rows.clear()
    deduped, removed = _dedup_dataframe(df, dataset)
    for ev_date, group_df in deduped.groupby("event_date", sort=False):
        ev_key = str(ev_date)
        pending_silver[ev_key].append(pa.Table.from_pandas(group_df, preserve_index=False))
        if len(pending_silver[ev_key]) >= MAX_PENDING_TABLES:
            compact_tbl, extra_removed = _compact_tables(pending_silver[ev_key], dataset)
            pending_silver[ev_key] = [compact_tbl]
            removed += extra_removed
    return removed


def _flush_quarantine_buf(
    quarantine_buf: List[dict],
    pending_quarantine: Dict[str, List[pa.Table]],
) -> None:
    if not quarantine_buf:
        return
    by_date: Dict[str, List[dict]] = defaultdict(list)
    for item in quarantine_buf:
        by_date[item["event_date"]].append(item)
    quarantine_buf.clear()
    for ev_date, items in by_date.items():
        pending_quarantine[ev_date].append(pa.Table.from_pylist(items))


def _write_pending_silver(
    cfg: BatchConfig,
    dataset: str,
    pending_silver: Dict[str, List[pa.Table]],
    written_counts: Dict[str, int],
) -> int:
    if not pending_silver:
        return 0
    s_fs, silver_root = resolve_pyarrow_fs_and_path(cfg, "silver", dataset)
    removed_total = 0
    for ev_date in sorted(pending_silver):
        tables = pending_silver.pop(ev_date)
        part_dir = f"{silver_root}/date={ev_date}"
        out_path = f"{part_dir}/data.parquet"
        prev_count = written_counts.get(ev_date, 0)
        if prev_count > 0:
            prev_tbl = read_parquet_table_safe(s_fs, out_path)
            if prev_tbl is not None:
                tables.insert(0, prev_tbl)
        merged_tbl, removed = _compact_tables(tables, dataset)
        removed_total += removed
        if isinstance(s_fs, pafs.LocalFileSystem):
            Path(part_dir).mkdir(parents=True, exist_ok=True)
        pq.write_table(merged_tbl, out_path, filesystem=s_fs, compression="snappy")
        written_counts[ev_date] = merged_tbl.num_rows
    return removed_total


def _write_pending_quarantine(
    cfg: BatchConfig,
    dataset: str,
    pending_quarantine: Dict[str, List[pa.Table]],
    written_dates: set,
) -> None:
    if not pending_quarantine:
        return
    q_fs, q_root = resolve_pyarrow_fs_and_path(cfg, "silver", "quarantine", dataset)
    for ev_date in sorted(pending_quarantine):
        tables = pending_quarantine.pop(ev_date)
        part_dir = f"{q_root}/date={ev_date}"
        out_path = f"{part_dir}/quarantine.parquet"
        if ev_date in written_dates:
            prev_tbl = read_parquet_table_safe(q_fs, out_path)
            if prev_tbl is not None:
                tables.insert(0, prev_tbl)
        merged_tbl = pa.concat_tables(tables, promote_options="default") if len(tables) > 1 else tables[0]
        if isinstance(q_fs, pafs.LocalFileSystem):
            Path(part_dir).mkdir(parents=True, exist_ok=True)
        pq.write_table(merged_tbl, out_path, filesystem=q_fs, compression="snappy")
        written_dates.add(ev_date)


def process_dataset(
    cfg: BatchConfig,
    dataset: str,
    target_date: Optional[str] = None,
    chunk_size: int = SILVER_CHUNK_SIZE,
) -> dict:
    """Đọc cuốn chiếu Bronze Parquet theo lô, khử trùng lặp ghi Silver và tách lỗi sang quarantine."""
    fs, _ = resolve_pyarrow_fs_and_path(cfg, "bronze", dataset)
    groups = _discover_bronze_groups(cfg, fs, dataset, target_date)
    total_files = sum(len(flist) for _, flist in groups)
    t0 = time.monotonic()
    log.info("[%s] Bắt đầu xử lý %d file Bronze (%d ngày, chunk=%d)", dataset, total_files, len(groups), chunk_size)

    corrupt_files: List[str] = []
    errors: Counter = Counter()
    now_utc = datetime.now(timezone.utc)
    today_str = now_utc.strftime("%Y-%m-%d")

    bronze_count = 0
    valid_count = 0
    quarantine_count = 0
    dedup_removed = 0
    files_done = 0
    next_row_log = 100000

    written_silver_counts: Dict[str, int] = {}
    written_quarantine_dates: set = set()

    for group_key, files in groups:
        chunk_rows: List[dict] = []
        quarantine_buf: List[dict] = []
        pending_silver: Dict[str, List[pa.Table]] = defaultdict(list)
        pending_quarantine: Dict[str, List[pa.Table]] = defaultdict(list)

        for fpath in files:
            files_done += 1
            tbl = read_parquet_table_safe(fs, fpath, columns=BRONZE_COLUMNS)
            if tbl is None:
                corrupt_files.append(fpath)
                errors["corrupt_parquet_file"] += 1
                continue

            for batch in tbl.to_batches(max_chunksize=chunk_size):
                raw_col = batch.column(0).to_pylist()
                key_col = batch.column(1).to_pylist()
                fetch_col = batch.column(2).to_pylist()

                for raw_val, msg_key, fetched_at in zip(raw_col, key_col, fetch_col):
                    bronze_count += 1
                    raw = raw_val or ""
                    try:
                        clean = parse_silver_row_fast(dataset, raw)
                        if not target_date or clean["event_date"] == target_date:
                            valid_count += 1
                            chunk_rows.append(clean)
                    except Exception as e:
                        quarantine_count += 1
                        reason = (str(e).splitlines() or [type(e).__name__])[0][:120]
                        errors[reason] += 1
                        quarantine_buf.append({
                            "dataset": dataset,
                            "error_reason": reason,
                            "raw_envelope": str(raw),
                            "message_key": msg_key,
                            "source_file": fpath,
                            "quarantined_at": now_utc,
                            "event_date": target_date or _quarantine_date(fetched_at, today_str),
                        })

                    if len(chunk_rows) >= chunk_size:
                        dedup_removed += _flush_silver_chunk(chunk_rows, dataset, pending_silver)
                    if len(quarantine_buf) >= QUARANTINE_FLUSH_SIZE:
                        _flush_quarantine_buf(quarantine_buf, pending_quarantine)

            if files_done % 10 == 0 or bronze_count >= next_row_log:
                log.info(
                    "[%s] Tiến độ %d/%d file (nhóm %s) | bronze=%d | valid=%d | quarantine=%d | %.1fs",
                    dataset, files_done, total_files, group_key,
                    bronze_count, valid_count, quarantine_count, time.monotonic() - t0,
                )
                while bronze_count >= next_row_log:
                    next_row_log += 100000

        dedup_removed += _flush_silver_chunk(chunk_rows, dataset, pending_silver)
        _flush_quarantine_buf(quarantine_buf, pending_quarantine)
        dedup_removed += _write_pending_silver(cfg, dataset, pending_silver, written_silver_counts)
        _write_pending_quarantine(cfg, dataset, pending_quarantine, written_quarantine_dates)
        gc.collect()

    if corrupt_files:
        log.warning("[%s] %d/%d file bronze bị hỏng và đã bị bỏ qua.", dataset, len(corrupt_files), total_files)

    silver_written = sum(written_silver_counts.values())
    log.info(
        "[%s] files=%d | corrupt=%d | bronze=%d | valid=%d | quarantine=%d | dedup_removed=%d | silver=%d | %.1fs",
        dataset, total_files, len(corrupt_files), bronze_count, valid_count,
        quarantine_count, dedup_removed, silver_written, time.monotonic() - t0,
    )
    return {
        "dataset": dataset,
        "bronze_files": total_files,
        "corrupt_files": corrupt_files,
        "bronze_rows": bronze_count,
        "valid_rows": valid_count,
        "quarantined_rows": quarantine_count,
        "duplicates_removed": dedup_removed,
        "silver_rows_written": silver_written,
        "errors": dict(errors),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T3: Làm sạch và khử trùng lặp Bronze -> Silver")
    ap.add_argument("--dataset", choices=list(ALL_DATASETS) + ["all"], default="all")
    ap.add_argument("--date", default=None)
    ap.add_argument("--chunk-size", type=int, default=SILVER_CHUNK_SIZE)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    ensure_local_layout(cfg)

    datasets = list(ALL_DATASETS) if args.dataset == "all" else [args.dataset]
    stats = [process_dataset(cfg, ds, target_date=args.date, chunk_size=args.chunk_size) for ds in datasets]
    print("\nTổng kết bronze_to_silver:", json.dumps(stats, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
