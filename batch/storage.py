"""Quản lý kết nối lưu trữ (S3A / MinIO / SeaweedFS / Local) và khởi tạo SparkSession."""
import argparse
import json
import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, List, Optional, Tuple, Union

import pandas as pd
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from batch.config import ALL_DATASETS, PINNED_VERSIONS, SPARK_JARS_PACKAGES, BatchConfig, load_config
from common.envelope import parse_envelope
from common.virtual_station import get_operator

log = logging.getLogger("gbfs.batch.storage")

MIN_PARQUET_SIZE = 12
PARQUET_ROW_GROUP_SIZE = 128_000


def get_bucket_name(cfg: BatchConfig, layer: str) -> str:
    """Trả về tên bucket ứng với từng tầng Medallion."""
    mapping = {
        "bronze": cfg.storage.bronze_bucket,
        "silver": cfg.storage.silver_bucket,
        "gold": cfg.storage.gold_bucket,
        "checkpoints": cfg.storage.checkpoint_bucket,
    }
    if layer not in mapping:
        raise ValueError(f"Tầng lưu trữ không hợp lệ: {layer} (chọn trong {list(mapping)})")
    return mapping[layer]


def resolve_spark_uri(cfg: BatchConfig, layer: str, *subpaths: str) -> str:
    """Trả về URI dùng cho Spark (`s3a://...` hoặc đường dẫn local)."""
    bucket = get_bucket_name(cfg, layer)
    clean_parts = [str(p).strip("/") for p in subpaths if p]
    suffix = "/".join(clean_parts)

    if cfg.storage.backend == "s3a":
        return f"s3a://{bucket}/{suffix}" if suffix else f"s3a://{bucket}"

    target = cfg.storage.local_root / bucket
    for part in clean_parts:
        target = target / part
    return str(target.resolve())


def resolve_pyarrow_fs_and_path(
    cfg: BatchConfig, layer: str, *subpaths: str
) -> Tuple[pafs.FileSystem, str]:
    """Trả về cặp (PyArrow FileSystem, đường dẫn) cho Local hoặc S3/MinIO."""
    bucket = get_bucket_name(cfg, layer)
    clean_parts = [str(p).strip("/") for p in subpaths if p]

    if cfg.storage.backend == "s3a":
        endpoint = cfg.s3.endpoint
        scheme = "https" if endpoint.startswith("https://") or cfg.s3.ssl_enabled else "http"
        host_port = endpoint.replace("https://", "").replace("http://", "").strip("/")
        fs = pafs.S3FileSystem(
            access_key=cfg.s3.access_key,
            secret_key=cfg.s3.secret_key,
            endpoint_override=host_port,
            scheme=scheme,
            region=cfg.s3.region,
        )
        return fs, "/".join([bucket] + clean_parts)

    fs = pafs.LocalFileSystem()
    target = cfg.storage.local_root / bucket
    for part in clean_parts:
        target = target / part
    return fs, str(target.resolve()).replace("\\", "/")


def ensure_local_layout(cfg: Optional[BatchConfig] = None) -> None:
    """Tạo sẵn cây thư mục Bronze/Silver/Gold/Quarantine/Checkpoints khi chạy local."""
    cfg = cfg or load_config()
    if cfg.storage.backend != "local":
        return

    root = cfg.storage.local_root
    for layer in ("bronze", "silver", "gold", "checkpoints"):
        bucket = get_bucket_name(cfg, layer)
        for ds in ALL_DATASETS:
            (root / bucket / ds).mkdir(parents=True, exist_ok=True)
    for ds in ALL_DATASETS:
        (root / cfg.storage.silver_bucket / "quarantine" / ds).mkdir(parents=True, exist_ok=True)
    for gold_sub in ("dq_reports", "station_hourly", "station_profile_24h", "forecast_features"):
        (root / cfg.storage.gold_bucket / gold_sub).mkdir(parents=True, exist_ok=True)


def parse_envelope_compat(raw: Union[dict, str, bytes]):
    """Parse envelope và chuẩn hóa trường hợp `record_type == 'station.status'` bị gõ lệch ở main."""
    obj: Any = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    if isinstance(obj, dict) and obj.get("record_type") == "station.status":
        obj = dict(obj)
        obj["record_type"] = "station_status"
    return parse_envelope(obj)


_WEATHER_OPTIONAL_COLS = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "snowfall",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
    "visibility",
    "weather_code",
)
_WEATHER_ALLOWED_KEYS = frozenset({
    "location_id", "latitude", "longitude", "time", "fetch_time",
    "data_type", "source", "interval", *_WEATHER_OPTIONAL_COLS,
})


def _parse_utc_dt(value: Any, *, allow_none: bool = False) -> Optional[datetime]:
    if value is None or isinstance(value, bool):
        if allow_none:
            return None
        raise ValueError("thiếu timestamp")
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, (int, float)):
        if value <= 86400:
            if allow_none:
                return None
            raise ValueError(f"timestamp không hợp lệ: {value}")
        dt = datetime.fromtimestamp(value, tz=timezone.utc)
    else:
        s = str(value)
        if not s:
            if allow_none:
                return None
            raise ValueError("timestamp rỗng")
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        dt = datetime.fromisoformat(s)
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _require_nonneg_int(val: Any, name: str) -> int:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"{name} không hợp lệ: {val}")
    n = int(val)
    if n < 0:
        raise ValueError(f"{name} phải >= 0: {n}")
    return n


def _optional_nonneg_int(val: Any, name: str) -> Optional[int]:
    if val is None:
        return None
    return _require_nonneg_int(val, name)


def parse_silver_row_fast(dataset: str, raw_envelope: str) -> dict:
    """Parse nhanh envelope JSON và kiểm tra schema tương đương Pydantic cho Bronze -> Silver/DQ."""
    obj = json.loads(raw_envelope)
    if not isinstance(obj, dict):
        raise ValueError("envelope phải là JSON object")

    schema_ver = obj.get("schema_version", "1.0")
    if str(schema_ver).split(".")[0] != "1":
        raise ValueError(f"schema_version không hỗ trợ: {schema_ver}")

    record_type = obj.get("record_type")
    if record_type == "station.status":
        record_type = "station_status"

    p = obj.get("payload")
    if not isinstance(p, dict):
        raise ValueError("thiếu payload object")

    fetched_at = _parse_utc_dt(obj.get("fetched_at"), allow_none=True)

    if dataset == "station_status":
        if record_type != "station_status":
            raise ValueError(f"record_type không khớp: {record_type}")
        is_virtual = bool(p.get("is_virtual", False))
        lr = _parse_utc_dt(p.get("last_reported"), allow_none=True)
        if lr is None:
            if is_virtual:
                lr = _parse_utc_dt(p["snapshot_ts"])
            else:
                raise ValueError("missing_last_reported")
        snap = _parse_utc_dt(p["snapshot_ts"])
        ingest_ts = _parse_utc_dt(p["ingest_ts"])
        lbr = p.get("low_battery_ratio")
        return {
            "system_id": str(p["system_id"]),
            "station_id": str(p["station_id"]),
            "operator": str(p.get("operator") or get_operator(str(p["system_id"]))),
            "h3_cell": None if p.get("h3_cell") is None else str(p.get("h3_cell")),
            "is_virtual": is_virtual,
            "snapshot_ts": snap,
            "last_reported": lr,
            "num_bikes_available": _require_nonneg_int(p["num_bikes_available"], "num_bikes_available"),
            "num_bikes_disabled": _require_nonneg_int(p.get("num_bikes_disabled", 0), "num_bikes_disabled"),
            "num_docks_available": _optional_nonneg_int(p.get("num_docks_available"), "num_docks_available"),
            "num_docks_disabled": _require_nonneg_int(p.get("num_docks_disabled", 0), "num_docks_disabled"),
            "num_ebikes_available": _optional_nonneg_int(p.get("num_ebikes_available"), "num_ebikes_available"),
            "low_battery_count": _optional_nonneg_int(p.get("low_battery_count"), "low_battery_count"),
            "low_battery_ratio": None if lbr is None else float(lbr),
            "is_installed": bool(p["is_installed"]),
            "is_renting": bool(p["is_renting"]),
            "is_returning": bool(p["is_returning"]),
            "source_version": str(p["source_version"]),
            "ingest_ts": ingest_ts,
            "fetched_at": fetched_at,
            "event_date": lr.strftime("%Y-%m-%d"),
        }

    if dataset == "station_information":
        if record_type != "station_information":
            raise ValueError(f"record_type không khớp: {record_type}")
        upd = _parse_utc_dt(p["updated_at"])
        short = p.get("short_name")
        cap = p.get("capacity")
        rid = p.get("region_id")
        return {
            "system_id": str(p["system_id"]),
            "station_id": str(p["station_id"]),
            "operator": str(p.get("operator") or get_operator(str(p["system_id"]))),
            "h3_cell": None if p.get("h3_cell") is None else str(p.get("h3_cell")),
            "is_virtual": bool(p.get("is_virtual", False)),
            "name": str(p["name"]),
            "short_name": None if short is None else str(short),
            "lat": float(p["lat"]),
            "lon": float(p["lon"]),
            "capacity": None if cap is None else int(cap),
            "region_id": None if rid is None else str(rid),
            "is_charging": bool(p.get("is_charging", False)),
            "source_version": str(p["source_version"]),
            "updated_at": upd,
            "fetched_at": fetched_at,
            "event_date": upd.strftime("%Y-%m-%d"),
        }

    if dataset == "vehicle_status":
        if record_type != "free_bike_status":
            raise ValueError(f"record_type không khớp: {record_type}")
        vid = p.get("vehicle_id") or p.get("bike_id")
        if vid is None:
            raise ValueError("missing_vehicle_id")
        snap = _parse_utc_dt(p["snapshot_ts"])
        lr = _parse_utc_dt(p.get("last_reported"), allow_none=True) or snap
        feed_lu = _parse_utc_dt(p.get("feed_last_updated"), allow_none=True) or snap
        ingest_ts = _parse_utc_dt(p["ingest_ts"])
        lat_val = p.get("lat")
        lon_val = p.get("lon")
        range_val = p.get("current_range_meters")
        vtid = p.get("vehicle_type_id")
        return {
            "system_id": str(p["system_id"]),
            "operator": str(p.get("operator") or get_operator(str(p["system_id"]))),
            "vehicle_id": str(vid),
            "vehicle_type": str(p.get("vehicle_type") or "unknown"),
            "vehicle_type_id": None if vtid is None else str(vtid),
            "lat": None if lat_val is None else float(lat_val),
            "lon": None if lon_val is None else float(lon_val),
            "is_disabled": bool(p.get("is_disabled", False)),
            "is_reserved": bool(p.get("is_reserved", False)),
            "current_range_meters": None if range_val is None else float(range_val),
            "feed_last_updated": feed_lu,
            "last_reported": lr,
            "snapshot_ts": snap,
            "ingest_ts": ingest_ts,
            "source_version": str(p["source_version"]),
            "fetched_at": fetched_at,
            "event_date": snap.strftime("%Y-%m-%d"),
        }

    if dataset == "weather":
        if record_type != "weather_message":
            raise ValueError(f"record_type không khớp: {record_type}")
        extra = set(p.keys()) - _WEATHER_ALLOWED_KEYS
        if extra:
            raise ValueError(f"trường thời tiết không hợp lệ: {sorted(extra)}")
        data_type = p.get("data_type")
        if data_type not in ("observed", "forecast"):
            raise ValueError(f"data_type không hợp lệ: {data_type}")
        source = p.get("source", "open_meteo")
        if source != "open_meteo":
            raise ValueError(f"source không hợp lệ: {source}")
        tm = _parse_utc_dt(p["time"])
        fetch_time = _parse_utc_dt(p["fetch_time"])
        row = {
            "location_id": str(p["location_id"]),
            "latitude": float(p["latitude"]),
            "longitude": float(p["longitude"]),
            "time": tm,
            "fetch_time": fetch_time,
            "data_type": data_type,
            "source": source,
            "interval": int(p["interval"]),
            "fetched_at": fetched_at,
            "event_date": tm.strftime("%Y-%m-%d"),
        }
        for col in _WEATHER_OPTIONAL_COLS:
            row[col] = p.get(col)
        return row

    raise ValueError(f"dataset không hợp lệ: {dataset}")


def read_parquet_table_safe(
    fs: pafs.FileSystem,
    fpath: str,
    columns: Optional[List[str]] = None,
) -> Optional[pa.Table]:
    """Đọc 1 file Parquet an toàn; trả về None nếu file rỗng hoặc hỏng."""
    try:
        info = fs.get_file_info(fpath)
        if info.size is not None and info.size < MIN_PARQUET_SIZE:
            log.error("File parquet rỗng/quá nhỏ (%s bytes), bỏ qua: %s", info.size, fpath)
            return None
    except Exception as e:
        log.debug("Không lấy được metadata của %s: %s", fpath, e)

    try:
        # Đọc trực tiếp file bằng ParquetFile để không bị PyArrow tự ghép cột Hive (year/month/day/hour/date)
        with fs.open_input_file(fpath) as handle:
            pf = pq.ParquetFile(handle)
            return pf.read(columns=columns)
    except (pa.ArrowException, OSError) as e:
        log.error("File parquet hỏng/không đọc được, bỏ qua: %s (%s)", fpath, str(e).splitlines()[0][:200])
        return None


def list_parquet_files(fs: pafs.FileSystem, root_path: str) -> List[str]:
    """Liệt kê đệ quy các file `.parquet` dưới `root_path`."""
    selector = pafs.FileSelector(root_path, allow_not_found=True, recursive=True)
    try:
        infos = fs.get_file_info(selector)
    except Exception:
        return []
    return sorted(i.path for i in infos if i.type == pafs.FileType.File and i.path.endswith(".parquet"))


def list_date_partitions(cfg: BatchConfig, layer: str, *subpaths: str) -> List[str]:
    """Trả về danh sách ngày `YYYY-MM-DD` đã có phân vùng `date=...`."""
    fs, root_path = resolve_pyarrow_fs_and_path(cfg, layer, *subpaths)
    selector = pafs.FileSelector(root_path, allow_not_found=True, recursive=False)
    try:
        infos = fs.get_file_info(selector)
    except Exception:
        return []
    dates: List[str] = []
    for info in infos:
        if info.type == pafs.FileType.Directory:
            m = re.match(r"^date=(\d{4}-\d{2}-\d{2})$", Path(info.path).name)
            if m:
                dates.append(m.group(1))
    return sorted(dates)


def write_parquet_partition_atomic(
    fs: pafs.FileSystem,
    part_dir: str,
    table: pa.Table,
    filename: str = "data.parquet",
    row_group_size: int = PARQUET_ROW_GROUP_SIZE,
) -> str:
    """Ghi 1 file Parquet Snappy vào phân vùng và xóa file `.parquet` cũ thừa để chạy lại idempotent."""
    if isinstance(fs, pafs.LocalFileSystem):
        Path(part_dir).mkdir(parents=True, exist_ok=True)
    target_path = f"{part_dir.rstrip('/')}/{filename}"
    pq.write_table(
        table,
        target_path,
        filesystem=fs,
        compression="snappy",
        row_group_size=row_group_size,
    )
    target_norm = target_path.replace("\\", "/")
    for existing in list_parquet_files(fs, part_dir):
        if existing.replace("\\", "/") != target_norm:
            try:
                fs.delete_file(existing)
            except Exception as exc:
                log.warning("Không xóa được file cũ %s: %s", existing, exc)
    return target_path


def compact_bronze_day(
    cfg: BatchConfig,
    dataset: str,
    target_date: str,
    row_group_size: int = PARQUET_ROW_GROUP_SIZE,
) -> dict:
    """Gộp các file Parquet nhỏ trong từng thư mục `hour=HH` của 1 ngày Bronze thành `part-compacted.parquet`."""
    dt = datetime.strptime(target_date, "%Y-%m-%d")
    fs, day_root = resolve_pyarrow_fs_and_path(
        cfg, "bronze", dataset, f"year={dt.year:04d}", f"month={dt.month:02d}", f"day={dt.day:02d}"
    )
    all_files = list_parquet_files(fs, day_root)
    by_hour: dict[str, List[str]] = {}
    bytes_before = 0
    for fpath in all_files:
        norm = fpath.replace("\\", "/")
        parent = norm.rsplit("/", 1)[0]
        by_hour.setdefault(parent, []).append(fpath)
        try:
            info = fs.get_file_info(fpath)
            if info.size is not None:
                bytes_before += int(info.size)
        except Exception:
            pass

    hours_compacted = 0
    files_after = 0
    bytes_after = 0
    rows_total = 0

    for hour_dir in sorted(by_hour):
        files = by_hour[hour_dir]
        if len(files) <= 1:
            files_after += len(files)
            for fpath in files:
                tbl = read_parquet_table_safe(fs, fpath)
                if tbl is not None:
                    rows_total += tbl.num_rows
                try:
                    info = fs.get_file_info(fpath)
                    if info.size is not None:
                        bytes_after += int(info.size)
                except Exception:
                    pass
            continue

        tables = [t for t in (read_parquet_table_safe(fs, f) for f in files) if t is not None]
        if not tables:
            continue
        merged = pa.concat_tables(tables, promote_options="default") if len(tables) > 1 else tables[0]
        out_path = write_parquet_partition_atomic(
            fs, hour_dir, merged, filename="part-compacted.parquet", row_group_size=row_group_size
        )
        hours_compacted += 1
        files_after += 1
        rows_total += merged.num_rows
        try:
            info = fs.get_file_info(out_path)
            if info.size is not None:
                bytes_after += int(info.size)
        except Exception:
            pass

    return {
        "dataset": dataset,
        "date": target_date,
        "hours_scanned": len(by_hour),
        "hours_compacted": hours_compacted,
        "files_before": len(all_files),
        "files_after": files_after,
        "bytes_before": bytes_before,
        "bytes_after": bytes_after,
        "rows_total": rows_total,
    }


def read_parquet_dir(fs: pafs.FileSystem, root_path: str) -> pd.DataFrame:
    """Đọc và ghép toàn bộ `.parquet` hợp lệ dưới `root_path` thành DataFrame."""
    files = list_parquet_files(fs, root_path)
    if not files:
        return pd.DataFrame()
    tables = [tbl for tbl in (read_parquet_table_safe(fs, f) for f in files) if tbl is not None]
    if not tables:
        return pd.DataFrame()
    return pd.concat([t.to_pandas() for t in tables], ignore_index=True)


def build_spark_session(app_name: str = "GBFS-Batch-Layer", cfg: Optional[BatchConfig] = None):
    """Khởi tạo SparkSession (UTC, nén Snappy) cấu hình sẵn S3A và Kafka."""
    from pyspark.sql import SparkSession

    cfg = cfg or load_config()
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(cfg.spark_master)
        .config("spark.jars.packages", SPARK_JARS_PACKAGES)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.endpoint", cfg.s3.endpoint)
        .config("spark.hadoop.fs.s3a.access.key", cfg.s3.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.s3.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", str(cfg.s3.path_style_access).lower())
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(cfg.s3.ssl_enabled).lower())
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def verify_storage(engine: str = "pyarrow", cfg: Optional[BatchConfig] = None) -> dict:
    """Kiểm thử đọc/ghi Parquet trên cấu trúc lưu trữ hiện tại."""
    cfg = cfg or load_config()
    ensure_local_layout(cfg)

    now_utc = datetime.now(timezone.utc)
    sample_rows = [
        {
            "check_id": 1,
            "layer": "bronze",
            "system_id": "citi-bike-nyc",
            "s3_endpoint": cfg.s3.endpoint,
            "storage_backend": cfg.storage.backend,
            "verified_at": now_utc.isoformat(),
        },
        {
            "check_id": 2,
            "layer": "bronze",
            "system_id": "velobixi",
            "s3_endpoint": cfg.s3.endpoint,
            "storage_backend": cfg.storage.backend,
            "verified_at": now_utc.isoformat(),
        },
    ]

    if engine == "spark":
        spark = build_spark_session("BAT-T1-Storage-Verify", cfg)
        target_uri = resolve_spark_uri(cfg, "bronze", "_healthcheck")
        spark.createDataFrame(sample_rows).write.mode("overwrite").parquet(target_uri)
        count = spark.read.parquet(target_uri).count()
        spark.stop()
        location = target_uri
    else:
        fs, base_path = resolve_pyarrow_fs_and_path(cfg, "bronze", "_healthcheck")
        if isinstance(fs, pafs.LocalFileSystem):
            Path(base_path).mkdir(parents=True, exist_ok=True)
        file_path = f"{base_path}/bat_t1_verify.parquet"
        pq.write_table(pa.Table.from_pylist(sample_rows), file_path, filesystem=fs, compression="snappy")
        count = pq.read_table(file_path, filesystem=fs).num_rows
        location = file_path

    return {
        "status": "OK" if count == len(sample_rows) else "MISMATCH",
        "engine": engine,
        "storage_backend": cfg.storage.backend,
        "s3_endpoint": cfg.s3.endpoint,
        "location": location,
        "records_written": len(sample_rows),
        "records_read": count,
        "pinned_versions": PINNED_VERSIONS,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T1: Quản lý lưu trữ S3/Local và kiểm tra đọc ghi Parquet")
    ap.add_argument("--verify", action="store_true")
    ap.add_argument("--engine", choices=["pyarrow", "spark"], default="pyarrow")
    ap.add_argument("--backend", choices=["local", "s3a"], default=None)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.backend:
        os.environ["STORAGE_BACKEND"] = args.backend

    cfg = load_config()
    ensure_local_layout(cfg)

    print("=== BỘ PHIÊN BẢN TƯƠNG THÍCH ĐÃ GHIM ===")
    for k, v in PINNED_VERSIONS.items():
        print(f"  - {k:<18}: {v}")
    print(f"STORAGE_BACKEND={cfg.storage.backend} | S3_ENDPOINT={cfg.s3.endpoint}")

    if args.verify:
        result = verify_storage(engine=args.engine, cfg=cfg)
        print(
            f"VERIFY [{result['status']}] engine={result['engine']} "
            f"rows={result['records_read']}/{result['records_written']} -> {result['location']}"
        )


if __name__ == "__main__":
    main()
