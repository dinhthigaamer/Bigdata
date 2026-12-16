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

log = logging.getLogger("gbfs.batch.storage")

MIN_PARQUET_SIZE = 12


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


def read_parquet_table_safe(fs: pafs.FileSystem, fpath: str) -> Optional[pa.Table]:
    """Đọc 1 file Parquet an toàn; trả về None nếu file rỗng hoặc hỏng."""
    try:
        info = fs.get_file_info(fpath)
        if info.size is not None and info.size < MIN_PARQUET_SIZE:
            log.error("File parquet rỗng/quá nhỏ (%s bytes), bỏ qua: %s", info.size, fpath)
            return None
    except Exception as e:
        log.debug("Không lấy được metadata của %s: %s", fpath, e)

    try:
        return pq.read_table(fpath, filesystem=fs)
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
