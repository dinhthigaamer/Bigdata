"""Chẩn đoán file Parquet ở bronze trên S3/MinIO.

Chạy từ thư mục gốc dự án:
    python test/diag.py                      # mặc định: station_status, 3 file
    python test/diag.py weather 5            # dataset + số file
"""
import sys
from pathlib import Path

# Cho phép import batch.*, common.* khi chạy từ thư mục test/
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pyarrow as pa
import pyarrow.parquet as pq

from batch.config import load_config
from batch.storage import list_parquet_files, resolve_pyarrow_fs_and_path


def main() -> None:
    dataset = sys.argv[1] if len(sys.argv) > 1 else "station_status"
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else 3

    print("pyarrow", pa.__version__)
    cfg = load_config()
    print("backend:", cfg.storage.backend, "| endpoint:", cfg.s3.endpoint)

    fs, root = resolve_pyarrow_fs_and_path(cfg, "bronze", dataset)
    files = list_parquet_files(fs, root)
    print("tổng số file:", len(files))

    for p in files[:limit]:
        info = fs.get_file_info(p)
        with fs.open_input_file(p) as f:
            data = f.read()  # tải nguyên object, không dùng range request
        print("\n", p.split("/")[-1])
        print("size(metadata):", info.size, "| size(đọc):", len(data))
        print("head:", data[:8])
        print("tail:", data[-80:])
        try:
            rows = pq.read_table(pa.BufferReader(data)).num_rows
            print("đọc từ bộ nhớ OK, rows =", rows)
        except Exception as e:
            print("vẫn lỗi:", str(e).splitlines()[0])


if __name__ == "__main__":
    main()