# check_file.py
from batch.config import load_config
from batch.storage import resolve_pyarrow_fs_and_path

cfg = load_config()
fs, root = resolve_pyarrow_fs_and_path(cfg, "bronze", "station_status")
p = f"{root}/year=2026/month=12/day=09/hour=22/part-20261209T233120Z-089cbb.parquet"
info = fs.get_file_info(p)
print("size:", info.size, "mtime:", info.mtime)
with fs.open_input_file(p) as f:
    d = f.read()
print("head:", d[:4], "tail:", d[-4:])