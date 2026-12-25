"""Nạp dim_station từ static_data/*.jsonl và gán quận vào station_district (SRV-T2).

    python -m serving.boostrap.load_dim_station                 # nạp file rồi gán quận
    python -m serving.boostrap.load_dim_station --districts-only # chỉ gán quận cho trạm đã có trong dim_station
    python -m serving.boostrap.load_dim_station --limit 5        # thử vài dòng mỗi file

Bước gán quận đọc lại toàn bộ dim_station, nên cũng gán cho trạm mà Speed (info_stream) ghi vào sau.
Chạy lại an toàn: hai bảng đều là ReplacingMergeTree theo (system_id, station_id).
"""
import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from common.virtual_station import get_operator
from common.envelope import parse_envelope
from serving.boostrap.district import resolve_district
from serving.libs.ch_writer import ClickHouseWriter

log = logging.getLogger("load_dim_station")

DATA_DIR = Path("./static_data")
BATCH = 2000

# Cột phải khớp DDL của bảng dim_station
COLS = [
    "system_id", "station_id", "name", "short_name", "lat", "lon",
    "capacity", "region_id", "operator", "h3_cell", "is_virtual",
    "is_charging", "extra", "source_version", "updated_at",
]


def to_row(info) -> dict:
    d = info.model_dump()
    d["operator"] = d.get("operator") or get_operator(d["system_id"])
    d["is_virtual"] = 1 if d.get("is_virtual") else 0
    d["extra"] = json.dumps(d.get("extra") or {}, ensure_ascii=False)
    return {c: d.get(c) for c in COLS}


def load_files(w: ClickHouseWriter, data_dir: Path, limit: int | None) -> int:
    total = 0
    for path in sorted(data_dir.glob("*.jsonl")):
        batch, errors, n_file = [], 0, 0
        with open(path, "r", encoding="utf-8") as f:
            for lineno, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    batch.append(to_row(parse_envelope(line).payload))
                except Exception as e:  # noqa: BLE001
                    errors += 1
                    log.warning("%s dòng %d: lỗi parse: %s", path.name, lineno, e)
                    continue
                if len(batch) >= BATCH:
                    n_file += w.write_dim_station(batch)
                    batch.clear()
                if limit and lineno >= limit:
                    break
        if batch:
            n_file += w.write_dim_station(batch)
        log.info("%s: ghi %d trạm, %d dòng lỗi", path.name, n_file, errors)
        total += n_file
    return total


def assign_districts(w: ClickHouseWriter) -> dict[str, int]:
    rows = w.client.query(
        "SELECT system_id, station_id, name, region_id, lat, lon FROM dim_station FINAL"
    ).result_rows
    now = datetime.now(timezone.utc)
    out, counts = [], {}
    for system_id, station_id, name, region_id, lat, lon in rows:
        district, method = resolve_district(name, region_id, lat, lon, system_id=system_id)
        counts[district] = counts.get(district, 0) + 1
        out.append({"system_id": system_id, "station_id": station_id,
                    "district": district, "method": method, "updated_at": now})
    for i in range(0, len(out), BATCH):
        w.insert_rows("station_district", out[i:i + BATCH])
    return counts


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-dir", default=str(DATA_DIR))
    ap.add_argument("--limit", type=int, default=None, help="Số dòng tối đa mỗi file (để thử)")
    ap.add_argument("--districts-only", action="store_true", help="Bỏ qua nạp file, chỉ gán quận")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    with ClickHouseWriter() as w:
        if not args.districts_only:
            total = load_files(w, Path(args.data_dir), args.limit)
            log.info("Đã ghi %d dòng vào dim_station", total)
        counts = assign_districts(w)
        log.info("Đã gán quận cho %d trạm: %s", sum(counts.values()),
                 ", ".join(f"{k}={v}" for k, v in sorted(counts.items(), key=lambda kv: -kv[1])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
