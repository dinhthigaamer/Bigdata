"""
Đọc và phát lại dữ liệu raw từ các file JSONL.

Nhiệm vụ:
- Đọc từng dòng JSONL.
- Parse JSON thành dictionary.
- Nếu có nhiều file, trộn dữ liệu theo fetched_at.
- Trả về từng dòng dữ liệu bằng generator.

Không thực hiện polling, normalize hoặc gửi dữ liệu vào Kafka.
"""

import time
import argparse
import heapq
import itertools
import json
import logging

from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional

log = logging.getLogger("gbfs.replay")


# ------------------------------------------------------------------ Parse time

def parse_time(value: str) -> datetime:
    """Chuyển ISO-8601 thành datetime."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


# ------------------------------------------------------------------ Read JSONL

def read_jsonl(
    path: Path,
    systems: Optional[set] = None,
) -> Iterator[dict]:
    """
    Đọc từng dòng JSONL và trả về dictionary.

    - Mỗi lần yield trả về một dòng dữ liệu.
    - Bỏ qua dòng rỗng.
    - Bỏ qua dòng JSON không hợp lệ.
    - Có thể lọc theo system_id.
    """

    with path.open("r", encoding="utf-8") as f:
        for line_number, line in enumerate(f, 1):
            line = line.strip()

            if not line:
                continue

            try:
                record = json.loads(line)
            except json.JSONDecodeError as e:
                log.warning(
                    "[%s:%d] JSON không hợp lệ: %s",
                    path.name, line_number, e
                )
                continue

            if systems and record.get("system_id") not in systems:
                continue

            yield record


# ------------------------------------------------------------------ Replay


def replay(
    paths: list[Path],
    systems: Optional[set] = None,
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
    speed: float = 0,
    max_gap: Optional[float] = None,
) -> Iterator[dict]:

    if speed < 0:
        raise ValueError("speed phải >= 0")

    sources = [
        read_jsonl(path, systems)
        for path in paths
    ]

    counter = itertools.count()
    heap = []

    def advance(i: int):
        for record in sources[i]:
            try:
                timestamp = parse_time(record["fetched_at"])
            except (KeyError, ValueError, TypeError):
                log.warning(
                    "fetched_at không hợp lệ: %s",
                    paths[i].name
                )
                continue

            heapq.heappush(
                heap,
                (timestamp, next(counter), i, record)
            )
            return

    prev_ts = None

    try:
        for i in range(len(sources)):
            advance(i)

        while heap:
            timestamp, _, file_index, record = heapq.heappop(heap)

            advance(file_index)

            if start and timestamp < start:
                continue

            if end and timestamp > end:
                break

            # Điều chỉnh tốc độ replay.
            if speed > 0 and prev_ts is not None:
                delay = (timestamp - prev_ts).total_seconds() / speed

                if max_gap is not None:
                    delay = min(delay, max_gap)

                if delay > 0:
                    time.sleep(delay)

            prev_ts = timestamp

            yield record

    finally:
        for source in sources:
            source.close()

# ------------------------------------------------------------------ CLI


def main():
    parser = argparse.ArgumentParser(
        description="Đọc và replay dữ liệu từ JSONL"
    )

    parser.add_argument(
        "--raw-dir",
        default="out",
        help="Thư mục chứa các file JSONL"
    )

    parser.add_argument(
        "--system",
        action="append",
        help="Lọc theo system_id, có thể khai báo nhiều lần"
    )

    parser.add_argument(
        "--start",
        type=parse_time,
        help="Thời điểm bắt đầu"
    )

    parser.add_argument(
        "--end",
        type=parse_time,
        help="Thời điểm kết thúc"
    )

    parser.add_argument(
        "--speed",
        type=float,
        default=0,
        help="0 = nhanh nhất; 1 = thời gian thực; 10 = nhanh gấp 10 lần"
    )

    parser.add_argument(
        "--max-gap",
        type=float,
        default=None,
        help="Thời gian chờ tối đa giữa hai dòng (giây)"
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s"
    )

    # Tìm các file raw.
    # paths = sorted(
    #     Path(args.raw_dir).glob("raw.http_response.*.jsonl")
    # )

    paths = [
        Path('/home/pthi35/code/Hust/2026_1/Pig Data/btl_bigdata/data/raw/raw.http_response.lyft_nyc.jsonl'),
        # Path('btl_bigdata/data/raw/weather.open_meteo.nyc.jsonl')
    ]

    if not paths:
        raise SystemExit(
            f"Không tìm thấy file JSONL trong {args.raw_dir}"
        )

    log.info("Tìm thấy %d file JSONL", len(paths))

    count = 0

    # Đọc và trả về từng dòng dữ liệu.
    for record in replay(
        paths,
        systems=set(args.system) if args.system else None,
        start=args.start,
        end=args.end,
    ):
        print(json.dumps(record, ensure_ascii=False))
        count += 1

    log.info("Đã đọc %d dòng dữ liệu", count)


if __name__ == "__main__":
    main()
