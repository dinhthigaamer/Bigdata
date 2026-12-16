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
from typing import Iterator, List, Optional
from common.schemas import station_info, station_status, free_bike_status, weather
from ingestion.sinks import KafkaSink, JsonlSink
from pydantic import BaseModel
from common.schemas.station_info import StationInfo
from common.schemas.station_status import StationStatus
from common.schemas.weather import WeatherMessage
from common.envelope import (StationInfoEnvelope, StationStatusEnvelope, WeatherEnvelope, FreeBikeStatusEnvelope,
                             DlqEnvelope, RawEnvelope)
log = logging.getLogger("gbfs.replay")

STATION_INFO_URLS = [
    "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json",
    "https://data.lime.bike/api/partners/v2/gbfs/new_york/station_information"    
]

STATION_STATUS_URLS = [
    "https://mds.bird.co/gbfs/v2/public/new-york/station_status.json",
    "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json",
    "https://data.lime.bike/api/partners/v2/gbfs/new_york/station_status",
]

FREE_BIKE_STATUS_URLS = [
    "https://data.lime.bike/api/partners/v2/gbfs/new_york/free_bike_status",
    "https://cluster-prod.veoride.com/api/shares/name/nyc/gbfs/free_bike_status",
    "https://cluster-prod.veoride.com/api/shares/name/nyq/gbfs/free_bike_status"
]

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

def parse_record(record: dict) -> List[BaseModel]:
    try:
        # print(record)

        system_id = record.get("system_id")
        fetched_at = record.get("fetched_at")
        source_last_updated = record.get("source_last_updated")
        source_ttl = record.get("source_ttl")
        payload = record.get("payload")
        url = record.get("url")
        source_version = record.get("source_version")
        
        kwargs = {
            "source_version": source_version,
            "system_id": system_id,
            "source_last_updated": source_last_updated,
            "source_ttl": source_ttl,
            "fetched_at": fetched_at
        }

        if url in STATION_INFO_URLS:
            station_info_list = station_info.normalize_information(payload, system_id)
            station_info_envelopes = [
                StationInfoEnvelope.build(
                    feed=None,
                    payload=station_info_,
                    **kwargs
                )
                for station_info_ in station_info_list
            ]
            
            return station_info_envelopes

        elif url in STATION_STATUS_URLS:
            station_status_list = station_status.normalize_status(payload, system_id)
           
            station_status_envelopes = [
                StationStatusEnvelope.build(
                    feed=None,
                    payload=station_status_,
                    **kwargs
                )
                for station_status_ in station_status_list
            ]
            return station_status_envelopes
        
        elif url in FREE_BIKE_STATUS_URLS:
            free_bike_status_list = free_bike_status.normalize_free_bike(payload, system_id)
            
            free_bike_status_envelopes = [
                FreeBikeStatusEnvelope.build(
                    feed=None,
                    payload=free_bike_,
                    **kwargs
                )
                for free_bike_ in free_bike_status_list
            ]
            return free_bike_status_envelopes
            
        elif system_id == "open-meteo:nyc":
            weather = WeatherMessage.model_validate(record['payload'])
            weather_envelope = WeatherEnvelope.model_validate({
                "system_id": system_id,
                "source_ttl": source_ttl,
                "source_version": source_version,
                "source_last_updated": source_last_updated,
                "fetched_at": fetched_at,
                "payload": weather
            })
            return [weather_envelope]

        return None

    except Exception as e:
        log.exception("Không thể parse record: %s", e)
        return None
    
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
        default="data/raw",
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
    paths = sorted(
        list(Path(args.raw_dir).glob("raw.http_response.*.jsonl"))
        + list(Path(args.raw_dir).glob("*.open_meteo.nyc.jsonl"))
    )
    
    log.info("Đang đọc dữ liệu từ %s", paths)
    
    if not paths:
        raise SystemExit(
            f"Không tìm thấy file JSONL trong {args.raw_dir}"
        )

    log.info("Tìm thấy %d file JSONL", len(paths))

    jsonl_sink = JsonlSink(out_dir="data/replay_output")
    kafka_sink = KafkaSink("localhost:9092")
    
    count = 0

    # Đọc và trả về từng dòng dữ liệu.
    for record in replay(
        paths,
        systems=set(args.system) if args.system else None,
        start=args.start,
        end=args.end,
    ):
        try:
            envelopes = parse_record(record)
            if not envelopes or len(envelopes)==0:
                continue 
            kafka_sink.send(envelopes[0].topic, envelopes[0].system_id, envelopes)
            # jsonl_sink.send(envelopes[0].topic, envelopes[0].system_id, envelopes)
            log.info("Send complete %d to kafka producer", len(envelopes))
        except Exception as e:
            log.exception("Error when sink envelope %s", envelopes)


if __name__ == "__main__":
    main()
