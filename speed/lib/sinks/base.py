"""Base sink interfaces, latency stamping, Console, JSONL, and Composite sinks."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import math
from pathlib import Path
import threading
from typing import Any, Optional, Sequence, Union

from speed.lib.processing.records import (
    AlertRecord,
    DeltaRecord,
    StationInfoRecord,
    StationStatusRtRecord,
    WeatherRecord,
    _format_iso,
    _parse_dt,
)

log = logging.getLogger("speed.sinks")


@dataclass
class LatencyStats:
    """Batch end-to-end latency summary computed from (written_ts - ingest_ts)."""

    stream: str
    count: int
    min_ms: int
    p50_ms: int
    p95_ms: int
    max_ms: int
    written_ts: str

    def format_log(self, batch_id: Optional[int] = None) -> str:
        batch_part = f"[Batch #{batch_id}] " if batch_id is not None else ""
        return (
            f"[Latency][{self.stream}]{batch_part}"
            f"count={self.count} | min={self.min_ms}ms p50={self.p50_ms}ms "
            f"p95={self.p95_ms}ms max={self.max_ms}ms"
        )


def _percentile(sorted_vals: list[int], pct: float) -> int:
    """Compute nearest-rank percentile on a non-empty sorted list of integers."""
    if not sorted_vals:
        return 0
    idx = min(len(sorted_vals) - 1, max(0, int(math.ceil(pct * len(sorted_vals))) - 1))
    return sorted_vals[idx]


def _normalize_utc(dt: Optional[datetime]) -> datetime:
    if dt is None:
        return datetime.now(timezone.utc)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def stamp_written_ts(
    records: Sequence[Any],
    stream: str,
    written_dt: Optional[datetime] = None,
    overwrite: bool = False,
) -> Optional[LatencyStats]:
    """Stamp written_ts (UTC ISO-8601 ms) on records and return batch latency statistics."""
    if not records:
        return None

    now_dt = _normalize_utc(written_dt)
    written_iso = _format_iso(now_dt)
    latencies_ms: list[int] = []

    for rec in records:
        existing_written = getattr(rec, "written_ts", None)
        if overwrite or not existing_written:
            rec.written_ts = written_iso
            rec_written_dt = now_dt
        else:
            rec_written_dt = _parse_dt(existing_written) or now_dt

        ingest_dt = _parse_dt(getattr(rec, "ingest_ts", None))
        if ingest_dt is not None:
            latencies_ms.append(int(round((rec_written_dt - ingest_dt).total_seconds() * 1000)))

    if latencies_ms:
        latencies_ms.sort()
        min_ms = latencies_ms[0]
        p50_ms = _percentile(latencies_ms, 0.50)
        p95_ms = _percentile(latencies_ms, 0.95)
        max_ms = latencies_ms[-1]
    else:
        min_ms = p50_ms = p95_ms = max_ms = 0

    return LatencyStats(
        stream=stream,
        count=len(records),
        min_ms=min_ms,
        p50_ms=p50_ms,
        p95_ms=p95_ms,
        max_ms=max_ms,
        written_ts=written_iso,
    )


def _log_stats(stats: Optional[LatencyStats], batch_id: Optional[int]) -> None:
    if stats is not None:
        log.info(stats.format_log(batch_id=batch_id))


class BaseSink:
    """Abstract sink interface for Layer 3 micro-batch outputs."""

    def write_station_status_rt(
        self,
        records: list[StationStatusRtRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return None

    def write_weather_latest(
        self,
        records: list[WeatherRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return None

    def write_deltas(
        self,
        records: list[DeltaRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return None

    def write_alerts(
        self,
        records: list[AlertRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return None

    def write_station_info(
        self,
        records: list[StationInfoRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return None

    def close(self) -> None:
        return None


class ConsoleSink(BaseSink):
    """Prints human-readable summaries and logs E2E latency stats to stdout/logger."""

    def __init__(self, max_rows: int = 50) -> None:
        self.max_rows = max_rows

    def write_station_status_rt(
        self,
        records: list[StationStatusRtRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "station_status_rt")
        _log_stats(stats, batch_id)
        return stats

    def write_weather_latest(
        self,
        records: list[WeatherRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "weather_latest")
        _log_stats(stats, batch_id)
        if records:
            print(f"--- Weather Latest ({len(records)} location(s)) ---", flush=True)
            for w in records[: self.max_rows]:
                print(
                    f"  [{w.location_id}] at={w.observed_at} "
                    f"temp={w.temperature_2m}C rain={w.rain}mm wind={w.wind_speed_10m} "
                    f"written={w.written_ts}",
                    flush=True,
                )
        return stats

    def write_deltas(
        self,
        records: list[DeltaRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "station_flow_rt")
        _log_stats(stats, batch_id)
        if records:
            print(f"--- Station Deltas ({len(records)} row(s)) ---", flush=True)
            for d in records[: self.max_rows]:
                print(
                    f"  [{d.system_id}:{d.station_id}] {d.bikes_before}->{d.bikes_after} "
                    f"raw={d.raw_delta:+d} rent={d.rent_delta} return={d.return_delta} "
                    f"rebalance={d.is_rebalance} gap={d.gap_seconds}s",
                    flush=True,
                )
        return stats

    def write_alerts(
        self,
        records: list[AlertRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "alerts_log")
        _log_stats(stats, batch_id)
        if records:
            print(f"--- Station Alerts Emitted ({len(records)} alert(s)) ---", flush=True)
            for a in records[: self.max_rows]:
                state_label = "ACTIVE" if a.is_active == 1 else "RESOLVED"
                print(
                    f"  [{state_label}][{a.severity}] {a.alert_type} "
                    f"id={a.alert_id} station={a.station_id} at={a.updated_at}",
                    flush=True,
                )
        return stats

    def write_station_info(
        self,
        records: list[StationInfoRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "dim_station")
        _log_stats(stats, batch_id)
        if records:
            sample_limit = min(self.max_rows, 10)
            print(f"--- Station Info Updated ({len(records)} station(s)) ---", flush=True)
            for s in records[:sample_limit]:
                print(
                    f"  [{s.system_id}:{s.station_id}] {s.name} (cap={s.capacity})",
                    flush=True,
                )
        return stats


class JsonlSink(BaseSink):
    """Appends JSONL outputs with ingest_ts & written_ts for local dev and offline tests."""

    def __init__(self, out_dir: Union[str, Path], write_alerts_file: bool = False) -> None:
        self.dir = Path(out_dir)
        self.write_alerts_file = write_alerts_file
        self._lock = threading.Lock()

    def _append(self, filename: str, records: Sequence[Any]) -> None:
        if not records:
            return
        with self._lock:
            self.dir.mkdir(parents=True, exist_ok=True)
            path = self.dir / filename
            with open(path, "a", encoding="utf-8") as f:
                for rec in records:
                    f.write(json.dumps(rec.to_dict(), ensure_ascii=False) + "\n")

    def write_station_status_rt(
        self,
        records: list[StationStatusRtRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "station_status_rt")
        self._append("station_status_rt.jsonl", records)
        _log_stats(stats, batch_id)
        return stats

    def write_weather_latest(
        self,
        records: list[WeatherRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "weather_latest")
        self._append("weather_latest.jsonl", records)
        _log_stats(stats, batch_id)
        return stats

    def write_deltas(
        self,
        records: list[DeltaRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "station_flow_rt")
        self._append("station_flow_rt.jsonl", records)
        _log_stats(stats, batch_id)
        return stats

    def write_alerts(
        self,
        records: list[AlertRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "alerts_log")
        # Processor already appends alerts_log.jsonl; only write extra file when explicitly requested
        if self.write_alerts_file:
            self._append("rt_station_alert.jsonl", records)
        _log_stats(stats, batch_id)
        return stats

    def write_station_info(
        self,
        records: list[StationInfoRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        stats = stamp_written_ts(records, "dim_station")
        self._append("dim_station.jsonl", records)
        _log_stats(stats, batch_id)
        return stats


class CompositeSink(BaseSink):
    """Fans out micro-batch records to multiple sinks with a single shared written_ts."""

    def __init__(self, sinks: list[BaseSink]) -> None:
        self.sinks = list(sinks)

    def _dispatch(
        self,
        method_name: str,
        stream_name: str,
        records: Sequence[Any],
        batch_id: Optional[int],
    ) -> Optional[LatencyStats]:
        if not records:
            return None
        stats = stamp_written_ts(records, stream_name)
        for sink in self.sinks:
            getattr(sink, method_name)(records, batch_id=batch_id)
        return stats

    def write_station_status_rt(
        self,
        records: list[StationStatusRtRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return self._dispatch("write_station_status_rt", "station_status_rt", records, batch_id)

    def write_weather_latest(
        self,
        records: list[WeatherRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return self._dispatch("write_weather_latest", "weather_latest", records, batch_id)

    def write_deltas(
        self,
        records: list[DeltaRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return self._dispatch("write_deltas", "station_flow_rt", records, batch_id)

    def write_alerts(
        self,
        records: list[AlertRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return self._dispatch("write_alerts", "alerts_log", records, batch_id)

    def write_station_info(
        self,
        records: list[StationInfoRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        return self._dispatch("write_station_info", "dim_station", records, batch_id)

    def close(self) -> None:
        for sink in self.sinks:
            sink.close()
