"""Đo thời gian truy vấn của dashboard trên dữ liệu lớn (SRV-T5, SRV-T7).

Script tạo database riêng `bigdata_bench` từ chính các file DDL trong serving/clickhouse/init,
sinh dữ liệu giả lập ngay trong ClickHouse (INSERT ... SELECT FROM numbers), rồi chạy các truy vấn
của dashboard nhiều lần và báo p50/p95. Không đụng vào dữ liệu của database `bigdata`.

    python -m serving.benchmark.bench_queries --stations 4000 --days 7         # sinh dữ liệu và đo
    python -m serving.benchmark.bench_queries --skip-generate                    # đo lại trên dữ liệu đã sinh
    python -m serving.benchmark.bench_queries --out docs/serving_benchmark.md --publish
    python -m serving.benchmark.bench_queries --drop                             # xóa database bench

--publish ghi kết quả vào bigdata.pipeline_metrics (source='bench') để dashboard Giám sát hiển thị.
"""
from __future__ import annotations

import argparse
import os
import platform
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

import clickhouse_connect

from serving.libs.ch_writer.ch_writer import ClickHouseConfig

BENCH_DB = "bigdata_bench"
DDL_DIR = Path(__file__).resolve().parents[1] / "clickhouse" / "init"

# (tên, mô tả, truy vấn gốc, truy vấn tối ưu hoặc None). {db} được thay bằng database bench.
QUERIES: list[tuple[str, str, str, str | None]] = [
    (
        "rt_top20_heatmap_6h",
        "Real-time: lượt thuê theo trạm, top 20, 6 giờ (heatmap)",
        """SELECT toStartOfFiveMinutes(window_start) AS time, station_id, sum(bikes_out) AS bikes_out
FROM {db}.station_flow_rt FINAL
WHERE window_start >= now() - INTERVAL 6 HOUR
  AND station_id IN (SELECT station_id FROM {db}.station_flow_rt
                     WHERE window_start >= now() - INTERVAL 6 HOUR
                     GROUP BY station_id ORDER BY sum(bikes_out) DESC LIMIT 20)
GROUP BY time, station_id ORDER BY time""",
        None,
    ),
    (
        "rt_top10_net_flow_6h",
        "Real-time: top 10 trạm lệch thuê/trả, 6 giờ",
        """SELECT station_id, sum(bikes_in) AS total_in, sum(bikes_out) AS total_out, sum(net_flow) AS total_net
FROM {db}.station_flow_rt FINAL
WHERE window_start >= now() - INTERVAL 6 HOUR
GROUP BY station_id ORDER BY abs(total_net) DESC LIMIT 10""",
        None,
    ),
    (
        "rt_flow_hourly_7d",
        "Real-time: tổng thuê/trả theo giờ, 7 ngày",
        """SELECT toStartOfHour(toDateTime(window_end, 'UTC')) AS hour_ts, sum(bikes_out) AS rentals, sum(bikes_in) AS returns
FROM {db}.station_flow_rt FINAL
WHERE window_start >= now() - INTERVAL 7 DAY
GROUP BY hour_ts ORDER BY hour_ts""",
        """SELECT hour_ts, sum(bikes_out) AS rentals, sum(bikes_in) AS returns
FROM {db}.station_flow_hourly_rt
WHERE hour_ts >= now() - INTERVAL 7 DAY
GROUP BY hour_ts ORDER BY hour_ts""",
    ),
    (
        "rt_map_latest",
        "Real-time: bản đồ trạng thái mới nhất kèm thông tin trạm",
        """SELECT l.system_id, l.station_id, d.name, d.lat, d.lon, d.district, l.bikes, l.docks,
       if(d.capacity > 0, l.bikes / d.capacity, 0) AS fill_ratio
FROM (SELECT system_id, station_id,
             argMax(num_bikes_available, event_ts) AS bikes,
             argMax(num_docks_available, event_ts) AS docks
      FROM {db}.station_latest GROUP BY system_id, station_id) AS l
INNER JOIN {db}.v_dim_station AS d USING (system_id, station_id)""",
        None,
    ),
    (
        "mon_latency_p95_1h",
        "Giám sát: độ trễ ghi p50/p95 theo phút, 1 giờ",
        """SELECT toStartOfMinute(ingest_ts) AS time,
       quantile(0.5)(dateDiff('millisecond', ingest_ts, written_ts)) AS p50,
       quantile(0.95)(dateDiff('millisecond', ingest_ts, written_ts)) AS p95
FROM {db}.station_status_rt
WHERE event_ts >= now() - INTERVAL 1 HOUR
GROUP BY time ORDER BY time""",
        None,
    ),
    (
        "mon_reporting_per_min_1h",
        "Giám sát: số trạm báo cáo mỗi phút theo hệ thống, 1 giờ",
        """SELECT toStartOfMinute(event_ts) AS time, system_id, uniqExact(station_id) AS stations
FROM {db}.station_status_rt
WHERE event_ts >= now() - INTERVAL 1 HOUR
GROUP BY time, system_id ORDER BY time""",
        None,
    ),
    (
        "fusion_hourly_7d",
        "Query fusion: thuê theo giờ và nguồn (batch/realtime), 7 ngày",
        """SELECT hour_ts, source, sum(bikes_out) AS rentals
FROM {db}.v_station_flow_hourly(t_from = toDateTime(now() - INTERVAL 7 DAY), t_to = toDateTime(now()))
GROUP BY hour_ts, source ORDER BY hour_ts""",
        None,
    ),
    (
        "fusion_hourly_30d",
        "Query fusion: thuê theo giờ và nguồn (batch/realtime), 30 ngày",
        """SELECT hour_ts, source, sum(bikes_out) AS rentals
FROM {db}.v_station_flow_hourly(t_from = toDateTime(now() - INTERVAL 30 DAY), t_to = toDateTime(now()))
GROUP BY hour_ts, source ORDER BY hour_ts""",
        None,
    ),
    (
        "fusion_by_district_7d",
        "Query fusion: thuê/trả theo quận, 7 ngày",
        """SELECT d.district, sum(f.rentals) AS rentals, sum(f.returns) AS returns
FROM (SELECT system_id, station_id, sum(bikes_out) AS rentals, sum(bikes_in) AS returns
      FROM {db}.v_station_flow_hourly(t_from = toDateTime(now() - INTERVAL 7 DAY), t_to = toDateTime(now()))
      GROUP BY system_id, station_id) AS f
INNER JOIN {db}.v_dim_station AS d USING (system_id, station_id)
GROUP BY d.district ORDER BY rentals DESC""",
        None,
    ),
    (
        "batch_congestion_district_7d",
        "Batch: chỉ số nghẽn theo quận, 7 ngày",
        """SELECT d.district, avg((b.empty_minutes + b.full_minutes) / 60) AS congestion
FROM {db}.station_flow_batch AS b FINAL
INNER JOIN {db}.v_dim_station AS d USING (system_id, station_id)
WHERE b.hour_ts >= now() - INTERVAL 7 DAY
GROUP BY d.district ORDER BY congestion DESC""",
        """SELECT d.district, sum(b.unusable) / sum(b.hours) / 60 AS congestion
FROM (SELECT system_id, station_id, sum(empty_minutes + full_minutes) AS unusable, count() AS hours
      FROM {db}.station_flow_batch FINAL
      WHERE hour_ts >= now() - INTERVAL 7 DAY
      GROUP BY system_id, station_id) AS b
INNER JOIN {db}.v_dim_station AS d USING (system_id, station_id)
GROUP BY d.district ORDER BY congestion DESC""",
    ),
    (
        "batch_congestion_district_30d",
        "Batch: chỉ số nghẽn theo quận, 30 ngày",
        """SELECT d.district, avg((b.empty_minutes + b.full_minutes) / 60) AS congestion
FROM {db}.station_flow_batch AS b FINAL
INNER JOIN {db}.v_dim_station AS d USING (system_id, station_id)
WHERE b.hour_ts >= now() - INTERVAL 30 DAY
GROUP BY d.district ORDER BY congestion DESC""",
        """SELECT d.district, sum(b.unusable) / sum(b.hours) / 60 AS congestion
FROM (SELECT system_id, station_id, sum(empty_minutes + full_minutes) AS unusable, count() AS hours
      FROM {db}.station_flow_batch FINAL
      WHERE hour_ts >= now() - INTERVAL 30 DAY
      GROUP BY system_id, station_id) AS b
INNER JOIN {db}.v_dim_station AS d USING (system_id, station_id)
GROUP BY d.district ORDER BY congestion DESC""",
    ),
    (
        "alerts_recent_6h",
        "Cảnh báo: 100 cảnh báo mới nhất, 6 giờ",
        """SELECT ts, system_id, station_id, alert_type, severity, message
FROM {db}.alerts_log
WHERE ts >= now() - INTERVAL 6 HOUR
ORDER BY ts DESC LIMIT 100""",
        None,
    ),
]


def client_for(cfg: ClickHouseConfig, database: str | None = None):
    return clickhouse_connect.get_client(host=cfg.host, port=cfg.port, username=cfg.username,
                                         password=cfg.password, database=database or "default",
                                         send_receive_timeout=600)


def create_schema(c) -> None:
    c.command(f"CREATE DATABASE IF NOT EXISTS {BENCH_DB}")
    for f in sorted(DDL_DIR.glob("*.sql")):
        text = f.read_text(encoding="utf-8").replace("bigdata.", f"{BENCH_DB}.")
        for stmt in text.split(";"):
            sql = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip()
            if sql and not sql.upper().startswith("CREATE DATABASE"):
                c.command(sql)


def generate(c, stations: int, days: int, interval_s: int) -> dict[str, int]:
    """Sinh dữ liệu kết thúc ở thời điểm hiện tại. Mốc T của batch = 00:00 UTC hôm nay."""
    db = BENCH_DB
    for t in ("dim_station", "station_district", "station_latest", "station_status_rt", "station_flow_rt",
              "station_flow_hourly_rt", "station_flow_batch", "batch_watermark", "alerts_log"):
        c.command(f"TRUNCATE TABLE IF EXISTS {db}.{t}")
    systems = "['lyft_nyc', 'lime_new_york']"
    districts = "['Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Jersey City', 'Hoboken']"
    steps = days * 86400 // interval_s
    c.command(f"""INSERT INTO {db}.dim_station (system_id, station_id, name, lat, lon, capacity, updated_at)
        SELECT {systems}[number % 2 + 1], toString(number), concat('Trạm ', toString(number)),
               40.60 + (cityHash64(number, 1) % 30000) / 100000, -74.05 + (cityHash64(number, 2) % 30000) / 100000,
               toUInt16(15 + cityHash64(number, 3) % 40), now64(3)
        FROM numbers({stations})""")
    c.command(f"""INSERT INTO {db}.station_district (system_id, station_id, district, method)
        SELECT {systems}[number % 2 + 1], toString(number), {districts}[cityHash64(number, 4) % 6 + 1], 'bench'
        FROM numbers({stations})""")
    # Lịch sử trạng thái: mỗi trạm một bản ghi mỗi interval_s giây.
    c.command(f"""INSERT INTO {db}.station_status_rt
        (system_id, station_id, snapshot_ts, last_reported, num_bikes_available, num_docks_available,
         is_installed, is_renting, is_returning, vehicle_types_available, ingest_ts, written_ts)
        SELECT {systems}[s % 2 + 1], toString(s), t, t - toIntervalSecond(rand(1) % 60),
               toUInt16(rand(2) % 30), toUInt16(rand(3) % 30), 1, 1, 1, map('1', toUInt16(rand(4) % 20)),
               t + toIntervalMillisecond(200 + rand(5) % 800), t + toIntervalMillisecond(1200 + rand(6) % 2500)
        FROM (SELECT number % {stations} AS s,
                     toDateTime64(now() - {steps * interval_s} + intDiv(number, {stations}) * {interval_s}, 3, 'UTC') AS t
              FROM numbers({stations * steps}))""", settings={"max_insert_threads": 4})
    c.command(f"""INSERT INTO {db}.station_latest
        (system_id, station_id, snapshot_ts, last_reported, num_bikes_available, num_docks_available,
         is_installed, is_renting, is_returning, vehicle_types_available, ingest_ts)
        SELECT {systems}[number % 2 + 1], toString(number), now64(3), now64(3), toUInt16(rand(1) % 30),
               toUInt16(rand(2) % 30), 1, 1, 1, map('1', toUInt16(rand(3) % 20)), now64(3)
        FROM numbers({stations})""")
    # Delta thuê/trả: khoảng 1/4 số chu kỳ có thay đổi. MV mv_station_flow_hourly_rt tự gộp theo giờ.
    flow_sql = f"""INSERT INTO {db}.station_flow_rt
        (system_id, station_id, window_start, window_end, bikes_in, bikes_out, net_flow, avg_bikes, ingested_at)
        SELECT {systems}[s % 2 + 1], toString(s), t - toIntervalSecond({interval_s}), t,
               toUInt32(rand(1) % 3), toUInt32(rand(2) % 3), toInt32(rand(1) % 3) - toInt32(rand(2) % 3),
               toFloat32(rand(3) % 30), t + toIntervalSecond(2)
        FROM (SELECT number % {stations} AS s,
                     toDateTime64(now() - {steps * interval_s} + intDiv(number, {stations}) * {interval_s}, 3, 'UTC') AS t
              FROM numbers({stations * steps}) WHERE cityHash64(number) % 4 = 0)"""
    c.command(flow_sql, settings={"max_insert_threads": 4})
    # 1% bản ghi bị ghi lặp (giống Spark replay) để FINAL có việc phải làm.
    c.command(flow_sql.replace("% 4 = 0", "% 400 = 0"))
    batch_days = max(days, 30)
    c.command(f"""INSERT INTO {db}.station_flow_batch
        (system_id, station_id, hour_ts, bikes_in, bikes_out, net_flow, avg_bikes, min_bikes, max_bikes,
         empty_minutes, full_minutes)
        SELECT {systems}[s % 2 + 1], toString(s), h, toUInt32(rand(1) % 40), toUInt32(rand(2) % 40),
               toInt32(rand(1) % 40) - toInt32(rand(2) % 40), toFloat32(rand(3) % 30), 0, 30,
               toUInt16(if(rand(4) % 5 = 0, rand(5) % 60, 0)), toUInt16(if(rand(6) % 7 = 0, rand(7) % 60, 0))
        FROM (SELECT number % {stations} AS s,
                     toStartOfDay(now(), 'UTC') - toIntervalHour({batch_days * 24}) + toIntervalHour(intDiv(number, {stations})) AS h
              FROM numbers({stations * batch_days * 24}))""")
    c.command(f"""INSERT INTO {db}.batch_watermark (job_name, system_id, watermark_ts, rows_processed)
        SELECT 'station_flow_batch', arrayJoin({systems} || ['']), toStartOfDay(now(), 'UTC'), 0""")
    c.command(f"""INSERT INTO {db}.alerts_log (system_id, ts, station_id, alert_type, severity, message)
        SELECT {systems}[number % 2 + 1], now64(3) - toIntervalSecond(rand(1) % ({days} * 86400)),
               toString(rand(2) % {stations}), ['empty', 'full', 'offline', 'low_battery'][rand(3) % 4 + 1],
               ['warning', 'critical'][rand(4) % 2 + 1], 'bench'
        FROM numbers({stations * days * 5})""")
    return table_sizes(c)


def table_sizes(c) -> dict[str, int]:
    rows = c.query(f"""SELECT name, total_rows FROM system.tables
                       WHERE database = '{BENCH_DB}' AND total_rows IS NOT NULL ORDER BY name""").result_rows
    return {name: int(n) for name, n in rows}


def run_query(c, sql: str, repeats: int, warmup: int = 2) -> dict:
    settings = {"use_query_cache": 0}
    for _ in range(warmup):
        c.query(sql, settings=settings)
    times, read_rows, out_rows = [], 0, 0
    for _ in range(repeats):
        t0 = time.perf_counter()
        res = c.query(sql, settings=settings)
        times.append((time.perf_counter() - t0) * 1000)
        read_rows = int(res.summary.get("read_rows", 0) or 0)
        out_rows = len(res.result_rows)
    times.sort()
    p95_idx = min(len(times) - 1, max(0, round(0.95 * len(times)) - 1))
    return {"p50_ms": statistics.median(times), "p95_ms": times[p95_idx], "max_ms": times[-1],
            "read_rows": read_rows, "result_rows": out_rows}


def fmt_ms(v: float) -> str:
    return f"{v:,.1f}"


def render_markdown(results: list[dict], sizes: dict[str, int], args, total_s: float) -> str:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "# Kết quả đo truy vấn Serving layer (SRV-T7)",
        "",
        f"Đo lúc {now}, ClickHouse {results[0]['server_version'] if results else ''}, "
        f"máy {platform.machine()} {os.cpu_count()} nhân. Mỗi truy vấn chạy {args.repeats} lần sau 2 lần làm nóng, "
        "tắt query cache, thời gian tính cả vòng gửi nhận HTTP từ client.",
        "",
        f"Dữ liệu giả lập: {args.stations:,} trạm, {args.days} ngày real-time "
        f"(mỗi trạm một bản ghi mỗi {args.interval} giây), 30 ngày batch theo giờ.",
        "",
        "| Bảng | Số dòng |",
        "|---|---:|",
    ]
    for name, n in sizes.items():
        if n:
            lines.append(f"| `{name}` | {n:,} |")
    lines += [
        "",
        "Mục tiêu: dưới 100 ms cho truy vấn dashboard.",
        "",
        "| Truy vấn | Bản | p50 (ms) | p95 (ms) | Số dòng đọc | Đạt < 100 ms |",
        "|---|---|---:|---:|---:|:---:|",
    ]
    for r in results:
        ok = "✅" if r["p95_ms"] < 100 else "❌"
        lines.append(f"| {r['desc']} (`{r['name']}`) | {r['variant']} | {fmt_ms(r['p50_ms'])} | "
                     f"{fmt_ms(r['p95_ms'])} | {r['read_rows']:,} | {ok} |")
    lines += ["", f"Tổng thời gian chạy script: {total_s:,.0f} giây.", ""]
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description="Đo truy vấn dashboard trên dữ liệu giả lập")
    ap.add_argument("--stations", type=int, default=4000)
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--interval", type=int, default=60, help="Chu kỳ báo cáo của mỗi trạm (giây)")
    ap.add_argument("--repeats", type=int, default=10)
    ap.add_argument("--skip-generate", action="store_true")
    ap.add_argument("--only", nargs="*", help="Chỉ chạy các truy vấn có tên này")
    ap.add_argument("--out", help="Ghi kết quả Markdown ra file")
    ap.add_argument("--publish", action="store_true", help="Ghi kết quả vào bigdata.pipeline_metrics")
    ap.add_argument("--drop", action="store_true", help="Xóa database bench rồi thoát")
    args = ap.parse_args()

    cfg = ClickHouseConfig.from_env()
    c = client_for(cfg)
    if args.drop:
        c.command(f"DROP DATABASE IF EXISTS {BENCH_DB} SYNC")
        print(f"Đã xóa {BENCH_DB}")
        return 0

    t_start = time.perf_counter()
    create_schema(c)
    if args.skip_generate:
        sizes = table_sizes(c)
    else:
        print(f"Sinh dữ liệu: {args.stations} trạm x {args.days} ngày, chu kỳ {args.interval}s ...", flush=True)
        t0 = time.perf_counter()
        sizes = generate(c, args.stations, args.days, args.interval)
        print(f"  xong sau {time.perf_counter() - t0:,.0f}s", flush=True)
        c.command(f"OPTIMIZE TABLE {BENCH_DB}.dim_station FINAL")
    for name, n in sizes.items():
        print(f"  {name:<24} {n:>14,}")

    version = c.query("SELECT version()").result_rows[0][0]
    results = []
    for name, desc, base, opt in QUERIES:
        if args.only and name not in args.only:
            continue
        variants = [("gốc", base)]
        if opt:
            variants.append(("tối ưu", opt))
        for variant, sql in variants:
            r = run_query(c, sql.format(db=BENCH_DB), args.repeats)
            r.update(name=name, desc=desc, variant=variant, server_version=version)
            results.append(r)
            print(f"{name:<30} {variant:<7} p50={r['p50_ms']:8.1f}ms p95={r['p95_ms']:8.1f}ms "
                  f"đọc={r['read_rows']:>12,} dòng", flush=True)

    total_s = time.perf_counter() - t_start
    if args.out:
        Path(args.out).write_text(render_markdown(results, sizes, args, total_s), encoding="utf-8")
        print(f"Đã ghi {args.out}")
    if args.publish and results:
        now = datetime.now(timezone.utc)
        rows = []
        for r in results:
            label = f"{r['name']} ({r['variant']})"
            for m in ("p50_ms", "p95_ms", "read_rows"):
                rows.append([now, "bench", m, label, float(r[m])])
        client_for(cfg, cfg.database).insert("pipeline_metrics", rows,
                                             column_names=["ts", "source", "metric", "label", "value"])
        print(f"Đã ghi {len(rows)} chỉ số vào {cfg.database}.pipeline_metrics")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
