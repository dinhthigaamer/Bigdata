"""GBFS simulator -> Kafka.  Ví dụ:
    python main.py                          # chạy với simulator_config.yaml, đẩy vào Kafka
    python main.py --dry-run --duration 20  # không cần Kafka
    python main.py --scenario storm         # kích hoạt bão ngay khi khởi động
Lệnh gõ khi đang chạy: storm | truck | outage | status | quit
"""
import argparse
import logging
import sys
import threading
import time

from .simulator.config import load_config
from .simulator.engine import Engine
from .simulator.sinks import DryRunSink, KafkaSink

log = logging.getLogger("main")


def stdin_loop(engine, stop):
    for line in sys.stdin:
        cmd = line.strip().lower()
        if cmd in ("storm", "truck", "outage"):
            engine.scn.trigger(cmd)
        elif cmd == "status":
            print(engine.summary())
        elif cmd in ("quit", "exit"):
            stop.set()
            return


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="gbfs_simulator/simulator_config.yaml")
    ap.add_argument("--dry-run", action="store_true", help="không gửi Kafka")
    ap.add_argument("--print-every", type=int, default=0, help="dry-run: in 1 message mỗi N message")
    ap.add_argument("--speedup", type=float)
    ap.add_argument("--seed", type=int)
    ap.add_argument("--bootstrap-servers")
    ap.add_argument("--inject-invalid", type=float, help="tỉ lệ message cố tình hỏng để test DLQ (ghi đè config)")
    ap.add_argument("--scenario", action="append", default=[], choices=["storm", "truck", "outage"])
    ap.add_argument("--duration", type=float, help="tự dừng sau N giây thật")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config(args.config)
    if args.speedup:
        cfg["simulation"]["speedup"] = args.speedup
    if args.bootstrap_servers:
        cfg["kafka"]["bootstrap_servers"] = args.bootstrap_servers

    if args.inject_invalid is not None:
        cfg.setdefault("dlq", {})["inject_invalid_rate"] = args.inject_invalid

    sink = DryRunSink(args.print_every) if args.dry_run else KafkaSink(cfg)
    engine = Engine(cfg, sink, seed=args.seed)
    engine.publish_information()
    for s in args.scenario:
        engine.scn.trigger(s)

    stop = threading.Event()
    if sys.stdin.isatty():
        threading.Thread(target=stdin_loop, args=(engine, stop), daemon=True).start()
        log.info("Gõ: storm | truck | outage | status | quit")

    tick = cfg["simulation"]["tick_real_seconds"]
    dt_sim = tick * cfg["simulation"]["speedup"]
    t_end = time.monotonic() + args.duration if args.duration else None
    next_t = last_log = time.monotonic()
    try:
        while not stop.is_set() and (t_end is None or time.monotonic() < t_end):
            engine.tick(dt_sim)
            next_t += tick
            time.sleep(max(0.0, next_t - time.monotonic()))
            if time.monotonic() - last_log >= 5:
                log.info(engine.summary())
                last_log = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        log.info("Dừng. %s", engine.summary())
        sink.flush()


if __name__ == "__main__":
    main()
