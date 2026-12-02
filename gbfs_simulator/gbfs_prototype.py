"""Prototype: gọi một feed GBFS thật và đẩy vào Kafka theo schema đã chốt.
    python gbfs_prototype.py --dry-run --once                # thử, không cần Kafka
    python gbfs_prototype.py --url https://.../gbfs.json     # poll liên tục theo ttl, ghi vào Kafka
Lưu ý: ghi vào cùng topic với simulator (field `source` = "gbfs" để phân biệt); đừng chạy cả hai vào cùng
một cluster nếu không muốn trộn dữ liệu thật và giả.
"""
import argparse
import logging

from btl_bigdata.gbfs_simulator.simulator.config import load_config
from btl_bigdata.gbfs_simulator.simulator.gbfs_client import DEFAULT_DISCOVERY_URL, DEFAULT_FEEDS, GbfsPoller
from btl_bigdata.gbfs_simulator.simulator.publisher import Publisher
from btl_bigdata.gbfs_simulator.simulator.sinks import DryRunSink, KafkaSink


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default=DEFAULT_DISCOVERY_URL, help="URL gbfs.json (auto-discovery)")
    ap.add_argument("--feeds", default=",".join(DEFAULT_FEEDS))
    ap.add_argument("--lang", default="en")
    ap.add_argument("--config", default="simulator_config.yaml")
    ap.add_argument("--bootstrap-servers")
    ap.add_argument("--system-id", help="dùng khi feed không có system_information")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--print-every", type=int, default=500, help="dry-run: in 1 message mỗi N message")
    ap.add_argument("--once", action="store_true", help="chỉ chạy một vòng")
    ap.add_argument("--cycles", type=int, help="số vòng tối đa")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config(args.config)
    if args.bootstrap_servers:
        cfg["kafka"]["bootstrap_servers"] = args.bootstrap_servers
    sink = DryRunSink(args.print_every) if args.dry_run else KafkaSink(cfg)
    pub = Publisher(sink, cfg, source="gbfs", system_id=args.system_id, inject_rate=0.0)
    poller = GbfsPoller(args.url, pub, feeds=[f.strip() for f in args.feeds.split(",") if f.strip()], lang=args.lang)
    try:
        poller.run_forever(max_cycles=1 if args.once else args.cycles)
    except KeyboardInterrupt:
        pass
    finally:
        logging.getLogger("gbfs").info("Thống kê: %s", dict(pub.stats))
        sink.flush()


if __name__ == "__main__":
    main()
