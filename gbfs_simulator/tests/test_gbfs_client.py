import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from btl_bigdata.gbfs_simulator.simulator.config import load_config
from btl_bigdata.gbfs_simulator.simulator.gbfs_client import GbfsPoller, http_get_json
from btl_bigdata.gbfs_simulator.simulator.publisher import Publisher

CFG = load_config("simulator_config.yaml")


class Cap:
    def __init__(self): self.msgs = []
    def send(self, topic, key, value): self.msgs.append((topic, key, value))
    def poll(self): pass
    def flush(self): pass


def make_docs(base):
    feed = lambda n: {"name": n, "url": f"{base}/{n}.json"}
    return {
        "/gbfs.json": {"last_updated": 1700000000, "ttl": 60, "version": "2.3", "data": {"en": {"feeds": [
            feed("system_information"), feed("station_information"), feed("station_status"),
            feed("free_bike_status")]}}},
        "/system_information.json": {"last_updated": 1700000000, "ttl": 60, "data": {"system_id": "mock_sys"}},
        "/station_information.json": {"last_updated": 1700000000, "ttl": 60, "data": {"stations": [
            {"station_id": "a", "name": "A", "lat": 40.71, "lon": -74.0, "capacity": 30, "extra": "bỏ qua"},
            {"station_id": "b", "name": "B", "lat": 40.72, "lon": -74.01}]}},
        "/station_status.json": {"last_updated": 1700000100, "ttl": 30, "data": {"stations": [
            {"station_id": "a", "num_bikes_available": 5, "is_installed": 1, "is_renting": 1,
             "is_returning": 1, "last_reported": 1700000090, "num_ebikes_available": 2},
            {"station_id": "b", "num_bikes_available": -3, "is_installed": 1, "is_renting": 1,
             "is_returning": 1, "last_reported": 1700000090},             # sai schema -> dlq
            {"station_id": "c", "num_bikes_available": 1}]}},             # thiếu field -> parse_error
        "/free_bike_status.json": {"last_updated": 1700000100, "ttl": 60, "data": {"bikes": [
            {"bike_id": "v1", "lat": 40.7, "lon": -74.0, "is_reserved": 0, "is_disabled": 0}]}},
    }


def serve(docs):
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            doc = docs.get(self.path)
            self.send_response(200 if doc else 404)
            self.end_headers()
            self.wfile.write(json.dumps(doc or {}).encode())
        def log_message(self, *a): pass
    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def test_poll_mock_server_end_to_end():
    docs = {}
    srv, base = serve(docs)
    docs.update(make_docs(base))        # handler đọc cùng dict nên URL khớp cổng thật
    try:
        cap = Cap()
        pub = Publisher(cap, CFG, source="gbfs", inject_rate=0)
        poller = GbfsPoller(f"{base}/gbfs.json", pub, fetch=lambda u: http_get_json(u, retries=1))
        counts, ttl = poller.run_once()
        by_topic = {}
        for t, k, v in cap.msgs:
            by_topic.setdefault(t, []).append((k, v))
        assert ttl == 30
        assert len(by_topic["station.info"]) == 2
        assert [k for k, _ in by_topic["station.status"]] == ["a"]
        assert by_topic["station.status"][0][1]["is_installed"] is True
        assert by_topic["station.status"][0][1]["source"] == "gbfs"
        assert by_topic["station.status"][0][1]["system_id"] == "mock_sys"
        veh = by_topic["vehicle.status"][0][1]
        assert veh["vehicle_id"] == "v1" and veh["last_reported"] == 1700000100   # lấy last_updated của feed
        kinds = sorted(v["error_type"] for _, v in by_topic["dlq"])
        assert kinds == ["parse_error", "schema_validation"]
        # vòng 2: dữ liệu không đổi -> không gửi lại bản ghi hợp lệ
        before = len([1 for t, _, _ in cap.msgs if t != "dlq"])
        poller.run_once()
        assert len([1 for t, _, _ in cap.msgs if t != "dlq"]) == before
    finally:
        srv.shutdown()


def test_gbfs_v3_format():
    docs = {
        "d": {"last_updated": "2026-11-30T10:00:00Z", "ttl": 60, "version": "3.0", "data": {"feeds": [
            {"name": "station_information", "url": "si"}, {"name": "station_status", "url": "ss"},
            {"name": "vehicle_status", "url": "vs"}]}},
        "si": {"last_updated": "2026-11-30T10:00:00Z", "ttl": 60, "data": {"stations": [
            {"station_id": "x", "name": [{"text": "Trạm X", "language": "vi"}], "lat": 1.0, "lon": 2.0}]}},
        "ss": {"last_updated": "2026-11-30T10:00:00Z", "ttl": 60, "data": {"stations": [
            {"station_id": "x", "num_bikes_available": 4, "is_installed": True, "is_renting": True,
             "is_returning": True, "last_reported": "2026-11-30T09:59:00Z"}]}},
        "vs": {"last_updated": "2026-11-30T10:00:00Z", "ttl": 60, "data": {"vehicles": [
            {"vehicle_id": "q", "lat": 1.0, "lon": 2.0, "is_reserved": False, "is_disabled": False}]}},
    }
    cap = Cap()
    poller = GbfsPoller("d", Publisher(cap, CFG, source="gbfs", inject_rate=0), fetch=docs.__getitem__)
    counts, _ = poller.run_once()           # feed mặc định free_bike_status -> alias sang vehicle_status
    assert counts["sent"] == 3 and counts["dlq"] == 0, counts
    topics = {t: v for t, _, v in cap.msgs}
    assert topics["station.info"]["name"] == "Trạm X"
    assert topics["station.status"]["last_reported"] == 1796032740


def test_fetch_error_goes_to_dlq():
    def boom(url): raise OSError("connection refused")
    cap = Cap()
    poller = GbfsPoller("d", Publisher(cap, CFG, source="gbfs", inject_rate=0), fetch=boom)
    counts, ttl = poller.run_once()
    assert counts["fetch_error"] == 1 and cap.msgs[0][0] == "dlq" and cap.msgs[0][2]["error_type"] == "fetch_error"
