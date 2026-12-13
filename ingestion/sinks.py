from common.envelope import (StationInfoEnvelope, StationStatusEnvelope, WeatherEnvelope,
                             DlqEnvelope, RawEnvelope)
from pathlib import Path 
import threading

# ---------------------------------------------------------------------- Sinks
class JsonlSink:
    """Sink ghi ra file JSONL (mỗi dòng là một envelope dạng JSON).

    Mỗi (topic, system_id) ghi vào một file riêng: `<out_dir>/<topic>.<system_id>.jsonl`.
    Dùng lock vì nhiều thread worker có thể ghi cùng lúc.
    """

    def __init__(self, out_dir: str):
        """Tạo thư mục đầu ra (nếu chưa có) và khởi tạo lock dùng chung giữa các thread."""
        self.dir = Path(out_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()

    def send(self, topic: str, system_id: str, records: list) -> None:
        """Ghi danh sách envelope hợp lệ vào file `<topic>.<system_id>.jsonl` (append)."""
        path = self.dir / f"{topic}.{system_id}.jsonl"
        with self.lock:
            with open(path, "a", encoding="utf-8") as f:
                for r in records:
                    f.write(r.model_dump_json() + "\n")

    def send_to_dlq(self, records: list) -> None:
        """Ghi các envelope lỗi (Dead Letter Queue) vào file DLQ riêng theo system_id."""
        with self.lock:
            for r in records:
                path = self.dir / f"{DlqEnvelope.topic}.{r.system_id}.jsonl"
                with open(path, "a", encoding="utf-8") as f:
                    f.write(r.model_dump_json() + "\n")

    def close(self) -> None:
        """Không có tài nguyên nào cần đóng (file được mở/đóng trong từng lần ghi)."""
        pass


class KafkaSink:
    """Mỗi message là một envelope; key lấy từ envelope.key() (GBFS: system_id:station_id)."""

    def __init__(self, bootstrap: str):
        """Tạo Kafka Producer kết nối tới `bootstrap` (vd: localhost:9092).

        linger.ms=50 gom message vài chục ms để gửi theo batch, nén bằng lz4 cho nhẹ băng thông.
        """
        # import muộn để file sink không cần thư viện
        from confluent_kafka import Producer
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "linger.ms": 50,
            "compression.type": "lz4",
        })

    def send(self, topic: str, system_id: str, records: list) -> None:
        """Đẩy từng envelope lên Kafka topic, rồi flush tối đa 10 giây.

        `system_id` không dùng ở đây (giữ để cùng chữ ký với JsonlSink);
        key của message do envelope.key() quyết định để cùng trạm luôn vào cùng partition.
        """
        for r in records:
            self.producer.produce(topic, key=r.key(),
                                  value=r.model_dump_json())
            # xử lý callback giao hàng, tránh đầy hàng đợi nội bộ
            self.producer.poll(0)
        self.producer.flush(10)

    def send_to_dlq(self, records: list) -> None:
        """Đẩy các envelope lỗi lên topic DLQ của Kafka."""
        for r in records:
            self.producer.produce(
                DlqEnvelope.topic,
                key=r.key(),
                value=r.model_dump_json()
            )
            self.producer.poll(0)

        self.producer.flush(10)

    def close(self) -> None:
        """Flush nốt các message còn trong hàng đợi trước khi thoát chương trình."""
        self.producer.flush(10)
