# GBFS Simulator + Kafka (KRaft)

Tầng ingestion của dự án giám sát GBFS: simulator sinh dữ liệu giả (Poisson hai đỉnh sáng chiều, Token Bucket,
3 kịch bản bão / xe tải điều phối / mất kết nối, thời tiết, xe tự do), prototype gọi feed GBFS thật, và Kafka.
Schema message: xem [docs/SCHEMAS.md](docs/SCHEMAS.md).

## 1. Dựng Kafka (KRaft) và tạo topic

```bash
docker compose -f ./gbfs_simulator/docker-compose.yml up -d
```

`kafka-init` tạo 5 topic (auto-create bị tắt); Kafka UI ở http://localhost:8080.

## 2. Chạy simulator (theo simulator_config.yaml)

```bash
pip install -r gbfs_simulator/requirements.txt
python -m gbfs_simulator.main                                # đẩy vào Kafka
python -m gbfs_simulator.main --dry-run --duration 20        # không cần Kafka
python -m gbfs_simulator.main --scenario storm --scenario truck --scenario outage
python -m gbfs_simulator.main --inject-invalid 0.02          # cố tình làm hỏng 2% message để thấy DLQ
```

Khi chạy trong terminal, gõ: `storm`, `truck`, `outage`, `status`, `quit`.

## 3. Prototype gọi feed GBFS thật

```bash
python -m gbfs_simulator.gbfs_prototype.py --dry-run --once                      # thử một vòng, không cần Kafka
python -m gbfs_simulator.gbfs_prototype.py --url https://<host>/gbfs.json        # poll theo ttl, ghi vào Kafka
```

Mặc định gọi discovery của Citi Bike NYC (`simulator/gbfs_client.py: DEFAULT_DISCOVERY_URL`); nếu URL đổi, truyền
`--url`. Prototype hỗ trợ GBFS 1.x/2.x/3.0, chuẩn hoá theo schema, bỏ qua bản ghi không đổi, và đẩy lỗi
(fetch / parse / sai schema) vào `dlq`. Nó ghi cùng topic với simulator (`source` = `gbfs`), nên không chạy cả hai
vào cùng cluster nếu muốn tách dữ liệu thật và giả.

Xem message:

```bash
docker exec -it gbfs-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic station.status --from-beginning --max-messages 5
docker exec -it gbfs-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dlq --from-beginning --max-messages 5
```

## Test

```bash
python -m pytest -q gbfs_simulator/tests
```

Gồm: Token Bucket, validate schema + DLQ, mọi message simulator sinh ra đều hợp lệ theo schema, và prototype
GBFS chạy trọn vòng với mock server (v2.3 và v3.0).

## Lưu ý về thời gian

`ttl_seconds` và thời lượng kịch bản tính theo **thời gian mô phỏng**. Với speedup 60, 1 ngày mô phỏng = 24 phút
thật; mất kết nối 5-15 phút mô phỏng = 5-15 giây thật.

Với 200 trạm và ttl 30s mô phỏng (0,5s thật) nhu cầu là ~400 msg/s, cộng xe tự do và thời tiết, lớn hơn refill
200 msg/s nên Token Bucket sẽ throttle (trạm chưa có token báo ở tick sau, gửi trạng thái mới nhất). Muốn không
throttle: tăng `token_bucket.refill_per_sec` lên 500 trở lên hoặc đặt `ttl_seconds: 60`.
