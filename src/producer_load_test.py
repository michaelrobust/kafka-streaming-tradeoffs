import argparse
import csv
import json
import os
import signal
import threading
import time
from typing import Any, Dict, List

from confluent_kafka import Producer


stop_event = threading.Event()


def now_ms() -> int:
    return int(time.time() * 1000)


class SharedStats:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.produced = 0
        self.delivered = 0
        self.failed = 0
        self.bytes_sent = 0
        self.latencies_ms: List[float] = []

    def record_produced(self, size_bytes: int) -> None:
        with self.lock:
            self.produced += 1
            self.bytes_sent += size_bytes

    def record_delivery(self, latency_ms: float, ok: bool) -> None:
        with self.lock:
            if ok:
                self.delivered += 1
                self.latencies_ms.append(latency_ms)
            else:
                self.failed += 1

    def snapshot_and_reset_latencies(self) -> Dict[str, Any]:
        with self.lock:
            latencies = list(self.latencies_ms)
            self.latencies_ms.clear()
            return {
                "produced": self.produced,
                "delivered": self.delivered,
                "failed": self.failed,
                "bytes_sent": self.bytes_sent,
                "latencies": latencies,
            }


def build_payload(msg_size: int, worker_id: int, seq: int) -> bytes:
    header = {"worker": worker_id, "seq": seq, "t_ms": now_ms()}
    base = json.dumps(header, separators=(",", ":")).encode("utf-8")
    if len(base) >= msg_size:
        return base[:msg_size]
    return base + b"x" * (msg_size - len(base))


def worker(conf: Dict[str, Any], topic: str, msg_size: int, worker_id: int, stats: SharedStats) -> None:
    producer = Producer(conf)

    def delivery_callback(start_ms: int):
        def _callback(err, _msg) -> None:
            stats.record_delivery(now_ms() - start_ms, ok=(err is None))
        return _callback

    seq = 0
    while not stop_event.is_set():
        payload = build_payload(msg_size, worker_id, seq)
        seq += 1
        while not stop_event.is_set():
            try:
                start = now_ms()
                producer.produce(topic, value=payload, on_delivery=delivery_callback(start))
                stats.record_produced(len(payload))
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)

    producer.flush(10)


def percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = int(round((pct / 100.0) * (len(ordered) - 1)))
    return float(ordered[index])


def run(args: argparse.Namespace) -> None:
    conf: Dict[str, Any] = {
        "bootstrap.servers": args.bootstrap,
        "client.id": "cs777-producer-load-test",
        "linger.ms": args.linger_ms,
        "batch.size": args.batch_size,
        "acks": args.acks,
    }
    if args.compression:
        conf["compression.type"] = args.compression

    stats = SharedStats()
    threads = [
        threading.Thread(
            target=worker,
            args=(conf, args.topic, args.msg_size, idx, stats),
            daemon=True,
        )
        for idx in range(args.threads)
    ]

    for t in threads:
        t.start()

    start = time.time()
    last_delivered = 0
    last_bytes = 0
    with open(args.out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "sec",
                "produced_total",
                "delivered_total",
                "failed_total",
                "mb_sent_total",
                "msg_per_sec",
                "mb_per_sec",
                "p50_delivery_ms",
                "p95_delivery_ms",
                "p99_delivery_ms",
            ]
        )

        while time.time() - start < args.duration_s and not stop_event.is_set():
            time.sleep(1)
            snap = stats.snapshot_and_reset_latencies()
            delivered_now = snap["delivered"]
            bytes_now = snap["bytes_sent"]
            msg_rate = delivered_now - last_delivered
            mb_rate = (bytes_now - last_bytes) / (1024 * 1024)
            last_delivered = delivered_now
            last_bytes = bytes_now
            lats = snap["latencies"]
            writer.writerow(
                [
                    int(time.time() - start),
                    snap["produced"],
                    delivered_now,
                    snap["failed"],
                    round(bytes_now / (1024 * 1024), 4),
                    msg_rate,
                    round(mb_rate, 4),
                    round(percentile(lats, 50), 3),
                    round(percentile(lats, 95), 3),
                    round(percentile(lats, 99), 3),
                ]
            )

    stop_event.set()
    for t in threads:
        t.join(timeout=2)

    print(f"Wrote metrics to {os.path.abspath(args.out_csv)}")


def handle_signal(_signum, _frame) -> None:
    stop_event.set()


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Kafka producer throughput probe")
    ap.add_argument("--bootstrap", required=True, help="Kafka bootstrap servers")
    ap.add_argument("--topic", required=True, help="Topic name")
    ap.add_argument("--threads", type=int, default=4, help="Producer worker threads")
    ap.add_argument("--duration_s", type=int, default=60, help="Run duration in seconds")
    ap.add_argument("--msg_size", type=int, default=200, help="Approx payload size in bytes")
    ap.add_argument("--linger_ms", type=int, default=0, help="Producer linger.ms")
    ap.add_argument("--batch_size", type=int, default=16384, help="Producer batch.size")
    ap.add_argument("--acks", default="1", help="Producer acks setting")
    ap.add_argument("--compression", default="", help="Optional compression.type")
    ap.add_argument("--out_csv", default="producer_metrics.csv", help="Output CSV path")
    return ap.parse_args()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    run(parse_args())
