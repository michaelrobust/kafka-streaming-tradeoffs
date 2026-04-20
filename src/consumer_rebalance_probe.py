import argparse
import csv
import json
import os
import signal
import time
from typing import Optional

from confluent_kafka import Consumer, KafkaException, TopicPartition


running = True
last_revoked_ms: Optional[int] = None
last_assigned_ms: Optional[int] = None
last_rebalance_pause_ms = 0


def now_ms() -> int:
    return int(time.time() * 1000)


def handle_signal(_signum, _frame) -> None:
    global running
    running = False


def on_assign(consumer: Consumer, partitions) -> None:
    global last_assigned_ms, last_rebalance_pause_ms
    last_assigned_ms = now_ms()
    if last_revoked_ms is not None:
        last_rebalance_pause_ms = last_assigned_ms - last_revoked_ms
    consumer.assign(partitions)


def on_revoke(consumer: Consumer, partitions) -> None:
    global last_revoked_ms
    last_revoked_ms = now_ms()
    consumer.unassign()


def safe_end_offset(consumer: Consumer, tp: TopicPartition) -> Optional[int]:
    try:
        low, high = consumer.get_watermark_offsets(tp, timeout=2.0)
        return high
    except KafkaException:
        return None


def estimate_lag(consumer: Consumer, topic: str) -> int:
    total_lag = 0
    assignments = consumer.assignment()
    for assigned in assignments:
        position_list = consumer.position([assigned])
        if not position_list:
            continue
        pos = position_list[0].offset
        end = safe_end_offset(consumer, TopicPartition(topic, assigned.partition))
        if end is not None and pos >= 0:
            total_lag += max(end - pos, 0)
    return total_lag


def parse_payload_timestamp(raw: bytes) -> Optional[int]:
    try:
        payload = json.loads(raw.decode("utf-8"))
        return int(payload.get("t_ms"))
    except Exception:
        return None


def run(args: argparse.Namespace) -> None:
    conf = {
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "client.id": f"consumer-{args.client_suffix}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }
    consumer = Consumer(conf)
    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)

    start = time.time()
    last_tick = time.time()
    processed_total = 0
    processed_since_last_tick = 0
    latency_samples = []

    with open(args.out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "t_ms",
                "consumer_id",
                "processed_total",
                "proc_per_sec",
                "lag_offsets_sum",
                "rebalance_pause_ms",
                "p50_e2e_ms",
                "p95_e2e_ms",
            ]
        )

        try:
            while running and time.time() - start < args.duration_s:
                msg = consumer.poll(0.2)
                if msg is None:
                    pass
                elif msg.error():
                    raise KafkaException(msg.error())
                else:
                    processed_total += 1
                    processed_since_last_tick += 1
                    produced_ms = parse_payload_timestamp(msg.value())
                    if produced_ms is not None:
                        latency_samples.append(now_ms() - produced_ms)

                if time.time() - last_tick >= 1.0:
                    lag = estimate_lag(consumer, args.topic)
                    writer.writerow(
                        [
                            now_ms(),
                            args.client_suffix,
                            processed_total,
                            processed_since_last_tick,
                            lag,
                            last_rebalance_pause_ms,
                            percentile(latency_samples, 50),
                            percentile(latency_samples, 95),
                        ]
                    )
                    processed_since_last_tick = 0
                    latency_samples = []
                    last_tick = time.time()
        finally:
            consumer.close()

    print(f"Wrote metrics to {os.path.abspath(args.out_csv)}")


def percentile(values, pct):
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = int(round((pct / 100.0) * (len(ordered) - 1)))
    return float(ordered[idx])


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Kafka consumer rebalance probe")
    ap.add_argument("--bootstrap", required=True, help="Kafka bootstrap servers")
    ap.add_argument("--topic", required=True, help="Topic name")
    ap.add_argument("--group", required=True, help="Consumer group id")
    ap.add_argument("--client_suffix", default="A", help="Suffix to identify this consumer")
    ap.add_argument("--duration_s", type=int, default=180, help="Run duration in seconds")
    ap.add_argument("--out_csv", default="consumer_metrics.csv", help="Output CSV path")
    return ap.parse_args()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    run(parse_args())
