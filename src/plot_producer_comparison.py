import argparse

import matplotlib.pyplot as plt
import pandas as pd


def main() -> None:
    ap = argparse.ArgumentParser(description="Compare Kafka producer throughput runs")
    ap.add_argument("--baseline-csv", required=True, help="Baseline producer CSV")
    ap.add_argument("--batching-csv", required=True, help="Batching producer CSV")
    ap.add_argument("--out", required=True, help="Output PNG path")
    args = ap.parse_args()

    baseline = pd.read_csv(args.baseline_csv)
    batching = pd.read_csv(args.batching_csv)

    plt.figure(figsize=(8, 4.5))
    plt.plot(baseline["sec"], baseline["mb_per_sec"], label="Baseline", linewidth=2)
    plt.plot(batching["sec"], batching["mb_per_sec"], label="Batching", linewidth=2)
    plt.xlabel("Time (sec)")
    plt.ylabel("Throughput (MB/s)")
    plt.title("Producer Throughput Comparison")
    plt.grid(True, alpha=0.25)
    plt.legend()
    plt.tight_layout()
    plt.savefig(args.out, dpi=200)


if __name__ == "__main__":
    main()
