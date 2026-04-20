import argparse

import matplotlib.pyplot as plt
import pandas as pd


def main() -> None:
    ap = argparse.ArgumentParser(description="Plot Kafka consumer rebalance metrics")
    ap.add_argument("--csv", required=True, help="Input consumer CSV")
    ap.add_argument("--out_prefix", required=True, help="Output PNG prefix")
    ap.add_argument("--title", default="Consumer Rebalance Probe", help="Plot title prefix")
    args = ap.parse_args()

    df = pd.read_csv(args.csv)
    t0 = df["t_ms"].min()
    df["t_sec"] = (df["t_ms"] - t0) / 1000.0

    plt.figure(figsize=(8, 4.5))
    plt.plot(df["t_sec"], df["proc_per_sec"], label="msg/s")
    plt.xlabel("Time (sec)")
    plt.ylabel("Processing rate (msg/s)")
    plt.title(f"{args.title} - Throughput")
    plt.grid(True, alpha=0.25)
    plt.tight_layout()
    plt.savefig(f"{args.out_prefix}_throughput.png", dpi=200)

    plt.figure(figsize=(8, 4.5))
    plt.plot(df["t_sec"], df["lag_offsets_sum"], label="lag")
    plt.xlabel("Time (sec)")
    plt.ylabel("Lag (offsets)")
    plt.title(f"{args.title} - Lag")
    plt.grid(True, alpha=0.25)
    plt.tight_layout()
    plt.savefig(f"{args.out_prefix}_lag.png", dpi=200)


if __name__ == "__main__":
    main()
