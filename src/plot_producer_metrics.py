import argparse

import matplotlib.pyplot as plt
import pandas as pd


def main() -> None:
    ap = argparse.ArgumentParser(description="Plot Kafka producer metrics")
    ap.add_argument("--csv", required=True, help="Input producer CSV")
    ap.add_argument("--out", required=True, help="Output PNG path")
    ap.add_argument("--title", default="Producer Throughput", help="Plot title")
    args = ap.parse_args()

    df = pd.read_csv(args.csv)

    plt.figure(figsize=(8, 4.5))
    plt.plot(df["sec"], df["mb_per_sec"], label="MB/s")
    plt.xlabel("Time (sec)")
    plt.ylabel("Throughput (MB/s)")
    plt.title(args.title)
    plt.grid(True, alpha=0.25)
    plt.tight_layout()
    plt.savefig(args.out, dpi=200)


if __name__ == "__main__":
    main()
