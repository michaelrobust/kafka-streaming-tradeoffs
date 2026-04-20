# Kafka Streaming Tradeoffs

Small, reproducible Kafka experiments that turn two systems questions into measurable results:

- How much does producer batching improve throughput?
- What does consumer-group rebalance look like in throughput and lag?

This repository is organized as a public-safe portfolio project: lightweight code, sample metrics, result figures, and no private data or machine-specific secrets.

## Why This Project Matters

Kafka is easy to describe at a high level, but much harder to explain through evidence. This project focuses on the engineering trade-offs that actually matter in streaming systems:

- higher throughput through batching
- temporary disruption caused by consumer-group reassignment
- reproducible measurement with simple local tooling

## Project Snapshot

| Area | What this project shows |
| --- | --- |
| Producer behavior | Larger batches increased throughput from `11.69 MB/s` to `23.88 MB/s` |
| Consumer behavior | Rebalance caused a visible throughput dip and lag spike |
| Tooling | Python probes, CSV logging, and matplotlib plots |
| Reproducibility | Includes safe sample outputs and helper scripts |

## Result Preview

### Producer throughput comparison

![Producer throughput comparison](results/fig_producer_comparison.png)

### Consumer rebalance behavior

| Throughput during rebalance | Lag during rebalance |
| --- | --- |
| ![Consumer throughput](results/fig_consumer_A_clean_throughput.png) | ![Consumer lag](results/fig_consumer_A_clean_lag.png) |

## What I Built

- A Kafka producer load generator in Python for controlled throughput experiments
- A consumer rebalance probe that logs processing rate, lag, and rebalance pause behavior
- Plotting utilities that convert CSV metrics into presentation-ready figures
- Portable helper scripts for local Kafka startup and topic creation
- A public-safe repository package with sample data and reproducible outputs

## Technical Stack

- Python
- Apache Kafka
- `confluent-kafka`
- pandas
- matplotlib
- shell scripts for local orchestration

## Repository Layout

```text
kafka-streaming-tradeoffs/
├── src/                  # experiment code and plotting scripts
├── scripts/              # local Kafka helper scripts
├── data/sample/          # safe sample metrics from completed runs
├── results/              # generated figures
├── docs/                 # experiment notes and result summary
├── requirements.txt
└── README.md
```

## Key Files

- `src/producer_load_test.py`: generates sustained producer load and logs throughput metrics
- `src/consumer_rebalance_probe.py`: records consumer throughput, lag, and rebalance effects
- `src/plot_producer_comparison.py`: builds the producer comparison chart
- `src/plot_consumer_metrics.py`: generates throughput and lag charts for consumer runs
- `docs/experiment_results.md`: concise interpretation of the observed results

## Reproduce Locally

### Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Download Apache Kafka separately, then point the helper scripts to your local installation:

```bash
export KAFKA_DIR="/absolute/path/to/kafka_2.13-3.9.2"
```

Start Kafka and create a topic:

```bash
zsh scripts/start_local_kafka.sh
zsh scripts/create_kafka_topic.sh kafka-demo 3
```

### Producer experiment

```bash
python src/producer_load_test.py \
  --bootstrap localhost:9092 \
  --topic kafka-demo \
  --threads 4 \
  --duration_s 60 \
  --linger_ms 0 \
  --batch_size 16384 \
  --out_csv data/sample/producer_baseline.csv
```

```bash
python src/producer_load_test.py \
  --bootstrap localhost:9092 \
  --topic kafka-demo \
  --threads 4 \
  --duration_s 60 \
  --linger_ms 20 \
  --batch_size 65536 \
  --out_csv data/sample/producer_batching.csv
```

```bash
python src/plot_producer_comparison.py \
  --baseline-csv data/sample/producer_baseline.csv \
  --batching-csv data/sample/producer_batching.csv \
  --out results/fig_producer_comparison.png
```

### Consumer rebalance experiment

Run two consumers and one producer in separate terminals:

```bash
python src/consumer_rebalance_probe.py \
  --bootstrap localhost:9092 \
  --topic kafka-demo \
  --group g1 \
  --client_suffix A \
  --duration_s 180 \
  --out_csv data/sample/consumer_A.csv
```

```bash
python src/consumer_rebalance_probe.py \
  --bootstrap localhost:9092 \
  --topic kafka-demo \
  --group g1 \
  --client_suffix B \
  --duration_s 180 \
  --out_csv data/sample/consumer_B.csv
```

```bash
python src/producer_load_test.py \
  --bootstrap localhost:9092 \
  --topic kafka-demo \
  --threads 4 \
  --duration_s 180 \
  --linger_ms 5 \
  --batch_size 32768 \
  --out_csv data/sample/producer_for_rebalance.csv
```

After the system reaches steady state, stop one consumer to trigger rebalance, then plot the surviving consumer:

```bash
python src/plot_consumer_metrics.py \
  --csv data/sample/consumer_A.csv \
  --out_prefix results/fig_consumer_A \
  --title "Consumer Rebalance Probe"
```

Stop Kafka when finished:

```bash
zsh scripts/stop_local_kafka.sh
```

## Results Summary

- Batching nearly doubled measured producer throughput in the local test setup.
- Rebalance created a visible short-term throughput drop even though the callback-measured pause was small.
- Lag growth made the operational cost of reassignment much easier to see than rebalance timing alone.

More detail: [docs/experiment_results.md](docs/experiment_results.md)

## Contribution

- Framed the project around measurable streaming-system trade-offs rather than only conceptual explanation
- Implemented the producer and consumer probes in Python
- Logged metrics in reusable CSV format for lightweight reproducibility
- Built result figures suitable for technical writeups or interviews
- Curated a public-safe version of the project by excluding private files, local-only artifacts, and machine-specific paths

## Privacy Note

This public repository intentionally excludes:

- private datasets
- API keys or secrets
- machine-specific absolute paths
- local Kafka binaries and runtime logs
- unrelated personal documents
