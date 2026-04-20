# Experiment Results

## Producer Throughput

Two producer configurations were compared on the same local Kafka setup.

- Baseline: `linger.ms=0`, `batch.size=16384`
- Batching-oriented: `linger.ms=20`, `batch.size=65536`

Observed outcome:

- Baseline average throughput: `11.69 MB/s`
- Batching average throughput: `23.88 MB/s`
- Baseline average throughput: `61,261 msg/s`
- Batching average throughput: `125,165 msg/s`

Interpretation:

Increasing batching nearly doubled producer throughput in this setup, which is consistent with Kafka's batching-friendly design.

Reference plot:

- `results/fig_producer_comparison.png`

## Consumer Rebalance

The rebalance experiment used two consumers in the same group and then intentionally removed one consumer after the system reached steady state.

Observed outcome:

- Lowest remaining-consumer throughput near rebalance: `71,452 msg/s`
- Recovered throughput: about `118,000 msg/s`
- Peak lag after reassignment: `184,268` offsets
- Callback-measured rebalance pause: `2 ms`

Interpretation:

Even on a small local environment, consumer-group reassignment created visible throughput disruption and lag growth. The rebalance callback time was small, but the broader application impact was still measurable.

Reference plots:

- `results/fig_consumer_A_clean_throughput.png`
- `results/fig_consumer_A_clean_lag.png`
