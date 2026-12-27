# Multithreaded Limit Order Book and Matching Engine in Java

A single-file Java implementation of a multithreaded limit order book and matching engine, with a custom throughput/latency benchmark harness.

## Features

- `TreeMap<Long, PriceLevel>` price levels
  - bids: highest price first
  - asks: lowest price first
- `HashMap<Long, Order>` order indexing for O(1) cancel lookup
- Intrusive doubly linked FIFO queue per price level for O(1) cancels
- Object pooling for `Order` objects to reduce GC pressure
- Long-tick pricing to avoid floating-point and `BigDecimal` overhead
- Market orders, limit orders, partial fills, cancels, and price-time priority
- Multithreaded benchmark using one independent order book per symbol/shard

## Correctness Test

```bash
javac LobBenchmark.java
java LobBenchmark --test
```

## Benchmark

```bash
java LobBenchmark
```

This prints throughput, latency percentiles and the mix of operations. Every setting is optional:

| Option | Default | Meaning |
|---|---|---|
| `--symbols` | 8 | Order books, one thread each |
| `--orders` | 1000000 | Timed operations per symbol |
| `--warmup` | 200000 | Untimed operations per symbol before the clock starts |
| `--seed` | 5000 | Resting orders placed on each side of each book at the start |
| `--sample` | 1 | Record latency for one in every N operations |
| `--pool` | 200000 | Most `Order` objects kept for reuse per book |
| `--max-active` | 250000 | Limit on tracked active orders per book |
