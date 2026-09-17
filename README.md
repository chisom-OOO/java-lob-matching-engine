\# Multithreaded Limit Order Book and Matching Engine in Java



A single-file Java implementation of a multithreaded limit order book and matching engine, with a custom throughput/latency benchmark harness.



\## Features



\- `TreeMap<Long, PriceLevel>` price levels

&#x20; - bids: highest price first

&#x20; - asks: lowest price first

\- `HashMap<Long, Order>` order indexing for O(1) cancel lookup

\- Intrusive doubly linked FIFO queue per price level for O(1) cancels

\- Object pooling for `Order` objects to reduce GC pressure

\- Long-tick pricing to avoid floating-point and `BigDecimal` overhead

\- Market orders, limit orders, partial fills, cancels, and price-time priority

\- Multithreaded benchmark using one independent order book per symbol/shard



\## Correctness Test



```bash

javac LobBenchmark.java

java LobBenchmark --test

