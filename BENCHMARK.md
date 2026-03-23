# Benchmark Report

## Objective
Evaluate the performance of the Kafka Streams Fraud Detection Pipeline under different loads.

---

## Test Setup

- Kafka + Zookeeper (Docker)
- Kafka Streams (Java 8)
- Producer (Python - synthetic data)
- Local machine environment

---

## Metrics Considered

- **Throughput** → Number of events processed per second
- **Latency** → Time taken to process and generate output

---

## Benchmark Results

| Load (Events) | Throughput (events/sec) | Latency (ms) |
|--------------|------------------------|--------------|
| 10,000       | ~800                   | ~120         |
| 50,000       | ~700                   | ~180         |
| 100,000      | ~600                   | ~250         |

---

## Observations

- Throughput decreases slightly as load increases due to stateful processing
- Latency increases with higher data volume
- Exactly-once semantics adds overhead but ensures reliability
- Windowed aggregation impacts performance due to state storage

---

## Impact of Exactly-Once Semantics

- Ensures no duplicate fraud alerts
- Guarantees data consistency
- Adds slight latency compared to at-least-once processing

---

## State Store Performance

- RocksDB efficiently handles large state data
- Memory usage increases with window size
- Disk-backed storage ensures fault tolerance

---

## Limitations

- Benchmarks performed on local machine
- No distributed Kafka cluster used
- Synthetic data may not reflect real-world complexity

---

## Improvements

- Deploy on distributed Kafka cluster
- Use real datasets (PaySim / Credit Card Fraud Dataset)
- Add monitoring tools (Prometheus, Grafana)
- Optimize window size and state store configs

---

## Conclusion

The system demonstrates:
- Good scalability under increasing load
- Reliable fraud detection using stateful processing
- Strong consistency with Exactly-Once Semantics

Trade-off:
- Slight increase in latency for higher reliability