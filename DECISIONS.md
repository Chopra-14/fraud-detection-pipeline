# Design Decisions

## 1. Exactly-Once Semantics (EOS)

### Decision:
Used Kafka Streams configuration:
processing.guarantee = exactly_once_v2

### Reason:
- Ensures each message is processed exactly once
- Prevents duplicate fraud alerts
- Guarantees atomic writes to output topics

### Benefits:
- No duplicate processing
- Strong data consistency
- Reliable financial transaction handling

### Trade-offs:
- Slightly higher latency
- Increased processing overhead
- More resource usage compared to at-least-once

---

## 2. Late Event Handling

### Decision:
Used window with grace period:

- Window size: 10 minutes
- Grace period: 2 minutes

### Reason:
- Allows late-arriving transactions to still be processed
- Handles real-world delays in event streaming

### Behavior:
- Events arriving within 2 minutes after window close → accepted
- Events arriving after grace period → dropped

### Benefits:
- Improved accuracy of fraud detection
- Better handling of delayed data

### Trade-offs:
- Slight delay in finalizing window results
- Increased state retention time

---

## 3. Fraud Detection Logic

### Rule:
A transaction is flagged as fraud if:
- ≥ 5 transactions
- ≥ 3 different merchants
- within 10-minute window

### Reason:
- Detects suspicious rapid spending behavior
- Identifies unusual merchant diversity

---

## 4. Stateful Aggregation

### Decision:
Used Kafka Streams windowed aggregation with state store

### Reason:
- Required to track transactions over time
- Enables counting and merchant tracking

### Technology:
- RocksDB (default Kafka Streams state store)

---

## 5. Join Strategy

### Decision:
Used KStream-KTable left join

### Reason:
- Enables real-time lookup of known fraudsters
- Immediate fraud detection for flagged cards

---

## 6. API Design (Interactive Queries)

### Decision:
Exposed state store via REST API using Javalin

### Endpoint:
GET /card-state/{card_id}

### Reason:
- Allows querying real-time fraud state
- Provides visibility into streaming data

---

## Summary

This design ensures:
- High reliability (Exactly-Once Semantics)
- Real-time fraud detection
- Scalable stream processing
- Fault-tolerant architecture