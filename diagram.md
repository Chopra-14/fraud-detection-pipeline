# Architecture Diagram

```mermaid
flowchart LR

    A[Producer - Python] -->|Avro Events| B[Kafka Topic: raw-transactions]

    B --> C[Kafka Streams App]

    D[Kafka Topic: known-fraudsters] --> C

    C -->|Join + Window Processing| E[Fraud Detection Logic]

    E -->|Alerts| F[Kafka Topic: fraud-alerts]

    C --> G[State Store (RocksDB)]

    G --> H[Interactive Queries API (Javalin)]

    H --> I[User / Client API Call]
