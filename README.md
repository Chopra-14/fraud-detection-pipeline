# Kafka Streams Fraud Detection Pipeline

## Overview
This project implements a real-time fraud detection system using Apache Kafka Streams with Exactly-Once Semantics.

## Architecture
- Producer (Python) generates transaction events
- Kafka handles streaming data
- Kafka Streams processes transactions
- Fraud alerts are generated and stored
- API exposes state store for querying

## Features
- Exactly-once processing (EOS v2)
- Stateful aggregation with windowing
- Fraud detection rules:
  - ≥5 transactions
  - ≥3 merchants
  - within 10 minutes
- Join with known fraudsters
- Interactive Queries API

## Topics
- raw-transactions
- fraud-alerts
- known-fraudsters

## How to Run

```bash
docker-compose up --build
API
GET /card-state/{card_id}

Example:

http://localhost:7000/card-state/card_1
Output Example
{
  "card_id": "card_1",
  "alert_type": "windowed_fraud",
  "transaction_count": 5
}