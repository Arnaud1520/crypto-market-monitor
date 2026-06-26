# Crypto Market Monitor — Real-Time Data Engineering Project

ARNAUD RAVELOSON / BEN SHUM

## Architecture

Binance WebSocket + Coinbase WebSocket  
→ Kafka Producers  
→ Apache Kafka Topic  
→ Analytics Consumer  
→ MongoDB Storage  
→ FastAPI WebSocket API  
→ Live Dashboard (Chart.js)

## Features

- Real-time trade ingestion
- Apache Kafka event streaming
- Multi-exchange monitoring
- Moving average calculation
- Rolling volume (5 min)
- Trades per second
- Spread detection (Binance vs Coinbase)
- Anomaly detection
- MongoDB persistence
- Live dashboard updates

## Tech Stack

- Python
- JavaScript
- Apache Kafka
- MongoDB
- FastAPI
- WebSocket
- Docker
- Chart.js

## Run

```bash
docker compose up -d
python producer_binance.py
python producer_coinbase.py
python consumer_analytics.py
python -m uvicorn api:app --reload
```