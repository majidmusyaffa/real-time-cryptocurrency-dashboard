# Real-Time Crypto Market Data Pipeline

Real-time crypto market data pipeline: price ticks from the **yfinance WebSocket** are sent to **Apache Kafka**, stored in **ClickHouse** (Kafka Engine + Materialized View + MergeTree pattern), then visualized as OHLC candlesticks in **Grafana**. All services are orchestrated with **Docker Compose**.

```
yfinance WebSocket → producer.py → Kafka (stock-ticks) → ClickHouse (bronze) → Grafana
```

| Component | Technology |
|---|---|
| Data source | yfinance WebSocket (BTC-USD, ETH-USD) |
| Message broker | Apache Kafka 3.6.1 (KRaft) |
| Storage | ClickHouse 25.8 (database `bronze`) |
| Visualization | Grafana 11.4.0 + ClickHouse plugin |
| Orchestration | Docker Compose (7 services) |

## Documentation

### Kafka Topic in AKHQ

![stock-ticks topic in AKHQ](assets/akhq_view_topic.png)

### Example of event sent to topic `stock-ticks`

![Example tick message in AKHQ](assets/akhq_view_event_example.png)

### Bronze Table in ClickHouse

![Data in ClickHouse](assets/clickhouse_view.png)

### Result in Grafana Dashboard

![Grafana dashboard](assets/grafana_dashboard.png)

## How to run

```bash
docker compose up -d
```

| Service | URL | user / pass |
|---|---|---|
| Grafana | http://localhost:3000 | admin / admin |
| AKHQ (Kafka UI) | http://localhost:8081 | — |
| ClickHouse HTTP | http://localhost:8123 | admin / admin |

Check incoming data:

```bash
docker exec -it clickhouse clickhouse-client --user admin --password admin \
  --query "SELECT count() FROM bronze.stock_data_storage"
```

## Project Structure

```
final_project/
├── producer/              # producer.py (yfinance → Kafka) + Dockerfile
├── clickhouse/init.sql    # DDL: bronze database, Kafka table, MV, MergeTree
├── dashboard/grafana/     # provisioning + dashboard JSON
├── assets/                # documentation screenshots
└── docker-compose.yml     # 7 services: kafka, akhq, producer, clickhouse, grafana
```
