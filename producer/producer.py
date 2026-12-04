
import json
import logging
import os
import time

import yfinance as yf
from kafka import KafkaProducer
from kafka.errors import KafkaError

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TICKS_TOPIC = os.getenv("KAFKA_TICKS_TOPIC", "stock-ticks")
SYMBOLS = os.getenv("STOCK_SYMBOLS", "BTC-USD").split(",")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )


def publish_tick(producer: KafkaProducer, symbol: str, data: dict) -> None:
    price = data.get("price")
    if price is None or price <= 0:
        return
    msg = {
        "symbol": symbol,
        "price": float(price),
        "source_event_time": data.get("time"),
        "producer_received_at": time.time_ns() // 1_000_000,
        "currency": data.get("currency") or "USD",
        "exchange": data.get("exchange") or "UNKNOWN",
        "day_volume": data.get("day_volume"),
        "source": "yfinance",
        "ws_time": data.get("time"),
        "quote_type": data.get("quote_type"),
        "market_hours": data.get("market_hours"),
        "change_percent": data.get("change_percent"),
        "change": data.get("change"),
        "open_price": data.get("open_price"),
        "day_high": data.get("day_high"),
        "day_low": data.get("day_low"),
        "last_size": data.get("last_size"),
        "price_hint": data.get("price_hint"),
        "vol_24hr": data.get("vol_24hr"),
        "vol_all_currencies": data.get("vol_all_currencies"),
        "from_currency": data.get("from_currency"),
        "circulating_supply": data.get("circulating_supply"),
        "market_cap": data.get("market_cap"),
    }
    producer.send(TICKS_TOPIC, key=symbol, value=msg)
    log.info("sent %s", msg)


def main() -> None:
    producer = make_producer()
    tickers = {s: yf.Ticker(s) for s in SYMBOLS}
    
    log.info("using yfinance WebSocket for %s", SYMBOLS)
    ws = yf.WebSocket()
    for s in SYMBOLS:
        ws.subscribe(s)

    def handle(msg: dict) -> None:
        symbol = msg.get("id")
        if symbol in SYMBOLS:
            publish_tick(producer, symbol, msg)

    try:
        ws.listen(handle)

    except KeyboardInterrupt:
        log.info("Stopping producer...")

    finally:
        producer.flush()
        producer.close()
        log.info("Producer stopped.")


if __name__ == "__main__":
    main()
