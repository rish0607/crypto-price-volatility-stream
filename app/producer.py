"""Read Binance aggregate trades and publish normalized ticks to Kafka."""
import json
import logging
import os
import random
import time
from datetime import datetime, timezone

import websocket
from confluent_kafka import Producer

BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "market-ticks")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",") if s.strip()]
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(), format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")
producer = Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True, "acks": "all", "retries": 10, "linger.ms": 20})


def publish(raw: str) -> None:
    try:
        trade = json.loads(raw)
        symbol, price = str(trade["s"]).upper(), float(trade["p"])
        if symbol not in SYMBOLS or price <= 0:
            raise ValueError("unknown symbol or non-positive price")
        event = {
            "symbol": symbol,
            "trade_id": str(trade["a"]),
            "event_time": datetime.fromtimestamp(int(trade["T"]) / 1000, timezone.utc).isoformat(),
            "price": price,
        }
        producer.produce(TOPIC, key=f"{symbol}:{event['trade_id']}", value=json.dumps(event))
    except Exception as exc:
        log.warning("Malformed exchange message: %s", exc)
        producer.produce(f"{TOPIC}-dlq", value=json.dumps({"raw": raw, "error": str(exc)}))
    producer.poll(0)


def main() -> None:
    if not SYMBOLS:
        raise ValueError("SYMBOLS must contain at least one market pair")
    streams = "/".join(f"{symbol.lower()}@aggTrade" for symbol in SYMBOLS)
    url = f"wss://stream.binance.com:9443/stream?streams={streams}"

    def handle_message(_ws, message: str) -> None:
        try:
            envelope = json.loads(message)
            publish(json.dumps(envelope.get("data", envelope)))
        except Exception as exc:
            log.warning("Could not decode exchange envelope: %s", exc)
            producer.produce(f"{TOPIC}-dlq", value=json.dumps({"raw": message, "error": str(exc)}))

    backoff = 1
    while True:
        log.info("Connecting to Binance stream for %s", ", ".join(SYMBOLS))
        ws = websocket.WebSocketApp(
            url,
            on_message=handle_message,
            on_error=lambda _ws, error: log.warning("WebSocket error: %s", error),
            on_close=lambda _ws, code, msg: log.warning("WebSocket closed (%s): %s", code, msg),
        )
        ws.run_forever(ping_interval=20, ping_timeout=10)
        producer.flush(10)
        delay = min(backoff, 60) + random.random()
        log.warning("Reconnecting in %.1f seconds", delay)
        time.sleep(delay)
        backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    main()
