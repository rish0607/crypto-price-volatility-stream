# Crypto Price & Volatility Stream

A local streaming project: Binance public aggregate-trade WebSockets → Apache Kafka → Spark Structured Streaming → PostgreSQL → Streamlit.

## Run it

Requirements: Docker Desktop with Compose enabled and internet access for image/dependency downloads and Binance's public WebSocket.

This stack uses the official Apache Kafka Docker image in single-node KRaft mode, with one broker/controller for local development.

```powershell
docker compose up --build
```

Open the dashboard at [http://localhost:8501](http://localhost:8501). Stop with `Ctrl+C`; `docker compose down` stops and removes containers. PostgreSQL data and Spark checkpoints use named volumes and persist after `down`. To reset the demo, `docker compose down -v` deletes those volumes.

If switching from the earlier Redpanda setup, first run `docker compose down --remove-orphans`. This removes the old broker container while keeping the PostgreSQL and checkpoint volumes.

The first finalized windows appear after the event-time window ends and the 20-second watermark delay. Binance emits trades only when trades occur, so a quiet pair may show no fresh rows for a while.

## Pipeline phases

1. **Ingest:** `app/producer.py` subscribes to BTCUSDT, ETHUSDT, and SOLUSDT. It normalizes trades to `{symbol, trade_id, event_time, price}` and publishes keyed by symbol and trade ID. Producer idempotence protects broker retries.
2. **Clean:** `app/stream_job.py` parses JSON, sends invalid messages to `dead_letter_events`, rejects missing or invalid prices, and suppresses duplicate `(symbol, trade_id)` values within the 20-second watermark horizon. It writes accepted events to the Kafka topic `market-ticks-clean`. The separate topic keeps Spark's deduplication and aggregation state in separate streaming queries.
3. **Aggregate:** the second Spark query reads the clean topic. Event-time windows last one minute and slide every ten seconds. A window finalizes when the watermark passes its end. Late events within 20 seconds can be included; older ones are dropped. Volatility is `(max price - min price) / average price * 100`. A range of 1.5% or more is marked as a spike. Tune `WATERMARK_DELAY`, `WINDOW_DURATION`, `WINDOW_SLIDE`, or `SPIKE_THRESHOLD_PCT` in `docker-compose.yml`.
4. **Serve:** finalized windows are upserted to `market_windows` in PostgreSQL. Its primary key makes retried Spark batches safe. Streamlit displays recent windows and spikes.

## Failure drills

These are manual exercises to try after startup.

- **Producer disconnect:** `docker compose stop producer`, then `docker compose start producer`. Spark retains its checkpoint; the producer reconnects with exponential backoff. Trades missed during the disconnect are not replayed by Binance.
- **Malformed event:** run `'not-json' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic market-ticks`. Spark records its Kafka topic, partition, offset, raw value, and parse error in `dead_letter_events`.
- **Duplicate:** in PowerShell, run `$event = '{"symbol":"BTCUSDT","trade_id":"manual-1","event_time":"' + [DateTime]::UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ") + '","price":90000}'; 1..2 | ForEach-Object { $event | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic market-ticks }`. The duplicate is suppressed inside the watermark horizon. Events older than the watermark are dropped by event-time processing.
- **Inspect SQL:** `docker compose exec postgres psql -U market -d market -c "SELECT * FROM market_windows ORDER BY window_end DESC LIMIT 10;"`; inspect bad messages with `SELECT * FROM dead_letter_events ORDER BY received_at DESC LIMIT 10;`.

## Data model

`market_windows` is a window-level fact table keyed by `(window_start, window_end, symbol)`. It stores count, average/min/max/latest price, range volatility, spike flag, and update time. `dead_letter_events` stores Kafka coordinates and raw malformed records, unique by topic/partition/offset so replayed batches do not duplicate them.

This small demo does not backfill Binance history, guarantee replay of trades missed during an upstream outage, or claim exchange-grade financial precision. A spike is a price range within one window, not a trading signal.

## Layout

```text
app/producer.py     Binance WebSocket → Kafka producer
app/stream_job.py   Spark parsing, dedupe, watermark, windows, PostgreSQL sink
app/dashboard.py    Streamlit dashboard
sql/init.sql        PostgreSQL tables and indexes
docker-compose.yml  Local Kafka, PostgreSQL, producer, Spark, and dashboard services
```
