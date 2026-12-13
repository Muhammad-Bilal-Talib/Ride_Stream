import argparse
import json
import math
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from kafka import KafkaProducer


DEFAULT_FILE = Path(__file__).with_name("nyc_2024-01.parquet")
DEFAULT_TOPIC = "ride-stream"
DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_RECORD_LIMIT = 500_000
DEFAULT_RECORDS_PER_SECOND = 1_000
REPORT_EVERY = 10_000
FLUSH_EVERY = 1_000


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream complete NYC TLC Parquet records to Kafka."
    )
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help="Comma-separated Kafka broker addresses.",
    )
    parser.add_argument("--records", type=int, default=DEFAULT_RECORD_LIMIT)
    parser.add_argument(
        "--rate",
        type=int,
        default=DEFAULT_RECORDS_PER_SECOND,
        help="Target record rate. Defaults to 1,000 records per second.",
    )
    return parser.parse_args()


def normalize_value(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def serialize_record(record: dict[str, Any]) -> bytes:
    normalized = {key: normalize_value(value) for key, value in record.items()}
    return json.dumps(normalized, allow_nan=False, separators=(",", ":")).encode(
        "utf-8"
    )


def send_records(args: argparse.Namespace) -> int:
    if not args.file.is_file():
        raise FileNotFoundError(f"Parquet input file does not exist: {args.file}")
    if args.records <= 0:
        raise ValueError("--records must be greater than zero.")
    if args.rate <= 0:
        raise ValueError("--rate must be greater than zero.")

    producer = KafkaProducer(
        bootstrap_servers=[
            server.strip() for server in args.bootstrap_servers.split(",")
        ],
        acks="all",
        value_serializer=serialize_record,
        batch_size=64 * 1024,
        linger_ms=5,
        max_request_size=5 * 1024 * 1024,
        compression_type="gzip",
    )

    sent = 0
    pending = []
    interval = 1.0 / args.rate
    next_record_at = time.monotonic()

    try:
        parquet_file = pq.ParquetFile(args.file)
        print(
            f"Streaming up to {args.records:,} records from {args.file} "
            f"to Kafka topic '{args.topic}' at a target of "
            f"{args.rate:,} records/second."
        )

        for batch in parquet_file.iter_batches(batch_size=FLUSH_EVERY):
            for record in batch.to_pylist():
                if sent >= args.records:
                    break

                pending.append(producer.send(args.topic, value=record))
                sent += 1

                next_record_at += interval
                while True:
                    wait_seconds = next_record_at - time.monotonic()
                    if wait_seconds <= 0:
                        break
                    time.sleep(min(wait_seconds, 0.001))

                if sent % REPORT_EVERY == 0:
                    print(f"Queued {sent:,} records...")

                if len(pending) >= FLUSH_EVERY:
                    producer.flush()
                    for future in pending:
                        future.get(timeout=60)
                    pending.clear()

            if sent >= args.records:
                break

        producer.flush()
        for future in pending:
            future.get(timeout=60)

        print(f"Successfully sent {sent:,} full records to '{args.topic}'.")
        return sent
    finally:
        producer.close(timeout=60)


if __name__ == "__main__":
    send_records(parse_args())
