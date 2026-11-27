import argparse
import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

TOPIC = "delivery-events"
WINDOW = timedelta(minutes=5)
LAG = timedelta(minutes=2)
TIME_ZONE = "Europe/Moscow"
COLLECTOR = {"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")}


@dataclass(frozen=True)
class Event:
    event_id: str
    order_id: str
    status: str
    event_time: datetime


def parse_event(payload):
    fields = json.loads(payload)
    event_time = datetime.fromisoformat(fields["event_time"])
    if event_time.utcoffset() is None:
        raise ValueError("event_time должен содержать часовой пояс")
    if fields["status"] not in {"in_transit", "delivered"}:
        raise ValueError("Неизвестный статус")
    if not all(isinstance(fields[key], str) and fields[key].strip() for key in ("event_id", "order_id")):
        raise ValueError("Пустой идентификатор")
    return Event(fields["event_id"], fields["order_id"], fields["status"], event_time)


def ensure_topic():
    admin = AdminClient(COLLECTOR)
    try:
        admin.create_topics([NewTopic(TOPIC, 1, 1)], request_timeout=10)[TOPIC].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    topic = admin.list_topics(TOPIC, timeout=10).topics[TOPIC]
    if topic.error or len(topic.partitions) != 1:
        raise RuntimeError("Для этого стенда нужна одна партиция Kafka")


def produce(path):
    payloads = [line for line in path.read_bytes().splitlines() if line.strip()]
    events = [parse_event(payload) for payload in payloads]
    if not events:
        raise ValueError("В файле нет событий")
    ensure_topic()
    producer = Producer({**COLLECTOR, "acks": "all", "enable.idempotence": True})
    errors = []

    def delivered(event_id, error, message):
        if error:
            errors.append(str(error))
        else:
            print(f"Kafka offset={message.offset()} event_id={event_id}")

    for event, payload in zip(events, payloads):
        producer.produce(TOPIC, key=event.order_id, value=payload, on_delivery=partial(delivered, event.event_id))
        producer.poll(0)
    unsent = producer.flush(20)
    if errors or unsent:
        raise RuntimeError(f"Не все сообщения подтверждены Kafka: {errors}; в очереди: {unsent}")


def store_event(db, event, offset):
    with db.transaction():
        max_event_time, = db.execute(
            "SELECT max_event_time FROM stream_progress WHERE stream = %s FOR UPDATE", (TOPIC,)
        ).fetchone()
        previous = db.execute(
            "SELECT order_id, status, event_time FROM events WHERE event_id = %s", (event.event_id,)
        ).fetchone()
        if previous:
            if previous != (event.order_id, event.status, event.event_time):
                raise ValueError(f"Повтор ID с другим содержимым: {event.event_id}")
            return "duplicate"

        local_time = event.event_time.astimezone(timezone.utc)
        window_start = local_time.replace(minute=local_time.minute // 5 * 5, second=0, microsecond=0)
        late = max_event_time is not None and window_start + WINDOW <= max_event_time - LAG
        db.execute(
            "INSERT INTO events (event_id, order_id, status, event_time, kafka_offset, late) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (event.event_id, event.order_id, event.status, event.event_time, offset, late),
        )
        db.execute(
            "UPDATE stream_progress SET max_event_time = GREATEST(max_event_time, %s) WHERE stream = %s",
            (event.event_time, TOPIC),
        )
        return "late" if late else "stored"


def consumer_for(group):
    return Consumer(
        {
            **COLLECTOR,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
        },
    )


def consume(db, group, limit, fail_after):
    ensure_topic()
    consumer = consumer_for(group)
    consumer.subscribe([TOPIC])
    count = 0
    try:
        deadline = time.monotonic() + 40
        while limit is None or count < limit:
            message = consumer.poll(1)
            if message is None:
                if limit is not None and time.monotonic() >= deadline:
                    raise TimeoutError(f"Получено {count} из {limit} событий")
                continue
            if message.error():
                raise KafkaException(message.error())

            event = parse_event(message.value())
            result = store_event(db, event, message.offset())
            print(f"DB offset={message.offset()} event_id={event.event_id} result={result}")
            if result != "duplicate" and event.event_id == fail_after:
                print("Тестовый сбой: транзакция PostgreSQL завершена, смещение Kafka не подтверждено.")
                return 75

            offsets = consumer.commit(message=message, asynchronous=False)
            for partition in offsets:
                if partition.error:
                    raise KafkaException(partition.error)
            print(f"ACK next_offset={offsets[0].offset}")
            count += 1
            deadline = time.monotonic() + 40
    finally:
        consumer.close()
    return 0


def position(group):
    consumer = consumer_for(group)
    try:
        saved = consumer.committed([TopicPartition(TOPIC, 0)], timeout=10)[0]
        if saved.error:
            raise KafkaException(saved.error)
        print(saved.offset)
    finally:
        consumer.close()


def report(db):
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        max_event_time, = db.execute("SELECT max_event_time FROM stream_progress WHERE stream = %s", (TOPIC,)).fetchone()
        watermark = max_event_time - LAG if max_event_time else None
        counts = db.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE late) FROM events").fetchone()
        windows = db.execute("SELECT window_start, on_time, late, total FROM delivery_windows ORDER BY window_start").fetchall()
        days = db.execute("SELECT report_day, deliveries FROM daily_deliveries ORDER BY report_day").fetchall()

    moscow = ZoneInfo(TIME_ZONE)
    summary = {
        "events": counts[0],
        "late_events": counts[1],
        "watermark_moscow": watermark.astimezone(moscow).isoformat(timespec="minutes") if watermark else None,
        "windows": [
            {
                "start": start.astimezone(moscow).isoformat(timespec="minutes"),
                "closed": watermark is not None and start + WINDOW <= watermark,
                "on_time": on_time,
                "late": late,
                "total": total,
            }
            for start, on_time, late, total in windows
        ],
        "days": {day.isoformat(): total for day, total in days},
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


def main():
    parser = argparse.ArgumentParser(description="Поток событий доставки")
    commands = parser.add_subparsers(dest="command", required=True)
    producer = commands.add_parser("produce", help="отправить сценарий в Kafka")
    producer.add_argument("path", nargs="?", type=Path, default=Path("data/demo.jsonl"))
    consumer = commands.add_parser("consume", help="запустить обработчик")
    consumer.add_argument("--group", default="delivery-dispatch")
    consumer.add_argument("--limit", type=int)
    consumer.add_argument("--fail-after-db-event", help="контрольная остановка перед подтверждением смещения")
    offsets = commands.add_parser("position", help="подтверждённое смещение группы")
    offsets.add_argument("--group", default="delivery-dispatch")
    commands.add_parser("report", help="пятиминутные окна и суточные итоги")
    args = parser.parse_args()

    if args.command == "produce":
        produce(args.path)
        return 0
    if args.command == "position":
        position(args.group)
        return 0
    if args.command == "consume" and args.limit is not None and args.limit < 1:
        parser.error("--limit должен быть больше нуля")

    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        if args.command == "consume":
            return consume(db, args.group, args.limit, args.fail_after_db_event)
        report(db)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KafkaException, OSError, ValueError, KeyError, RuntimeError, psycopg.Error) as error:
        sys.exit(f"Ошибка: {error}")
