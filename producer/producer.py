import json
import os
import random
import string
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta

from confluent_kafka import Producer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_CLICK = os.environ.get("TOPIC_CLICKSTREAM", "clickstream.raw.v1")
TOPIC_ORDER = os.environ.get("TOPIC_ORDERS", "orders.raw.v1")

RATE = float(os.environ.get("PRODUCER_RATE", "200"))  # events/sec
DUP_RATE = float(os.environ.get("PRODUCER_DUP_RATE", "0.02"))
LATE_RATE = float(os.environ.get("PRODUCER_LATE_RATE", "0.05"))
INVALID_RATE = float(os.environ.get("PRODUCER_INVALID_RATE", "0.01"))

# Controls
LATE_SECONDS_MIN = int(os.environ.get("PRODUCER_LATE_SECONDS_MIN", "70"))
LATE_SECONDS_MAX = int(os.environ.get("PRODUCER_LATE_SECONDS_MAX", "240"))

USER_POOL = int(os.environ.get("PRODUCER_USERS", "500"))
SESSION_POOL = int(os.environ.get("PRODUCER_SESSIONS", "2000"))

# Memory of recent events for duplicates
RECENT_CACHE_SIZE = int(os.environ.get("PRODUCER_RECENT_CACHE", "5000"))

TS_FMT = "%Y-%m-%d %H:%M:%S.%f"


def ts_millis(dt: datetime) -> str:
    # ClickHouse-friendly: yyyy-MM-dd HH:mm:ss.SSS
    s = dt.strftime(TS_FMT)
    return s[:-3]  # trim to milliseconds


def rand_id(prefix: str, n: int = 12) -> str:
    return prefix + "_" + "".join(random.choices(string.ascii_lowercase + string.digits, k=n))


@dataclass
class Event:
    source: str
    event_type: str
    user_id: str
    session_id: str
    event_id: str
    event_time: datetime
    ingest_time: datetime
    attributes: dict

    def to_json(self) -> str:
        payload = {
            "schema_version": 1,
            "source": self.source,
            "event_id": self.event_id,
            "event_time": ts_millis(self.event_time),
            "ingest_time": ts_millis(self.ingest_time),
            "user_id": self.user_id,
            "session_id": self.session_id,
            "event_type": self.event_type,
            # IMPORTANT: store attributes as a JSON STRING for ClickHouse JSONEachRow stability
            "attributes": json.dumps(self.attributes, separators=(",", ":"), ensure_ascii=False),
        }
        return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def gen_click_event(now: datetime, recent_ids: deque[str]) -> Event:
    user_id = f"u_{random.randint(1, USER_POOL)}"
    session_id = f"s_{random.randint(1, SESSION_POOL)}"

    r = random.random()
    if r < 0.70:
        et = "page_view"
        attrs = {"path": f"/page/{random.randint(1, 200)}"}
    elif r < 0.90:
        et = "product_view"
        attrs = {"item_id": f"sku_{random.randint(1, 2000)}"}
    elif r < 0.98:
        et = "add_to_cart"
        attrs = {"item_id": f"sku_{random.randint(1, 2000)}", "qty": random.randint(1, 3)}
    else:
        et = "checkout_start"
        attrs = {"cart_items": random.randint(1, 5)}

    event_id = rand_id("evt")
    recent_ids.append(event_id)

    event_time = now
    if random.random() < LATE_RATE:
        event_time = now - timedelta(seconds=random.randint(LATE_SECONDS_MIN, LATE_SECONDS_MAX))

    return Event(
        source="clickstream",
        event_type=et,
        user_id=user_id,
        session_id=session_id,
        event_id=event_id,
        event_time=event_time,
        ingest_time=now,
        attributes=attrs,
    )


def gen_order_event(now: datetime, recent_ids: deque[str]) -> Event:
    user_id = f"u_{random.randint(1, USER_POOL)}"
    session_id = f"s_{random.randint(1, SESSION_POOL)}"

    # orders are rarer
    et = "order_created" if random.random() < 0.55 else "payment_succeeded"

    if et == "order_created":
        attrs = {
            "order_id": rand_id("ord"),
            "items": random.randint(1, 4),
        }
    else:
        amount = round(random.uniform(9_900, 149_000), 2)
        attrs = {
            "order_id": rand_id("ord"),
            "amount": amount,
            "currency": "KRW",
            "method": random.choice(["card", "bank", "kakao", "naver"]),
        }

    event_id = rand_id("evt")
    recent_ids.append(event_id)

    event_time = now
    if random.random() < LATE_RATE:
        event_time = now - timedelta(seconds=random.randint(LATE_SECONDS_MIN, LATE_SECONDS_MAX))

    return Event(
        source="orders",
        event_type=et,
        user_id=user_id,
        session_id=session_id,
        event_id=event_id,
        event_time=event_time,
        ingest_time=now,
        attributes=attrs,
    )


def maybe_make_duplicate(event_json: str, recent_payloads: deque[str]) -> str:
    if random.random() < DUP_RATE and len(recent_payloads) > 0:
        return random.choice(list(recent_payloads))
    return event_json


def maybe_make_invalid(event_json: str) -> str:
    if random.random() >= INVALID_RATE:
        return event_json

    # 50%: malformed JSON, 50%: missing required field or bad schema
    if random.random() < 0.5:
        return event_json[:-random.randint(1, 10)]  # truncate

    try:
        obj = json.loads(event_json)
    except Exception:
        return "{"  # malformed

    mode = random.choice(["missing_event_time", "missing_event_id", "bad_schema"])
    if mode == "missing_event_time":
        obj.pop("event_time", None)
    elif mode == "missing_event_id":
        obj.pop("event_id", None)
    else:
        obj["schema_version"] = 2

    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def main() -> None:
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 20,
        "batch.size": 262144,
        "compression.type": "lz4",
    }
    producer = Producer(conf)

    recent_ids: deque[str] = deque(maxlen=RECENT_CACHE_SIZE)
    recent_payloads: deque[str] = deque(maxlen=RECENT_CACHE_SIZE)

    print(f"[producer] bootstrap={KAFKA_BOOTSTRAP} rate={RATE}/s dup={DUP_RATE} late={LATE_RATE} invalid={INVALID_RATE}")

    interval = 1.0 / RATE if RATE > 0 else 0.0

    def delivery_report(err, msg):
        if err is not None:
            print(f"[producer] delivery failed: {err}")

    i = 0
    while True:
        now = datetime.now(timezone.utc)

        # clicks dominate; orders rarer
        if random.random() < 0.90:
            e = gen_click_event(now, recent_ids)
            topic = TOPIC_CLICK
        else:
            e = gen_order_event(now, recent_ids)
            topic = TOPIC_ORDER

        payload = e.to_json()
        recent_payloads.append(payload)

        payload = maybe_make_duplicate(payload, recent_payloads)
        payload = maybe_make_invalid(payload)

        key = e.event_id.encode("utf-8")
        producer.produce(topic=topic, key=key, value=payload.encode("utf-8"), callback=delivery_report)
        producer.poll(0)

        i += 1
        if i % int(max(RATE, 1) * 5) == 0:
            producer.flush(2)
            print(f"[producer] sent ~{i} events")

        if interval > 0:
            time.sleep(interval)


if __name__ == "__main__":
    main()
