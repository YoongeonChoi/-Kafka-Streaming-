import json
import os
import time
from datetime import datetime

import requests
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_ALERTS = os.environ.get("TOPIC_ALERTS", "alerts.v1")
GROUP_ID = os.environ.get("CONSUMER_GROUP_ID", "discord-dispatcher")

DISCORD_WEBHOOK_URL = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()

POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "1.0"))


def format_message(alert: dict) -> str:
    sev = alert.get("severity", "unknown")
    title = alert.get("title", "(no title)")
    rule = alert.get("rule", "")
    window_start = alert.get("window_start", "")
    window_end = alert.get("window_end", "")
    value = alert.get("value", "")
    alert_id = alert.get("alert_id", "")
    return (
        f"[{sev}] {title}\n"
        f"rule={rule} value={value}\n"
        f"window={window_start} ~ {window_end}\n"
        f"id={alert_id}"
    )


def post_discord(message: str) -> None:
    payload = {"content": message}

    if not DISCORD_WEBHOOK_URL:
        print(f"[dispatcher] (dryrun) {message}")
        return

    while True:
        resp = requests.post(DISCORD_WEBHOOK_URL, json=payload, timeout=10)
        if resp.status_code == 204 or resp.status_code == 200:
            return
        if resp.status_code == 429:
            # rate limited
            retry_after = 1.0
            try:
                data = resp.json()
                retry_after = float(data.get("retry_after", 1.0))
            except Exception:
                pass
            print(f"[dispatcher] rate limited, sleep {retry_after}s")
            time.sleep(retry_after)
            continue
        print(f"[dispatcher] webhook failed status={resp.status_code} body={resp.text[:200]}")
        return


def main() -> None:
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }

    consumer = Consumer(conf)
    consumer.subscribe([TOPIC_ALERTS])

    print(f"[dispatcher] bootstrap={KAFKA_BOOTSTRAP} topic={TOPIC_ALERTS} group={GROUP_ID}")
    if DISCORD_WEBHOOK_URL:
        print("[dispatcher] discord webhook enabled")
    else:
        print("[dispatcher] discord webhook NOT set -> dryrun (stdout)")

    while True:
        msg = consumer.poll(POLL_SECONDS)
        if msg is None:
            continue
        if msg.error():
            print(f"[dispatcher] consumer error: {msg.error()}")
            continue

        try:
            payload = msg.value().decode("utf-8") if msg.value() else ""
            alert = json.loads(payload)
        except Exception as e:
            print(f"[dispatcher] bad message: {e}")
            continue

        message = format_message(alert)
        post_discord(message)


if __name__ == "__main__":
    main()
