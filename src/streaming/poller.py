"""M2: Continuously poll the SBB GTFS-RT feed and persist delay snapshots as
JSON Lines files (one file per feed timestamp). Skips writes when the upstream
feed has not refreshed.

Run from project root:
    python -m src.streaming.poller

Stop with Ctrl+C. Output goes to data/raw_feed/.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from google.transit import gtfs_realtime_pb2

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

API_KEY = os.environ["GTFS_RT_API_KEY"]
ENDPOINT = os.environ["GTFS_RT_ENDPOINT"]
POLL_INTERVAL = int(os.environ.get("POLLING_INTERVAL_SECONDS", "30"))

OUTPUT_DIR = ROOT / "data" / "raw_feed"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def fetch_feed() -> gtfs_realtime_pb2.FeedMessage:
    response = requests.get(
        ENDPOINT,
        headers={"Authorization": f"Bearer {API_KEY}"},
        timeout=30,
    )
    response.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)
    return feed


def extract_delays(feed: gtfs_realtime_pb2.FeedMessage) -> list[dict]:
    """Flatten the feed into one record per delayed stop_time_update."""
    feed_ts = feed.header.timestamp
    records: list[dict] = []
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        for stu in tu.stop_time_update:
            delay = None
            event = None
            if stu.HasField("arrival") and stu.arrival.HasField("delay"):
                delay = stu.arrival.delay
                event = "arrival"
            elif stu.HasField("departure") and stu.departure.HasField("delay"):
                delay = stu.departure.delay
                event = "departure"
            if delay:
                records.append({
                    "feed_timestamp": feed_ts,
                    "trip_id": tu.trip.trip_id,
                    "route_id": tu.trip.route_id,
                    "stop_id": stu.stop_id,
                    "stop_sequence": stu.stop_sequence,
                    "event_type": event,
                    "delay_seconds": delay,
                })
    return records


def write_snapshot(records: list[dict], feed_ts: int) -> Path:
    out_path = OUTPUT_DIR / f"snapshot_{feed_ts}.jsonl"
    with out_path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return out_path


def now_str() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def main() -> None:
    print(f"Polling every {POLL_INTERVAL}s. Output: {OUTPUT_DIR}")
    print("Press Ctrl+C to stop.\n")

    last_feed_ts: int | None = None
    polls = 0
    written = 0

    try:
        while True:
            tick = time.monotonic()
            try:
                feed = fetch_feed()
                feed_ts = feed.header.timestamp
                polls += 1

                if feed_ts == last_feed_ts:
                    print(f"{now_str()}  feed_ts={feed_ts}  unchanged, skipped")
                else:
                    records = extract_delays(feed)
                    path = write_snapshot(records, feed_ts)
                    written += 1
                    print(
                        f"{now_str()}  feed_ts={feed_ts}  "
                        f"entities={len(feed.entity):,}  "
                        f"delays={len(records):,}  "
                        f"-> {path.name}"
                    )
                    last_feed_ts = feed_ts

            except requests.RequestException as e:
                print(f"{now_str()}  ERROR: {e}")

            elapsed = time.monotonic() - tick
            time.sleep(max(0.0, POLL_INTERVAL - elapsed))

    except KeyboardInterrupt:
        print(f"\nStopped. polls={polls}  files_written={written}")


if __name__ == "__main__":
    main()
