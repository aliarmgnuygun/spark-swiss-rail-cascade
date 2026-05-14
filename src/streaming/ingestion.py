"""M1: Fetch and parse the SBB GTFS-RT feed (one-shot, no streaming yet).

Run from project root:
    python -m src.streaming.ingestion
"""
import os
from pathlib import Path

import requests
from dotenv import load_dotenv
from google.transit import gtfs_realtime_pb2

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

API_KEY = os.environ["GTFS_RT_API_KEY"]
ENDPOINT = os.environ["GTFS_RT_ENDPOINT"]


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


def summarize(feed: gtfs_realtime_pb2.FeedMessage) -> None:
    header = feed.header
    print(f"Feed timestamp:       {header.timestamp}")
    print(f"GTFS-RT version:      {header.gtfs_realtime_version}")
    print(f"Incrementality:       {header.incrementality}")
    print(f"Total entities:       {len(feed.entity)}")

    trip_updates = sum(1 for e in feed.entity if e.HasField("trip_update"))
    vehicles = sum(1 for e in feed.entity if e.HasField("vehicle"))
    alerts = sum(1 for e in feed.entity if e.HasField("alert"))
    print(f"  trip_updates:       {trip_updates}")
    print(f"  vehicle_positions:  {vehicles}")
    print(f"  alerts:             {alerts}")

    print("\nFirst 5 non-zero delays:")
    shown = 0
    for entity in feed.entity:
        if shown >= 5:
            break
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        for stu in tu.stop_time_update:
            delay = None
            if stu.HasField("arrival") and stu.arrival.HasField("delay"):
                delay = stu.arrival.delay
            elif stu.HasField("departure") and stu.departure.HasField("delay"):
                delay = stu.departure.delay
            if delay:
                print(
                    f"  trip={tu.trip.trip_id:<20} "
                    f"stop={stu.stop_id:<10} "
                    f"delay={delay:+d}s"
                )
                shown += 1
                break


if __name__ == "__main__":
    feed = fetch_feed()
    summarize(feed)
