"""M1+M3: Fetch SBB GTFS-RT feed and enrich delays with GTFS Static lookups.

Run from project root:
    python -m src.streaming.ingestion
"""
import os
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv
from google.transit import gtfs_realtime_pb2

from static_loader import StaticData, load_static

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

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


def iter_delays(feed: gtfs_realtime_pb2.FeedMessage):
    """Yield (trip_id, stop_id, delay_seconds) for every non-zero delay."""
    for entity in feed.entity:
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
                yield tu.trip.trip_id, stu.stop_id, delay


def print_summary(feed: gtfs_realtime_pb2.FeedMessage) -> None:
    print(f"Feed timestamp:  {feed.header.timestamp}")
    print(f"Total entities:  {len(feed.entity)}")


def print_enriched_delays(
    feed: gtfs_realtime_pb2.FeedMessage,
    static: StaticData,
    limit: int = 15,
) -> None:
    print(f"\nTop {limit} delays (rail, sorted by magnitude):")
    print(f"{'route':<8} {'station':<28} {'plat':<5} {'delay':>8}  transfer?")
    print("-" * 70)

    rows = []
    for trip_id, stop_id, delay in iter_delays(feed):
        trip = static.resolve_trip(trip_id)
        # Filter to rail (route_type 100-117 = rail/funicular variants, or 2 = classic rail)
        if trip is None or not (trip.route_type == 2 or 100 <= trip.route_type <= 117):
            continue
        stop = static.resolve_stop(stop_id)
        if stop is None:
            continue
        rows.append((trip.route_short_name or "?", stop.name, stop.platform, delay, stop.is_transfer_node))

    rows.sort(key=lambda r: abs(r[3]), reverse=True)
    for route, name, platform, delay, is_transfer in rows[:limit]:
        sign = "+" if delay > 0 else ""
        tag = "yes" if is_transfer else "no"
        print(f"{route:<8} {name[:27]:<28} {platform or '-':<5} {sign}{delay:>5}s  {tag}")

    print(f"\nTotal rail delays in this snapshot: {len(rows):,}")


if __name__ == "__main__":
    print("Loading GTFS Static (one-time, may take a few seconds)...")
    static = load_static()
    print(f"  {len(static.stops):,} stops, {len(static.trips):,} trips loaded\n")

    feed = fetch_feed()
    print_summary(feed)
    print_enriched_delays(feed, static)
