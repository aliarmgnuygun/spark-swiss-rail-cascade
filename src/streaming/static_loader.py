"""M3: Load GTFS Static files (stops, transfers, routes, trips) into pandas
lookup dictionaries used to enrich streaming GTFS-RT events.

Run as a script to print a quick sanity summary:
    python -m src.streaming.static_loader
"""
from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parents[2]
STATIC_DIR = ROOT / "data" / "static"


@dataclass(frozen=True)
class StopInfo:
    name: str
    platform: str
    parent_station: str
    is_transfer_node: bool


@dataclass(frozen=True)
class TripInfo:
    route_id: str
    route_short_name: str
    route_type: int


@dataclass
class StaticData:
    stops: dict[str, StopInfo]
    trips: dict[str, TripInfo]

    def resolve_stop(self, stop_id: str) -> StopInfo | None:
        """Match GTFS-RT stop_id against stops.txt with fallback to base ID."""
        if stop_id in self.stops:
            return self.stops[stop_id]
        base = stop_id.split(":", 1)[0]
        return self.stops.get(base)

    def resolve_trip(self, trip_id: str) -> TripInfo | None:
        return self.trips.get(trip_id)


def _load_stops(transfer_stop_ids: set[str]) -> dict[str, StopInfo]:
    df = pd.read_csv(
        STATIC_DIR / "stops.txt",
        usecols=["stop_id", "stop_name", "platform_code", "parent_station"],
        dtype=str,
        keep_default_na=False,
    )
    stops: dict[str, StopInfo] = {}
    for row in df.itertuples(index=False):
        stops[row.stop_id] = StopInfo(
            name=row.stop_name,
            platform=row.platform_code,
            parent_station=row.parent_station,
            is_transfer_node=row.stop_id in transfer_stop_ids
            or row.parent_station in transfer_stop_ids,
        )
    return stops


def _load_transfer_stop_ids() -> set[str]:
    df = pd.read_csv(
        STATIC_DIR / "transfers.txt",
        usecols=["from_stop_id", "to_stop_id"],
        dtype=str,
        keep_default_na=False,
    )
    return set(df["from_stop_id"]).union(df["to_stop_id"])


def _load_trips() -> dict[str, TripInfo]:
    routes_df = pd.read_csv(
        STATIC_DIR / "routes.txt",
        usecols=["route_id", "route_short_name", "route_type"],
        dtype={"route_id": str, "route_short_name": str, "route_type": int},
        keep_default_na=False,
    )
    route_lookup = routes_df.set_index("route_id").to_dict(orient="index")

    trips_df = pd.read_csv(
        STATIC_DIR / "trips.txt",
        usecols=["trip_id", "route_id"],
        dtype=str,
        keep_default_na=False,
    )

    trips: dict[str, TripInfo] = {}
    for row in trips_df.itertuples(index=False):
        route = route_lookup.get(row.route_id)
        if route is None:
            continue
        trips[row.trip_id] = TripInfo(
            route_id=row.route_id,
            route_short_name=route["route_short_name"],
            route_type=route["route_type"],
        )
    return trips


def load_static() -> StaticData:
    transfer_ids = _load_transfer_stop_ids()
    stops = _load_stops(transfer_ids)
    trips = _load_trips()
    return StaticData(stops=stops, trips=trips)


if __name__ == "__main__":
    print("Loading GTFS Static files...")
    data = load_static()
    print(f"  stops loaded:           {len(data.stops):,}")
    print(f"  trips loaded:           {len(data.trips):,}")

    transfer_count = sum(1 for s in data.stops.values() if s.is_transfer_node)
    print(f"  stops as transfer node: {transfer_count:,}")

    # Spot-check the IDs we saw in M1 output
    print("\nSpot-checks (from M1 sample delays):")
    for sid in ["8775100", "8505400:0:2", "8500010:0:5", "8501026:0:2", "8503000"]:
        info = data.resolve_stop(sid)
        if info is None:
            print(f"  {sid:<22} -> NOT FOUND")
        else:
            tn = "transfer" if info.is_transfer_node else "regular"
            print(
                f"  {sid:<22} -> {info.name:<25} "
                f"platform={info.platform or '-':<3} ({tn})"
            )
