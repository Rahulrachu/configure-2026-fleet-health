"""Geo helpers: haversine distance, bearing, point-in-polygon, geofence loading."""
from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from pathlib import Path

EARTH_R_M = 6_371_000.0


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_R_M * math.asin(math.sqrt(a))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360


def point_in_polygon(lat: float, lon: float, polygon: list[list[float]]) -> bool:
    """Ray casting. polygon = [[lat, lon], ...] (closed or open ring)."""
    inside = False
    n = len(polygon)
    j = n - 1
    for i in range(n):
        yi, xi = polygon[i]
        yj, xj = polygon[j]
        if (yi > lat) != (yj > lat):
            x_cross = (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi
            if lon < x_cross:
                inside = not inside
        j = i
    return inside


@dataclass
class Geofence:
    id: str
    name: str
    kind: str  # restricted | depot | speed_zone | customer
    polygon: list[list[float]]
    speed_limit_kph: float | None = None
    severity: str = "info"
    meta: dict = field(default_factory=dict)

    def contains(self, lat: float, lon: float) -> bool:
        return point_in_polygon(lat, lon, self.polygon)

    def centroid(self) -> tuple[float, float]:
        pts = self.polygon
        return (sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts))


def load_geofences(path: str | Path) -> list[Geofence]:
    data = json.loads(Path(path).read_text())
    out = []
    for g in data["geofences"]:
        out.append(
            Geofence(
                id=g["id"],
                name=g["name"],
                kind=g["kind"],
                polygon=g["polygon"],
                speed_limit_kph=g.get("speed_limit_kph"),
                severity=g.get("severity", "info"),
                meta={k: v for k, v in g.items() if k not in {"id", "name", "kind", "polygon", "speed_limit_kph", "severity"}},
            )
        )
    return out
