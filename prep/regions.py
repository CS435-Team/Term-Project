"""Geographic scopes, defined once and shared by the prep scripts and the Spark jobs.

ISMN has no country/state field, so station latitude/longitude is the only
handle. Standard library only, so it imports anywhere (no pandas, no ismn).

Boxes are (lat_min, lat_max, lon_min, lon_max) in degrees, inclusive.

colorado       The state's legal borders are lines of latitude/longitude. The
               surveyed border wanders from them slightly, but the nearest
               station in the 2026-11-30 archive is 5.8 km from the box edge,
               so no station's membership depends on that.
conus          Lower 48. ROUGH: the box also catches southern Canada (10 RISMA
               stations in the 2026-11-30 archive). Exact only when combined
               with US-only networks (SNOTEL, USCRN, SCAN).
north_america  Rough by design.
"""
from __future__ import annotations

BBox = tuple[float, float, float, float]

REGIONS: dict[str, BBox] = {
    "colorado":      (37.0, 41.0, -109.06, -102.04),
    "conus":         (24.5, 49.5, -125.0,  -66.5),
    "north_america": (5.0,  85.0, -170.0,  -50.0),
}
# Order to test boxes in when labelling: most specific first.
REGION_ORDER: tuple[str, ...] = ("colorado", "conus", "north_america")
REGION_OTHER = "other"

# Which `region` labels make up each scope (the boxes are nested).
REGION_INCLUDES: dict[str, tuple[str, ...]] = {
    "colorado":      ("colorado",),
    "conus":         ("colorado", "conus"),
    "north_america": ("colorado", "conus", "north_america"),
}

HEMISPHERES: tuple[str, ...] = ("north", "south")   # latitude >= 0 is north


def point_in_bbox(lat: float, lon: float, bbox: BBox) -> bool:
    """True if a single (lat, lon) point lies inside `bbox` (edges included)."""
    lat_min, lat_max, lon_min, lon_max = bbox
    return lat_min <= lat <= lat_max and lon_min <= lon <= lon_max


def region_of(lat: float, lon: float) -> str:
    """Most specific region label for a point, or REGION_OTHER."""
    for name in REGION_ORDER:
        if point_in_bbox(lat, lon, REGIONS[name]):
            return name
    return REGION_OTHER


def hemisphere_of(lat: float) -> str:
    """"north" for latitude >= 0, otherwise "south"."""
    return "north" if lat >= 0 else "south"


def in_scope(lat: float, lon: float, region: str) -> bool:
    """True if a point belongs to the scope `region` (nested regions included).

    in_scope(lat, lon, "conus") is True for Colorado stations as well.
    """
    return region_of(lat, lon) in REGION_INCLUDES[region]
