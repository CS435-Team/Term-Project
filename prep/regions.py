"""Geographic scopes, defined once and shared by the prep scripts and the Spark jobs.

ISMN has no country/state field, so station latitude/longitude is the only
handle. Standard library only, so it imports anywhere (no pandas, no ismn).

Boxes are (lat_min, lat_max, lon_min, lon_max) in degrees, inclusive.
A region may also have outlines (REGION_SHAPES): then a point must be inside
the box AND inside one of the outlines.

colorado       The state's legal borders are lines of latitude/longitude. The
               surveyed border wanders from them slightly, but the nearest
               station in the 2026-11-30 archive is 5.8 km from the box edge,
               so no station's membership depends on that.
four_corners   Colorado, New Mexico, Utah and Arizona. One box would also take
               in strips of Wyoming, Nebraska, Texas, Oklahoma, Nevada,
               California and Mexico, so each state has its own outline.
               Colorado, Utah and most of New Mexico are straight survey
               lines. Arizona's west side (the Colorado River) and its
               diagonal Mexican border are approximated with a few points,
               good to roughly 10 km.
conus          Lower 48. ROUGH: the box also catches southern Canada (10 RISMA
               stations in the 2026-11-30 archive). Exact only when combined
               with US-only networks (SNOTEL, USCRN, SCAN).
north_america  Rough by design.
"""
from __future__ import annotations

BBox = tuple[float, float, float, float]
Polygon = tuple[tuple[float, float], ...]      # (lat, lon) corners, in order

REGIONS: dict[str, BBox] = {
    "colorado":      (37.0, 41.0, -109.06, -102.04),
    "four_corners":  (31.33, 42.0, -114.82, -102.04),   # box around the outlines below
    "conus":         (24.5, 49.5, -125.0,  -66.5),
    "north_america": (5.0,  85.0, -170.0,  -50.0),
}

# State outlines as (lat, lon) corners. Straight survey lines unless noted.
STATE_OUTLINES: dict[str, Polygon] = {
    "colorado": (
        (37.0, -109.06), (41.0, -109.06), (41.0, -102.04), (37.0, -102.04),
    ),
    "utah": (      # a rectangle with the Wyoming corner cut out of the north-east
        (37.0, -114.05), (42.0, -114.05), (42.0, -111.05), (41.0, -111.05),
        (41.0, -109.04), (37.0, -109.04),
    ),
    "new_mexico": (   # the south side steps down twice: Texas, then the bootheel
        (37.0, -109.05), (37.0, -103.00), (32.0, -103.06), (32.0, -106.62),
        (31.78, -106.53), (31.78, -108.21), (31.33, -108.21), (31.33, -109.05),
    ),
    "arizona": (
        (37.0, -114.05), (37.0, -109.04), (31.33, -109.04), (31.33, -111.07),
        (32.49, -114.81),                      # diagonal Mexican border
        # Colorado River, south to north (approximate):
        (32.72, -114.72), (32.88, -114.47), (33.30, -114.68), (33.60, -114.53),
        (34.15, -114.29), (34.30, -114.14), (34.72, -114.49), (34.84, -114.60),
        (35.20, -114.57), (35.60, -114.66), (36.02, -114.74),
        (36.10, -114.05),                      # Lake Mead, back to the Nevada line
    ),
}

# Regions that are tested against outlines after their box.
REGION_SHAPES: dict[str, tuple[Polygon, ...]] = {
    "four_corners": tuple(STATE_OUTLINES[s] for s in
                          ("colorado", "new_mexico", "utah", "arizona")),
}

# Order to test regions in when labelling: most specific first.
REGION_ORDER: tuple[str, ...] = ("colorado", "four_corners", "conus", "north_america")
REGION_OTHER = "other"

# Which `region` labels make up each scope (the regions are nested).
REGION_INCLUDES: dict[str, tuple[str, ...]] = {
    "colorado":      ("colorado",),
    "four_corners":  ("colorado", "four_corners"),
    "conus":         ("colorado", "four_corners", "conus"),
    "north_america": ("colorado", "four_corners", "conus", "north_america"),
}

HEMISPHERES: tuple[str, ...] = ("north", "south")   # latitude >= 0 is north


def point_in_bbox(lat: float, lon: float, bbox: BBox) -> bool:
    """True if a single (lat, lon) point lies inside `bbox` (edges included)."""
    lat_min, lat_max, lon_min, lon_max = bbox
    return lat_min <= lat <= lat_max and lon_min <= lon <= lon_max


def point_in_polygon(lat: float, lon: float, polygon: Polygon) -> bool:
    """True if a point lies inside the outline `polygon`.

    Ray casting: draw a line from the point due east and count how many
    outline edges it crosses. Odd = inside, even = outside. O(corners).
    A point exactly on an edge may fall on either side; no station is that
    close to an outer border.
    """
    inside = False
    n = len(polygon)
    for i in range(n):
        lat1, lon1 = polygon[i]
        lat2, lon2 = polygon[(i + 1) % n]
        if (lat1 > lat) != (lat2 > lat):                       # edge spans this latitude
            lon_at_lat = lon1 + (lat - lat1) * (lon2 - lon1) / (lat2 - lat1)
            if lon < lon_at_lat:                               # crossing is to the east
                inside = not inside
    return inside


def state_of(lat: float, lon: float) -> str:
    """Which outlined state a point is in, or "" if none."""
    for state, outline in STATE_OUTLINES.items():
        if point_in_polygon(lat, lon, outline):
            return state
    return ""


def point_in_region(lat: float, lon: float, region: str) -> bool:
    """True if a point lies in `region` itself: its box, and its outlines if any."""
    if not point_in_bbox(lat, lon, REGIONS[region]):
        return False
    shapes = REGION_SHAPES.get(region)
    return shapes is None or any(point_in_polygon(lat, lon, s) for s in shapes)


def region_of(lat: float, lon: float) -> str:
    """Most specific region label for a point, or REGION_OTHER."""
    for name in REGION_ORDER:
        if point_in_region(lat, lon, name):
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
