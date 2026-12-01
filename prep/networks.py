"""Which ISMN networks we leave out, and why. Defined once, used by every stage.

Team decision, 2026-12-01. The bar for keeping a network was low ("keep
anything that might carry signal"); these four cannot feed a daily model.
Figures are measured on the North America subset of the 2026-11-30 archive
(time step from a sample of up to 40 soil moisture files per network).
See NOTES.md section 7 for the full comparison of all 17 networks.

Standard library only.
"""
from __future__ import annotations

# network -> reason it is excluded
EXCLUDED_NETWORKS: dict[str, str] = {
    "ICN": (
        "Soil moisture about every 15 days (neutron probe), so no daily "
        "series or 1/3/7-day lags; depth ranges, not point depths; ends 2010."
    ),
    "IOWA": (
        "Soil moisture about every 15 days; historical record 1972-1994 only; "
        "6 stations; depth ranges; no weather variables."
    ),
    "AWDN": (
        "No sensor above 0.10 m, so it cannot supply the 0.05 m target layer; "
        "soil moisture only (no weather); daily; ends 2010."
    ),
    "FLUXNET-AMERIFLUX": (
        "Soil moisture about every 13 days in the sampled files; only 3 of 8 "
        "stations have a layer near 0.05 m; mostly depth ranges; ends 2020."
    ),
}


def is_excluded(network: str) -> bool:
    """True if the network is on the exclusion list."""
    return network in EXCLUDED_NETWORKS
