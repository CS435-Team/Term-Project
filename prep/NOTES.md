# Pipeline notes

Working notes: what the data is, how we split it, what each function does.
Numbers are measured unless marked *estimate*. GB = 10^9 bytes.

## 1. Where things stand (2026-12-01)

| Step | Status |
|---|---|
| Download full ISMN archive (`ISMN_archive_20261130.zip`) | done |
| Extract full archive, verify against zip index | done, then deleted to save space (zip kept) |
| Split out Colorado and North America | done, verified |
| Drop four networks (ICN, IOWA, AWDN, FLUXNET-AMERIFLUX) | decided 2026-12-01, in code (`networks.py`); their folders are still inside `north_america/` on disk |
| Build sensor-file manifest with the `ismn` tool | not yet |
| Upload to HDFS | not yet |
| Spark parse to Parquet | not yet (skeleton only) |

Local layout, outside git:

```
../ismn-data/
├── ISMN_archive_20261130.zip     whole archive, only copy
├── colorado/                     <Network>/<Station>/*.stm + stations.csv
└── north_america/                same layout; contains Colorado too
```

## 2. The archive

| | |
|---|---|
| Zipped | 6.4 GB (6,397,946,234 bytes) |
| Extracted | 49.5 GB (49,491,092,001 bytes) |
| Files | 40,872 (37,533 `.stm` + per-station csv + 7 readme/flag files) |
| Networks | 91 |
| Stations | 3,332 |

- Extraction check: file count and byte total matched the zip index exactly.
- Layout: `<Network>/<Station>/<file>.stm`, one file per sensor (one variable, one depth).
- File sizes (SNOTEL + USCRN): median about 1 MB, largest 6.6 MB, 88 under 200 bytes.

`.stm` files per variable, whole archive:

| Code | Variable | Files |
|---|---|---|
| `sm` | soil moisture | 19,003 |
| `ts` | soil temperature | 14,762 |
| `ta` | air temperature | 1,565 |
| `p` | precipitation | 882 |
| `sd` | snow depth | 627 |
| `sweq` | snow water equivalent | 492 |
| `tsf` | surface temperature | 129 |
| `su` | soil suction | 73 |

### File format

```
SNOTEL SNOTEL Berthoud_Summit 39.80364 -105.77786 3444.0 0.0508 0.0508 'Stevens-Hydraprobe-Digital'
2024/03/13 08:00 0.037 D02,D03 V
```

- Line 1, header: CSE, network, station, latitude, longitude, elevation, depth from, depth to, sensor.
- Other lines: date, time (UTC), value, ISMN quality flag(s), provider flag.
- Filename: `CSE_Network_Station_var_depthfrom_depthto_sensor_redundancy_replacement_start_end.stm`.
- Start date in filenames is nominal (`19500101`); real data starts later (sections 6 and 7).

## 3. How we split by region

Method, in one line: **read each station's latitude/longitude from a file header, test it against a lat/lon box, copy the whole station folder if it is inside.**

- ISMN has no country or state field, so position is the only handle.
- A station is in or out as a whole. All its networks' files, variables, depths and years come along.
- Nothing is trimmed at this stage. Network, depth and year scoping happen later (section 9).
- Boxes are inclusive at the edges.
- Regions are nested: Colorado is inside the lower 48, which is inside North America.

| Region | Latitude | Longitude | Accuracy |
|---|---|---|---|
| `colorado` | 37.0 to 41.0 | -109.06 to -102.04 | good: nearest station is 5.8 km from the box edge |
| `four_corners` (CO, NM, UT, AZ) | state outlines, inside 31.33 to 42.0 | inside -114.82 to -102.04 | good: straight survey lines except Arizona's river and Mexican borders, drawn to about 10 km |
| `conus` (lower 48) | 24.5 to 49.5 | -125.0 to -66.5 | rough: also catches 10 Canadian RISMA stations |
| `north_america` | 5.0 to 85.0 | -170.0 to -50.0 | rough by design; all stations are in US or Canadian networks |
| hemisphere | latitude >= 0 is north | | exact |

- Colorado: the state's legal borders are latitude/longitude lines. The surveyed border wanders slightly, but no station is close enough for that to change its membership.
- Lower 48: exact only when combined with US-only networks (SNOTEL, USCRN, SCAN).

### Four Corners states (added 2026-12-01)

Colorado, New Mexico, Utah and Arizona as one dataset, cut from the North America folder.

- Why not one box: a box around the four states also takes in strips of Wyoming, Nebraska, Texas, Oklahoma, Nevada, California and Mexico. On our data that is 29 extra stations (0.89 GB), 15 of them SNOTEL.
- Method: one outline per state (`STATE_OUTLINES` in `prep/regions.py`), point-in-outline test by ray casting (`point_in_polygon`): count how many outline edges lie due east of the station; odd means inside.
- Colorado, Utah and most of New Mexico are straight lines. Arizona's west side follows the Colorado River and is drawn with 11 points.
- Border check: 20 stations lie within 12 km of the outer border. All are next to straight survey lines except two GPS stations on the California bank of the Colorado River, which are correctly left out.
- Nesting: `colorado` is inside `four_corners`, which is inside `conus`.

| State | Stations | `.stm` files | Size | Main networks |
|---|---|---|---|---|
| Utah | 190 | 4,121 | 7.26 GB | SNOTEL 139, SCAN 33, PBO_H2O 14 |
| Colorado | 91 | 2,123 | 2.50 GB | SNOTEL 52, SOILSCAPE 9, iRON 7 |
| Arizona | 66 | 542 | 0.65 GB | SOILSCAPE 34, COSMOS 12, SNOTEL 11 |
| New Mexico | 55 | 917 | 1.09 GB | SNOTEL 17, SOILSCAPE 13, PBO_H2O 9, SCAN 8 |
| **Four Corners** | **402** | **7,703** | **11.49 GB** | SNOTEL 219, SOILSCAPE 56, SCAN 44, PBO_H2O 32, COSMOS 23, USCRN 14 |

- Ten networks in all (also iRON 7, CW3E 5, ARM 1, USDA-ARS 1). The four dropped networks have no stations here.
- Utah is 63% of the bytes and SNOTEL is 73% (8.37 GB), so this dataset is mostly mountain snow sites.
- Precipitation: only USCRN (14 stations) and SCAN (44) measure it here.
- `conus` and the hemispheres are labels, not separate folders.

## 4. What the code does

`prep/regions.py` (working, standard library only)

| Function | What it does |
|---|---|
| `point_in_bbox(lat, lon, bbox)` | Is one point inside a box? |
| `region_of(lat, lon)` | Most specific region label: `colorado`, `conus`, `north_america` or `other`. |
| `hemisphere_of(lat)` | `north` or `south`. |
| `in_scope(lat, lon, region)` | Is the point in a region, nested regions included? (A Colorado point is in `conus`.) |

`prep/subset_region.py` (working, standard library only)

| Function | What it does |
|---|---|
| `read_station(dir)` | Opens one `.stm` in a station folder, reads latitude, longitude, elevation from the header; counts the station's files and bytes. |
| `scan_stations(data_dir)` | Runs `read_station` on every `<Network>/<Station>` folder. |
| `select_region(stations, region)` | Keeps the stations inside the region. |
| `print_summary(selected, region)` | Prints totals and a per-network table. |
| `copy_stations(selected, ...)` | Copies each selected station folder, keeping the layout. |
| `copy_top_level_files(...)` | Copies ISMN's readme, flag descriptions and citation files. |
| `write_station_table(...)` | Writes `stations.csv`: one row per station with position, hemisphere, file count, bytes. |

`prep/networks.py` (working, standard library only)

| Name | What it does |
|---|---|
| `EXCLUDED_NETWORKS` | The four dropped networks, each with its reason. |
| `is_excluded(network)` | Is this network on the list? |

Added to `subset_region.py` on 2026-12-01:

| Function | What it does |
|---|---|
| `drop_excluded_networks(stations)` | Splits stations into kept and dropped using the exclusion list. |
| `print_excluded(dropped)` | Prints what was left out and why. |
| `prune_in_place(...)` | `--in-place` mode: trims an existing subset folder to the current rules without copying. Deletes station folders that no longer belong (asks first), removes emptied network folders, rewrites `stations.csv`. |

Launchers (gitignored, machine-specific): `local/subset_colorado.sh`, `local/subset_north_america.sh`.

Still skeletons (bodies are `TODO`): `prep/build_manifest.py`, `prep/extract_archive.py`, and the four Spark jobs in `jobs/`.

## 5. The two subsets

Both matched the numbers predicted before the copy.

| Subset | Stations | Networks | `.stm` files | Size | Rows (*estimate*) |
|---|---|---|---|---|---|
| Colorado | 91 | 9 | 2,123 | 2.50 GB | 90 million |
| North America | 1,530 | 17 | 26,346 | 39.86 GB | 1.4 billion |
| Lower 48 (label inside North America) | 1,410 | 16 | 23,505 | 35.69 GB | 1.3 billion |

- Row estimates assume about 28 bytes per row (from the old sample). Replace with Spark counts.
- Lower 48 includes the 10 Canadian RISMA stations (box artifact).

Colorado by network:

| Network | Stations | Files | GB |
|---|---|---|---|
| SNOTEL | 52 | 1,761 | 1.92 |
| SOILSCAPE | 9 | 81 | 0.05 |
| iRON | 7 | 44 | 0.09 |
| PBO_H2O | 6 | 24 | 0.00 |
| USCRN | 6 | 72 | 0.27 |
| CW3E | 5 | 70 | 0.04 |
| COSMOS | 3 | 3 | 0.01 |
| SCAN | 2 | 62 | 0.11 |
| ARM | 1 | 6 | 0.00 |
| **Total** | **91** | **2,123** | **2.50** |

North America by network:

| Network | Stations | Files | GB |
|---|---|---|---|
| SNOTEL | 509 | 11,055 | 17.29 |
| SCAN | 222 | 8,414 | 10.13 |
| SOILSCAPE | 203 | 843 | 0.40 |
| PBO_H2O | 149 | 329 | 0.02 |
| USCRN | 131 | 1,552 | 5.00 |
| COSMOS | 76 | 78 | 0.08 |
| AWDN | 50 | 232 | 0.01 |
| TxSON | 40 | 80 | 0.14 |
| ARM | 36 | 1,558 | 3.72 |
| RISMA | 34 | 1,195 | 1.85 |
| CW3E | 24 | 348 | 0.38 |
| ICN | 19 | 221 | 0.04 |
| BNZ-LTER | 12 | 174 | 0.53 |
| FLUXNET-AMERIFLUX | 8 | 135 | 0.13 |
| iRON | 7 | 44 | 0.09 |
| IOWA | 6 | 72 | 0.00 |
| USDA-ARS | 4 | 16 | 0.03 |
| **Total** | **1,530** | **26,346** | **39.86** |

Network subsets:

| Scope | Networks | Stations | Files | GB |
|---|---|---|---|---|
| Colorado | SNOTEL + USCRN | 58 | 1,833 | 2.19 |
| Colorado | SNOTEL + USCRN + SCAN | 60 | 1,895 | 2.30 |
| Lower 48 | SNOTEL + USCRN | 596 | 11,582 | 20.92 |
| North America | SNOTEL + USCRN | 640 | 12,607 | 22.29 |
| North America | SNOTEL + USCRN + SCAN | 862 | 21,021 | 32.42 |

## 6. Network guide (North America subset)

What each network is and what it gives us. Stations, years, variables and depths are measured from the files. The "what it is" column is from general knowledge of these networks, so check it against the ISMN network pages before quoting it.

Variable codes: sm soil moisture, ts soil temperature, ta air temperature, p precipitation, sd snow depth, sweq snow water equivalent, tsf surface temperature. A number in brackets is how many stations have that variable when it is not all of them.

**Core candidates: buried probes at standard depths, full weather, still running**

| Network | What it is | Stations | Years | Variables | Soil moisture depths (m) | Main sensor |
|---|---|---|---|---|---|---|
| SNOTEL | USDA NRCS snow telemetry; mountain snowpack sites, western US and Alaska (median elevation 2,429 m) | 509 | 1996-2026 | sm, ts, ta, sd, sweq (489); **no p** | 15 depths, mainly 0.05, 0.10, 0.20, 0.51, 1.02 | Stevens Hydraprobe |
| SCAN | USDA NRCS soil climate network; farm and rangeland sites across the US incl. Alaska, Hawaii, Puerto Rico (median 400 m) | 222 | 1996-2026 | sm, ts, ta (221), p (221), sd (24) | 17 depths, mostly 0.05, 0.10, 0.20, 0.51, 1.02 | Stevens Hydraprobe |
| USCRN | NOAA climate reference network; reference-quality stations across the US (median 359 m) | 131 | 2000-2026 | sm, ts, ta, p, tsf (117) | 0.05, 0.10, 0.20, 0.50, 1.00 | Stevens Hydraprobe |

**Usable with care: probes and weather, but regional or irregular**

| Network | What it is | Stations | Years | Variables | Soil moisture depths (m) | Main sensor |
|---|---|---|---|---|---|---|
| ARM | US DOE atmospheric research sites, southern Great Plains | 36 | 1993-2026 | sm, ts, p (34), ta (26) | 15 depths, 0.03 to 1.75 | Campbell 229, Stevens Hydraprobe |
| RISMA | Canadian agricultural monitoring; farm fields in Ontario, Manitoba, Saskatchewan | 34 | 2013-2026 | sm, ts, ta (23), p (13) | 9 depths, 0.0 to 1.5 (some depth ranges) | Stevens Hydraprobe |
| CW3E | Scripps western weather and water centre; California watersheds | 24 | 2017-2026 | sm, ts, ta, p | 0.05, 0.10, 0.15, 0.20, 0.50, 1.00 | Stevens Hydraprobe, Campbell CS616 |
| iRON | Roaring Fork observation network; Colorado mountain valley (1,890-2,752 m) | 7 | 2012-2025 | sm, ts, ta, p (6) | 0.05, 0.20, 0.50 | Meter 10HS / EC5 |
| BNZ-LTER | Bonanza Creek ecological research site; interior Alaska | 12 | 1988-2013 | sm, ta, p, ts (10), tsf (10), sd (3) | 0.05, 0.10, 0.20, 0.50 | Campbell CS615 |
| FLUXNET-AMERIFLUX | Flux tower sites; California Central Valley | 8 | 2000-2020 | sm, ts, ta, p (7) | 9 depths, mostly depth ranges | Moisture Point, ThetaProbe |

**Soil moisture with little or no weather**

| Network | What it is | Stations | Years | Variables | Soil moisture depths (m) | Main sensor |
|---|---|---|---|---|---|---|
| SOILSCAPE | Wireless sensor clusters built for satellite validation; several US sites | 203 | 2011-2026 | sm, ts (39), ta (38) | 30 irregular depths, 0.04 to 0.90 | Meter EC5 / Teros 12 |
| TxSON | Texas soil observation network; one dense cluster near Fredericksburg | 40 | 2014-2022 | sm, ts | 0.05 | Campbell CS655 |
| AWDN | High Plains automated weather network; Nebraska | 50 | 1997-2010 | sm | 0.10, 0.25, 0.50, 1.00 | ThetaProbe |
| USDA-ARS | USDA research watersheds; watershed averages | 4 | 2002-2009 | sm, ts | 0.0 (averaged) | Stevens Hydraprobe |

**Different measurement method: not comparable with buried probes**

| Network | What it is | Stations | Years | Variables | Soil moisture depths (m) | Main sensor |
|---|---|---|---|---|---|---|
| PBO_H2O | Soil moisture and snow depth derived from GPS signal reflections | 149 | 2004-2017 | sm, sd (80), ta (50), p (50) | surface layer only | GPS |
| COSMOS | Cosmic-ray neutron probes; one area-average value over a wide footprint | 76 | 2008-2020 | sm | surface layer only | Hydroinnova CRS-1000B |
| ICN | Illinois climate network; neutron probe readings | 19 | 1983-2010 | sm, ts (1), p (1) | 11 depth ranges, 0.0 to 1.9 | Troxler neutron probe |
| IOWA | Historical Iowa field measurements | 6 | 1972-1994 | sm | 12 depth ranges, 0.0 to 2.29 | not specified |

Takeaways:

- SNOTEL, SCAN and USCRN share the same probe type and near-identical depths, and all three run to 2026. They are 862 of the 1,530 stations and 32.4 of the 39.9 GB.
- Precipitation next to soil moisture: SCAN (221) and USCRN (131) carry almost all of it.
- SNOTEL is the mountain network (median elevation 2,429 m); SCAN and USCRN sit low (about 400 m).
- Nine networks have no data after 2022 (IOWA 1994, USDA-ARS 2009, AWDN 2010, ICN 2010, BNZ-LTER 2013, PBO_H2O 2017, COSMOS 2020, FLUXNET-AMERIFLUX 2020, TxSON 2022), so a recent year window drops or shortens them anyway.

### Networks we dropped (2026-12-01)

Rule: keep every network that might carry signal, even a small one. Drop only what cannot feed a daily soil moisture model. A daily model with 1, 3 and 7-day lags needs at least daily readings and a layer near 0.05 m.

How we checked: time step and share of good (`G`) flags from a sample of up to 40 soil moisture files per network; the 0.05 m layer from every file name.

| Network | Stations | Files | GB | Years | Time step | Layer near 0.05 m | Why dropped |
|---|---|---|---|---|---|---|---|
| ICN | 19 | 221 | 0.04 | 1983-2010 | about 15 days | 0-0.10 m range | Too sparse in time for daily lags; neutron probe depth ranges; ended 2010 |
| IOWA | 6 | 72 | 0.00 | 1972-1994 | about 15 days | 0-0.08 m range | Too sparse in time; historical only; no weather |
| AWDN | 50 | 232 | 0.01 | 1997-2010 | daily | none (shallowest 0.10 m) | Cannot supply the 0.05 m target; moisture only; ended 2010 |
| FLUXNET-AMERIFLUX | 8 | 135 | 0.13 | 2000-2020 | about 13 days (sampled) | 3 of 8 stations | Too sparse in the sampled files; mostly depth ranges; ended 2020 |
| **Total dropped** | **83** | **660** | **0.18** | | | | |

- Space was not the reason: the four are 0.18 GB together.
- None of the four has stations in Colorado, so the Colorado subset is unchanged.
- FLUXNET-AMERIFLUX was the borderline one: its time step came from a sample, and some files may be finer.
- Where it lives: `prep/networks.py` holds the list and reasons. `subset_region.py` skips them by default and prints what it left out; `--keep-excluded` brings them back.

Kept, 13 networks, for comparison:

| Network | Time step | Stations with a layer near 0.05 m | Good flags (sampled) | Note |
|---|---|---|---|---|
| SNOTEL | hourly | 473 of 509 | 54% | |
| SCAN | hourly | 220 of 222 | 74% | |
| USCRN | hourly | 131 of 131 | 83% | |
| SOILSCAPE | hourly | 162 of 203 | 95% | little weather |
| TxSON | hourly | 40 of 40 | 98% | no weather |
| ARM | hourly | 34 of 36 | 68% | |
| RISMA | hourly | 34 of 34 | 54% | |
| CW3E | hourly | 24 of 24 | 80% | |
| BNZ-LTER | hourly | 11 of 12 | 29% | ended 2013 |
| iRON | hourly | 7 of 7 | 49% | |
| USDA-ARS | hourly | 4 of 4 | 88% | watershed averages; ended 2009 |
| COSMOS | hourly | 75 of 76 | 62% | cosmic-ray area average, 0 to about 0.2 m |
| PBO_H2O | daily | 149 of 149 | 94% | from GPS reflections, 0-0.05 m |

- Low good-flag shares at SNOTEL, iRON and BNZ-LTER are probably frozen-soil flags at cold sites. To confirm.
- COSMOS, PBO_H2O and USDA-ARS measure differently from buried probes. Kept, but record the method so results can be split by it.

Subset sizes after the drop:

| Subset | Stations | Networks | `.stm` files | Size |
|---|---|---|---|---|
| Colorado | 91 | 9 | 2,123 | 2.50 GB |
| Lower 48 (label) | 1,327 | 12 | 22,845 | 35.51 GB |
| North America | 1,447 | 13 | 25,686 | 39.68 GB |

### Size by year window (North America, 13 kept networks)

*Estimates*: each file's bytes are spread evenly over its first-to-last year. Rows assume about 28 bytes per row. Stations = stations with any data in the window.

| Window | Years | Size | Share | SNOTEL + SCAN + USCRN | Stations | Rows | HDFS at 3x |
|---|---|---|---|---|---|---|---|
| 1988-2026 (all) | 39 | 39.7 GB | 100% | 32.4 GB | 1,447 | 1.42 billion | 119 GB |
| 2000-2026 | 27 | 38.8 GB | 98% | 32.2 GB | 1,447 | 1.39 billion | 116 GB |
| 2005-2026 | 22 | 36.5 GB | 92% | 30.8 GB | 1,445 | 1.30 billion | 110 GB |
| 2010-2026 | 17 | 31.5 GB | 79% | 26.7 GB | 1,433 | 1.13 billion | 95 GB |
| 2015-2026 | 12 | 23.8 GB | 60% | 19.9 GB | 1,377 | 850 million | 72 GB |
| 2018-2026 | 9 | 17.9 GB | 45% | 15.1 GB | 1,062 | 640 million | 54 GB |
| 2020-2026 | 7 | 14.1 GB | 35% | 11.9 GB | 1,042 | 500 million | 42 GB |
| 2022-2026 | 5 | 10.2 GB | 26% | 8.7 GB | 1,002 | 365 million | 31 GB |
| 2024-2026 | 3 | 6.2 GB | 16% | 5.3 GB | 954 | 220 million | 19 GB |
| 2026 only | 1 | 2.1 GB | 5% | 1.8 GB | 921 | 73 million | 6 GB |

- About 2 GB per year since 2015; under 1 GB per year before 2007.
- Active stations peak around 2015 (about 1,190), then fall to about 920 from 2018 as PBO_H2O and others end.
- A year window trims rows inside files, so it shrinks the Parquet, not the raw upload: raw `.stm` files hold a sensor's whole history.

## 7. What the stations measure

Sensor files per variable, the two proposal networks (whole networks):

| Variable | SNOTEL | USCRN |
|---|---|---|
| Soil moisture | 5,569 | 586 |
| Soil temperature | 3,979 | 587 |
| Air temperature | 509 | 131 |
| Precipitation | none | 131 |
| Snow depth | 509 | none |
| Snow water equivalent | 489 | none |
| Surface temperature | none | 117 |

Stations measuring each variable, lower 48:

| Variable | All 16 networks | SNOTEL + USCRN |
|---|---|---|
| Soil moisture | 1,410 | 596 |
| Soil temperature | 961 | 596 |
| Air temperature | 947 | 596 |
| Precipitation | 444 | 130 |
| Snow depth | 562 | 466 |
| Snow water equivalent | 459 | 457 |
| Surface temperature | 116 | 116 |

- SNOTEL has no precipitation. With only SNOTEL + USCRN, precipitation features exist at 130 stations.
- SCAN has soil moisture, soil temperature, air temperature and precipitation at all 196 of its lower-48 stations. Adding it gives 326 stations with precipitation.
- Networks with moisture and little else: SOILSCAPE, COSMOS, PBO_H2O, AWDN, TxSON, IOWA.

Time coverage, lower 48 (GB spread evenly over each file's start-to-end years, so *approximate*; station counts are exact):

| Period | SNOTEL | USCRN | SCAN |
|---|---|---|---|
| Before 1996 | none | none | none |
| 1996-1999 | 0.02 GB, 10 st | none | 0.16 GB, 35 st |
| 2000-2004 | 0.72 GB, 189 st | 0.09 GB, 68 st | 0.59 GB, 76 st |
| 2005-2009 | 2.32 GB, 281 st | 0.38 GB, 113 st | 1.17 GB, 124 st |
| 2010-2014 | 3.26 GB, 401 st | 1.27 GB, 114 st | 1.81 GB, 180 st |
| 2015-2019 | 3.75 GB, 425 st | 1.33 GB, 115 st | 2.35 GB, 188 st |
| 2020-2022 | 2.42 GB, 439 st | 0.79 GB, 114 st | 1.35 GB, 191 st |
| 2023-2026 | 3.45 GB, 466 st | 1.11 GB, 129 st | 1.94 GB, 194 st |

- Thin before 2005, steady from 2010.
- 2010-2026 holds about 82% of the three networks' data.

Soil moisture depths (m), lower 48:

| Network | Depths |
|---|---|
| USCRN | 0.05, 0.10, 0.20, 0.50, 1.00 |
| SCAN | 0.05, 0.10, 0.15, 0.20, 0.30, 0.38, 0.51, 1.02 |
| SNOTEL | 0.0, 0.05, 0.10, 0.20, 0.30, 0.36, 0.40, 0.46, 0.51, 0.61, 0.69, 0.81, 0.99, 1.02 |

- SNOTEL sensors sit at inch depths (0.0508 m); USCRN at 0.05 m. Align with a nominal layer, not exact equality.

## 8. Quirks found

- Tiny files: 473 `.stm` files in North America are under 400 bytes (header plus 1 to 12 data rows); 91 have a single data row. None are header-only. (An earlier note said "88 header-only files"; that was wrong, they each have at least one row.)
- Station name differs between header (`Berthoud_Summit`) and folder/filename (`BerthoudSummit`).
- `#` in station folder names (`Lakefork#1`, `Nunn#1`, `Culebra#2`): special in URIs, test on HDFS and in Spark.
- Several sensors can share a station and depth (sensor replaced or duplicated); the sensor name is part of the key.
- Air temperature sits at depth -2.0 (2 m above ground).
- Quality flag field can hold several codes joined by commas (`D01,D02,D03`).
- Old committed sample (Colorado, 2022-2026, soil moisture only): 2,307,207 rows, 1,121,343 flagged `G` only (49%).

## 9. Scoping still to come

| Scope | Where | How |
|---|---|---|
| Networks | manifest | keep listed networks |
| Depth | manifest | nominal layers; soil variables only, so air temperature, precipitation and snow are never dropped |
| Years | manifest (coarse) + Spark rows | file time range overlap, then row filter on timestamp |
| Lower 48, hemisphere | manifest label | `region`, `hemisphere` columns |

Proposed HDFS layout (not final):

```
/user/<you>/ismn/<colorado | north_america>/
├── raw/<Network>/<Station>/*.stm
├── manifest/manifest.csv
├── hourly/variable=…/year=…/      Parquet
├── daily/
└── rejects/
```

## 10. Open decisions

- Decided 2026-12-01: drop ICN, IOWA, AWDN, FLUXNET-AMERIFLUX; keep the other 13 networks (section 6).
- Whether the core model uses all 13 networks or SNOTEL + USCRN + SCAN, with the rest as extra signal.
- Year window.
- Which depth layers.
- HDFS layout and how much raw to upload.

## 11. Features and lags (issue #6, 2026-12-03)

Code: `jobs/build_features.py`, `add_lags` and `add_indicators`. Written, compiles, **not run yet** (no daily table until #5).
Experiment grid and notation: `doc/design.md`, "Lag experiments".
Row counts below are Four Corners, replayed from `report/data/cluster/four_corners/station_good_runs.csv`. They are upper bounds: a good day there is 20+ good hours of 5 cm soil moisture, before the frozen filter.
- Actual, from Connor's #5 run summary (2026-12-03): 359,351 soil moisture station-days (audit: 362,061, so 0.7% lower). Scale the tables below by about 0.993.
- `daily_wide/` has 805,107 rows; about 45% carry `sm_mean`. The rest are weather-only days, dropped after the lags are built and counted as `dropped_no_target_rows`.
- 231 of 233 stations have moisture (217 SNOTEL, 14 USCRN). BlackMesa and LynxPass have none at 5 cm, so the usable split is 161/35/35.

### Decisions

| Item | Choice | Status |
|---|---|---|
| Lag meaning | calendar days back, one day's value; null if that day is missing | decided |
| Lags built | 1, 3, 7 for soil moisture, soil temp, air temp; lag 1 only for snow depth and SWE | snow is my choice, not in the issue |
| Rain | totals over 1, 3, 7 days ending the day before the forecast; null unless every day is present | decided |
| Lag 1 of soil moisture | required, never filled | decided |
| Lags 3 and 7 of soil moisture | both kept: exact (`_lag<k>`) and filled (`_lag<k>_fill` + `_lag<k>_age`) | decided: run both |
| Fill reach | 3 extra days back for both lags (`FILL_REACH`) | decided |
| `strict_ok` | exact lags 1, 3, 7 all present | decided |
| Missing rain or snow | fill 0 plus `has_precip` / `has_snow`, per row | decided; per-row rule is my choice |
| Soil temp and air temp lags | left nullable | open: require or fill, after seeing null rates |
| `fill_ok` | filled lags 3 and 7 both present | decided |
| Soil texture layer | 0 to 0.3 m (`SOIL_LAYER_M`) | my choice: the layer holding the 5 cm target |
| Climate class version | Köppen-Geiger 2017 (`CLIMATE_SOURCE`) | my choice: newer, finer grid |
| Land cover year | ESA CCI 2010 (`LANDCOVER_SOURCE`) | my choice: closest to the data window |
| Station table | read from the ingest folder: `station_locations/` + `station_metadata/` | my choice: no csv with soil texture exists |
| Frozen days | removed hourly in #5; the daily filter and `--keep-frozen` were removed from `build_features.py` | changed 2026-12-03 |
| Same-day columns | every daily column except keys and target is dropped before writing | decided (issue criterion) |
| Split | team split (#8): `station_group` and `time_group` from `scripts/splits.py`, labelled by the predicted day; gap rows dropped; `check_no_leak` run before writing | changed 2026-12-03, replaces the hash split |
| Daily input | `daily_wide/` from `clean_daily_spark.py --sensor-policy concatenate` (#5, Connor) | received 2026-12-03 as `task5-southwest-20261203T235510532993Z.tar.gz`; not yet on our HDFS |
| Baselines | `jobs/train_linear.py` (shared rows and metrics in `jobs/model_common.py`): persistence + linear regression on Δ_H, numeric features, training-median fill for soil temp, air temp and static numbers | written, not run |
| Horizon | `--horizon` 1, 3 or 7; one features table per horizon | decided |
| Target | store `sm_mean`; train on `Δ_H = sm_mean − sm_mean_lag1` | proposed |

### Definitions
- `x(d)` = daily value on day number `d = datediff(date, 1970-01-01)`.
- Row `d` is the day predicted. Forecast is made `H` days earlier. `shift = H − 1`.
- Exact lag: `lag_k = x(d − shift − k)`.
- Filled lag: `x(d − shift − k − a)`, `a` the smallest of 0..3 with a value. `age = a`. Null if none.
- Rain total: `Σ p(d − shift − j)`, `j = 1..k`, only if all `k` days exist.
- Window: partition by (network, station), order by day number, `rangeBetween`. One shuffle, one sort. Needs one row per station and day.
- Persistence at any horizon = `sm_mean_lag1`.

| Horizon | lag 1 | lag 3 | lag 7 |
|---:|---|---|---|
| 1 | d−1 | d−3 | d−7 |
| 3 | d−3 | d−5 | d−9 |
| 7 | d−7 | d−9 | d−13 |

- Reach 3 keeps the two fills apart: lag 3 draws from 3 to 6 days back, lag 7 from 7 to 10 (at `H = 1`).

### What each rule keeps

Share of 362,061 good days:

| Required | `H = 1` | `H = 3` | `H = 7` |
|---|---:|---:|---:|
| target + lag 1 | 89.9% (325,360) | 85.3% (308,731) | 83.2% (301,263) |
| strict: + exact lags 3 and 7 | 72.5% (262,563) | 70.4% (254,944) | 69.4% (251,186) |

Fill reach, `H = 1`, share of the 325,360 rows with target + lag 1:

| Reach | Rows with both lags usable | Share |
|---:|---:|---:|
| 0 (strict) | 262,563 | 80.7% |
| 1 | 286,252 | 88.0% |
| 2 | 298,138 | 91.6% |
| 3 | 304,874 | 93.7% |
| 5 | 312,044 | 95.9% |
| 7 | 315,462 | 97.0% |
| 14 | 319,400 | 98.2% |

- Requiring every day t−1..t−7 would keep 63.3%. Not used.
- By network, strict at `H = 1`: SNOTEL 71.8%, USCRN 79.6%.
- Rows lost sit at the start of runs of good days: after thaw and around flag gaps.
- Not counted yet: fill rows at `H = 3` and `H = 7`.

### Watch for
- Sensor swaps: a lag across a swap carries a step (median 0.043 m³/m³), a fake change.
- Frozen hours are removed in #5 before the daily mean, so frozen days are gaps in the lags. Intended.
- Same-day columns (`sm_min`, `sm_max`, `sm_n`, same-day `ts`, `ta`) must not reach the model. Not handled yet.
- pandas check: `shift(k)` agrees only after `asfreq("D")`.
