"""Laptop-only preparation steps for the ISMN soil moisture term project.

No Spark here. Everything in this package runs on one machine against an
extracted ISMN folder (see prep/README.md for the whole pipeline).

    extract_archive  - pull selected networks out of the full ISMN zip
    regions          - lat/lon boxes: colorado, conus, north_america
    networks         - the networks we leave out, with reasons
    subset_region    - copy one region's stations, or trim a folder in place
    build_manifest   - per-sensor-file metadata table via the ismn package
    data_audit       - missing data, gaps and quality flags, written as CSV

The Spark jobs are in the `jobs` package; laptop launchers are in local/.
"""
