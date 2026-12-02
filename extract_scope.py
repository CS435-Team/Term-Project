"""Select raw ISMN stations using Census state polygons; preview by default."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
from urllib.parse import urlencode
from urllib.request import urlopen
from zipfile import ZipFile


BOUNDARY_SERVICE = (
    'https://tigerweb.geo.census.gov/arcgis/rest/services/'
    'TIGERweb/State_County/MapServer/0/query'
)


def in_ring(x, y, ring):
    inside = False
    for a, b in zip(ring, ring[1:] + ring[:1]):
        x1, y1 = a[:2]
        x2, y2 = b[:2]
        if (y1 > y) != (y2 > y):
            if x < (x2-x1)*(y-y1)/(y2-y1)+x1:
                inside = not inside
    return inside


def contains(geometry, lon, lat):
    if geometry['type'] not in ('Polygon', 'MultiPolygon'):
        raise ValueError('Expected polygon geometry')
    polygons = ([geometry['coordinates']] if geometry['type'] == 'Polygon'
                else geometry['coordinates'])
    return any(in_ring(lon, lat, polygon[0]) and not any(
        in_ring(lon, lat, hole) for hole in polygon[1:]) for polygon in polygons)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--states', nargs='+', choices=['CO', 'UT', 'NM', 'AZ'],
                        default=['CO', 'UT', 'NM', 'AZ'])
    parser.add_argument('--boundaries', type=Path,
                        help='Previously saved Census GeoJSON, for offline reuse')
    parser.add_argument('--output', type=Path,
                        help='Extract into a NEW directory; omit to preview')
    args = parser.parse_args()
    states = set(args.states)
    query = BOUNDARY_SERVICE + '?' + urlencode({
        'where': "STUSAB IN ('CO','UT','NM','AZ')", 'outFields': 'STUSAB',
        'returnGeometry': 'true', 'outSR': '4326', 'f': 'geojson'})
    if args.boundaries:
        boundaries = json.loads(args.boundaries.read_text())
    else:
        with urlopen(query, timeout=60) as response:
            boundaries = json.load(response)
    features = boundaries.get('features', [])
    if {f['properties']['STUSAB'] for f in features} != {'CO', 'UT', 'NM', 'AZ'}:
        raise ValueError('Expected all four Census state geometries')
    groups = defaultdict(list)
    stations, selected = [], []
    with ZipFile(args.archive) as z:
        names = z.namelist()
        if len(names) != len(set(names)):
            raise ValueError('Archive contains duplicate member names')
        for item in z.infolist():
            parts = item.filename.split('/')
            if (len(parts) == 3 and parts[0] in ('SNOTEL', 'USCRN')
                    and item.filename.endswith('.stm')):
                groups[tuple(parts[:2])].append(item)
        for (network, station), items in sorted(groups.items()):
            with z.open(items[0]) as f:
                header = f.readline().decode().split()
            lat, lon = map(float, header[3:5])
            matches = [f['properties']['STUSAB'] for f in features
                       if contains(f['geometry'], lon, lat)]
            if len(matches) > 1:
                raise ValueError(f'Ambiguous state: {network}/{station}')
            if not matches or matches[0] not in states:
                continue
            metadata = f'{network}/{station}/{network}_{network}_{station}_static_variables.csv'
            selected.extend(items)
            selected.append(z.getinfo(metadata))
            stations.append(dict(network=network, station=station, state=matches[0],
                                 lat=lat, lon=lon, measurement_files=len(items)))
        if not stations:
            raise ValueError('No stations selected')
        selected.extend(i for i in z.infolist()
                        if not i.is_dir() and '/' not in i.filename)
        for item in selected:
            path = PurePosixPath(item.filename)
            if path.is_absolute() or '..' in path.parts or '\\' in item.filename:
                raise ValueError(f'Unsafe archive path: {item.filename}')
            if item.filename in ('extraction_manifest.json', 'state_boundaries.geojson'):
                raise ValueError('Archive member conflicts with extraction metadata')
        counts = Counter((s['state'], s['network']) for s in stations)
        for key, count in sorted(counts.items()):
            print(*key, count, 'stations')
        print('Total stations:', len(stations))
        print('Measurement files:', sum(s['measurement_files'] for s in stations))
        print('Total extracted GiB:', round(sum(i.file_size for i in selected)/2**30, 3))
        if args.output is None:
            print('Preview only; nothing extracted.')
            return
        args.output.mkdir(parents=True, exist_ok=False)
        boundary_bytes = json.dumps(boundaries, sort_keys=True).encode()
        (args.output/'state_boundaries.geojson').write_bytes(boundary_bytes)
        manifest = dict(
            status='in_progress', created_utc=datetime.now(timezone.utc).isoformat(),
            archive=str(args.archive.resolve()), archive_bytes=args.archive.stat().st_size,
            boundary_query=query, boundary_source_file=str(args.boundaries) if args.boundaries else None,
            boundary_sha256=hashlib.sha256(boundary_bytes).hexdigest(),
            states=sorted(states), stations=stations,
            dates='Full history extracted; parser must apply the agreed date bounds',
            files=[dict(name=i.filename, bytes=i.file_size, crc32=i.CRC) for i in selected])
        manifest_path = args.output/'extraction_manifest.json'
        manifest_path.write_text(json.dumps(manifest, indent=2))
        for index, item in enumerate(selected, 1):
            target = args.output.joinpath(*PurePosixPath(item.filename).parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            with z.open(item) as source, target.open('xb') as destination:
                shutil.copyfileobj(source, destination)
            if index % 500 == 0:
                print(f'Extracted {index}/{len(selected)} files', flush=True)
        manifest['status'] = 'complete'
        manifest_path.write_text(json.dumps(manifest, indent=2))
        print('Extraction complete:', args.output)


if __name__ == '__main__':
    main()
