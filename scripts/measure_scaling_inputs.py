"""Recover nested input sizes without recreating deleted benchmark inputs.

Usage: python3 scripts/measure_scaling_inputs.py PATH_TO_10YEAR_INPUT > sizes.json
Matches the original preparation: all STM headers, nonblank observations in
each inclusive date window, and all *_static_variables.csv files.
"""
import json
import sys
from pathlib import Path


def measure(root):
    windows = {1: b'2025/12/01', 5: b'2021/12/01', 10: b'2016/12/01'}
    sizes = {y: dict(measurement_rows=0, observation_bytes=0) for y in windows}
    files = sorted(p for n in ('SNOTEL', 'USCRN') for p in (root / n).glob('*/*.stm'))
    static = sorted(p for n in ('SNOTEL', 'USCRN') for p in (root / n).glob('*/*_static_variables.csv'))
    header_bytes = 0
    for p in files:
        with p.open('rb') as f:
            header_bytes += len(next(f))
            for line in f:
                if not line.strip():
                    continue
                date = line[:10]
                if not windows[10] <= date <= b'2026/11/30':
                    raise ValueError(f'Unexpected date in retained input: {p}: {date!r}')
                size = len(line)
                for years, start in windows.items():
                    if date >= start:
                        sizes[years]['measurement_rows'] += 1
                        sizes[years]['observation_bytes'] += size
    static_bytes = sum(p.stat().st_size for p in static)
    for years, d in sizes.items():
        d.update(years=years, measurement_files=len(files), static_files=len(static),
                 header_bytes=header_bytes, static_bytes=static_bytes,
                 input_bytes=d['observation_bytes'] + header_bytes + static_bytes,
                 method='measured retained input' if years == 10 else 'reconstructed nested date subset')
    actual = sum(p.stat().st_size for p in files + static)
    assert sizes[10]['input_bytes'] == actual, 'Retained-input byte reconciliation failed'
    return dict(source=str(root), units='bytes; decimal GB = bytes / 1e9',
                method='STM headers + retained nonblank dated lines + unchanged static metadata; no Spark rerun',
                windows=list(sizes.values()))


if __name__ == '__main__':
    print(json.dumps(measure(Path(sys.argv[1]).expanduser()), indent=2))
