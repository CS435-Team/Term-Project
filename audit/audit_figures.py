"""Issue #3: draw report figures from the CSVs written by audit_quality.py.

No Spark needed, only matplotlib. Reads <audit-dir>/*.csv and writes PNG files
into <audit-dir>/figures (or --out).

  flags_target.png         share of target readings carrying each flag, per network
  good_by_month.png        share of target readings flagged G, per calendar month
  station_days.png         stations by % of days passing the coverage rule
  missing_by_variable.png  stations without each variable, and hours missing
  station_months.png       station by month grid: % of days with good target data
  stations_by_month.png    how many stations report, and how many are usable, each month
The last two need station_months.csv and are skipped for an audit folder without it.
"""
import argparse
import csv
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.ticker import MaxNLocator

INK, MUTED, GRID = '#191919', '#666666', '#e4e4e4'
# Fixed colour per network, so a network keeps its colour in every figure.
NETWORK_COLORS = {'SNOTEL': '#257de0', 'USCRN': '#f47230'}
SPARE_COLORS = ['#00b894', '#f2a600', '#ee7fac', '#008a17', '#6a4ce2', '#ec4647']
STATION_COLOR = '#6a4ce2'        # not a network colour: these bars count stations of every network
MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
MAX_FLAGS = 8
# One hue, light to dark, for "how much". Cells with no reading at all get NO_DATA
# instead, so "nothing recorded" cannot be mistaken for "recorded, none good".
SHARE_CMAP = LinearSegmentedColormap.from_list('share', ['#dce9fb', '#8ab6ee', '#257de0', '#0b3a82'])
NO_DATA = '#ececec'
USABLE_MONTH_PCT = 80            # a station-month counts as usable from this % of days passing


def read(path):
    with open(path, newline='') as f:
        return list(csv.DictReader(f))


def color_of(network, networks):
    if network in NETWORK_COLORS:
        return NETWORK_COLORS[network]
    others = [n for n in networks if n not in NETWORK_COLORS]
    return SPARE_COLORS[others.index(network) % len(SPARE_COLORS)]


def style(ax, grid_axis):
    for side in ('top', 'right'):
        ax.spines[side].set_visible(False)
    for side in ('left', 'bottom'):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, length=0, labelsize=9)
    ax.grid(axis=grid_axis, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def save(fig, path, title, note):
    fig.suptitle(title, x=0.01, ha='left', fontsize=12, color=INK, fontweight='bold')
    fig.get_layout_engine().set(rect=(0, 0.06, 1, 0.94))     # room for the note below the axes
    fig.text(0.01, 0.012, note, fontsize=8, color=MUTED, ha='left', va='bottom')
    fig.savefig(path, dpi=200, facecolor='white')
    plt.close(fig)
    print('wrote', path)


def flags_target(rows, path):
    networks = sorted({r['network'] for r in rows})
    share = {(r['network'], r['flag']): float(r['pct']) for r in rows}
    peak = defaultdict(float)
    for (_, flag), value in share.items():
        peak[flag] = max(peak[flag], value)
    flags = sorted(peak, key=peak.get, reverse=True)[:MAX_FLAGS][::-1]
    height = 0.8 / len(networks)
    fig, ax = plt.subplots(figsize=(7.5, 0.5 * len(flags) * max(len(networks), 2) * 0.55 + 1.6),
                           layout='constrained')
    for i, network in enumerate(networks):
        ys = [j + 0.4 - height * (i + 0.5) for j in range(len(flags))]
        values = [share.get((network, flag), 0.0) for flag in flags]
        ax.barh(ys, values, height=height * 0.86, color=color_of(network, networks), label=network)
        for y, value in zip(ys, values):
            ax.text(value + 0.8, y, f'{value:.1f}', va='center', fontsize=8, color=INK)
    ax.set_yticks(range(len(flags)), flags)
    ax.set_xlabel('% of readings', color=MUTED, fontsize=9)
    ax.set_xlim(0, max(peak.values()) * 1.12 + 1)
    style(ax, 'x')
    fig.legend(frameon=False, fontsize=9, loc='outside upper right', ncols=len(networks), labelcolor=INK)
    save(fig, path, 'Flags on soil moisture readings near 5 cm',
         'A reading can carry several flags, so shares can sum past 100%. '
         f'Top {len(flags)} flags shown.')


def good_by_month(rows, path):
    networks = sorted({r['network'] for r in rows})
    good = {(r['network'], int(r['month'])): float(r['pct']) for r in rows if r['flag'] == 'G'}
    seen = {(r['network'], int(r['month'])) for r in rows}
    fig, ax = plt.subplots(figsize=(7.5, 3.8), layout='constrained')
    for network in networks:
        months = [mo for mo in range(1, 13) if (network, mo) in seen]
        values = [good.get((network, mo), 0.0) for mo in months]
        color = color_of(network, networks)
        ax.plot(months, values, color=color, linewidth=2, marker='o', markersize=5, label=network)
        if months:
            ax.annotate(network, (months[-1], values[-1]), xytext=(8, 0), textcoords='offset points',
                        va='center', fontsize=9, color=INK)
    ax.set_xticks(range(1, 13), MONTHS)
    ax.set_xlim(0.6, 13.6)
    ax.set_ylim(0, 100)
    ax.set_ylabel('% of readings flagged G', color=MUTED, fontsize=9)
    style(ax, 'y')
    fig.legend(frameon=False, fontsize=9, loc='outside upper right', ncols=len(networks), labelcolor=INK)
    save(fig, path, 'Good readings by month, soil moisture near 5 cm',
         'Share of hourly readings whose ISMN flag is exactly G, all years in the window pooled.')


def station_days(rows, path):
    bins = [i * 10 for i in range(11)]
    panels = [('pct_days_present_ok_window', 'At least 20 hours present'),
              ('pct_days_good_ok_window', 'At least 20 hours flagged G')]
    fig, axes = plt.subplots(2, 1, figsize=(7.5, 5.2), sharex=True, sharey=True, layout='constrained')
    for ax, (column, label) in zip(axes, panels):
        values = sorted(float(r[column]) for r in rows if r[column] != '')
        ax.hist(values, bins=bins, color=STATION_COLOR, rwidth=0.92)
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))
        median = values[len(values) // 2] if values else 0.0
        ax.set_title(f'{label}   (median station: {median:.0f}% of days)', loc='left',
                     fontsize=9.5, color=INK)
        ax.set_ylabel('stations', color=MUTED, fontsize=9)
        style(ax, 'y')
    axes[-1].set_xlabel('% of days in the window that pass', color=MUTED, fontsize=9)
    axes[-1].set_xticks(bins)
    save(fig, path, 'How many days pass the coverage rule, per station',
         f'{len(rows)} stations, soil moisture near 5 cm. Denominator is every day in the window.')


def missing_by_variable(rows, path):
    networks = sorted({r['network'] for r in rows})
    variables = sorted({r['variable'] for r in rows})[::-1]
    lookup = {(r['network'], r['variable']): r for r in rows}
    panels = [('pct_stations_without_variable', 'Stations without the variable (%)'),
              ('pct_hours_missing_window', 'Hours missing where it is measured (%)')]
    height = 0.8 / len(networks)
    fig, axes = plt.subplots(1, 2, figsize=(9.5, 0.62 * len(variables) + 1.9), sharey=True,
                             layout='constrained')
    for ax, (column, label) in zip(axes, panels):
        for i, network in enumerate(networks):
            for j, variable in enumerate(variables):
                r = lookup.get((network, variable))
                # A network that never measures the variable has no row at all.
                value = 100.0 if r is None and column == panels[0][0] else (
                    float(r[column]) if r and r[column] != '' else None)
                if value is None:
                    continue
                y = j + 0.4 - height * (i + 0.5)
                ax.barh(y, value, height=height * 0.86, color=color_of(network, networks),
                        label=network if j == 0 else None)
                ax.text(value + 1.5, y, f'{value:.0f}', va='center', fontsize=8, color=INK)
        ax.set_title(label, loc='left', fontsize=9.5, color=INK)
        ax.set_xlim(0, 112)
        ax.set_yticks(range(len(variables)), [v.replace('_', ' ') for v in variables])
        style(ax, 'x')
    handles = [plt.Rectangle((0, 0), 1, 1, color=color_of(n, networks)) for n in networks]
    fig.legend(handles, networks, frameon=False, fontsize=9, loc='outside upper right',
               ncols=len(networks), labelcolor=INK)
    save(fig, path, 'Missing data by variable',
         'Left: share of a network\'s stations with no file for the variable. '
         'Right: absent hours over the full window, all depths.')


def month_axis(rows):
    """Every month from the first to the last one present, and the January ticks."""
    present = sorted({r['month'] for r in rows})
    year, mon = int(present[0][:4]), int(present[0][5:7])
    months = []
    while f'{year:04d}-{mon:02d}' <= present[-1]:
        months.append(f'{year:04d}-{mon:02d}')
        year, mon = year + mon // 12, mon % 12 + 1
    ticks = [i for i, m in enumerate(months) if m.endswith('-01')]
    return months, ticks, [months[i][:4] for i in ticks]


def station_months(rows, path):
    months, ticks, tick_labels = month_axis(rows)
    column = {m: i for i, m in enumerate(months)}
    good_days = defaultdict(float)
    for r in rows:
        good_days[(r['network'], r['station'])] += float(r['days_good_ok'])
    # Networks together, best-covered station on top inside each.
    stations = sorted(good_days, key=lambda k: (k[0], -good_days[k], k[1]))
    line = {k: i for i, k in enumerate(stations)}
    grid = [[float('nan')] * len(months) for _ in stations]
    for r in rows:
        grid[line[(r['network'], r['station'])]][column[r['month']]] = float(r['pct_days_good_ok'])
    cmap = SHARE_CMAP.copy()
    cmap.set_bad(NO_DATA)
    fig, ax = plt.subplots(figsize=(9.5, max(3.0, 0.13 * len(stations) + 1.9)), layout='constrained')
    image = ax.imshow(grid, aspect='auto', cmap=cmap, vmin=0, vmax=100, interpolation='nearest')
    ax.set_xticks(ticks, tick_labels)
    ax.set_yticks(range(len(stations)), [k[1] for k in stations])
    ax.tick_params(colors=MUTED, length=0, labelsize=9)
    ax.tick_params(axis='y', labelsize=6 if len(stations) <= 90 else 4)
    for side in ax.spines.values():
        side.set_visible(False)
    networks = sorted({k[0] for k in stations})
    for network in networks:
        lines = [line[k] for k in stations if k[0] == network]
        if lines[0] > 0:
            ax.axhline(lines[0] - 0.5, color='white', linewidth=2.5)
        ax.text(len(months) + 0.3, (lines[0] + lines[-1]) / 2, f'{network} ({len(lines)})',
                rotation=270, va='center', ha='left', fontsize=8, color=INK)
    bar = fig.colorbar(image, ax=ax, location='top', shrink=0.35, aspect=30, anchor=(1.0, 0.0), pad=0.01)
    bar.set_label('% of days in the month that pass', fontsize=8, color=MUTED)
    bar.ax.tick_params(labelsize=7, colors=MUTED, length=0)
    bar.outline.set_visible(False)
    save(fig, path, 'When each station has good soil moisture near 5 cm',
         'A day passes with at least 20 hours flagged G. Grey: no reading at all that month. '
         'Stations sorted by passing days within each network.')


def stations_by_month(rows, path):
    months, ticks, tick_labels = month_axis(rows)
    column = {m: i for i, m in enumerate(months)}
    networks = sorted({r['network'] for r in rows})
    total = {n: len({r['station'] for r in rows if r['network'] == n}) for n in networks}
    reporting = {n: [0] * len(months) for n in networks}
    usable = {n: [0] * len(months) for n in networks}
    for r in rows:
        reporting[r['network']][column[r['month']]] += 1
        usable[r['network']][column[r['month']]] += float(r['pct_days_good_ok']) >= USABLE_MONTH_PCT
    fig, axes = plt.subplots(len(networks), 1, figsize=(9.5, 2.3 * len(networks) + 1.3), sharex=True,
                             layout='constrained', squeeze=False)
    xs = range(len(months))
    for ax, network in zip(axes[:, 0], networks):
        ax.plot(xs, reporting[network], color=MUTED, linewidth=1.5)
        ax.plot(xs, usable[network], color=color_of(network, networks), linewidth=2)
        ax.annotate('any reading', (xs[-1], reporting[network][-1]), xytext=(6, 0),
                    textcoords='offset points', va='center', fontsize=8, color=MUTED)
        ax.annotate('usable', (xs[-1], usable[network][-1]), xytext=(6, 0),
                    textcoords='offset points', va='center', fontsize=8, color=INK)
        ax.set_title(f'{network}   ({total[network]} stations with a sensor near 5 cm)', loc='left',
                     fontsize=9.5, color=INK)
        ax.set_ylim(0, total[network] * 1.08 + 0.5)
        ax.set_xlim(-1, len(months) * 1.09)
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))
        ax.set_ylabel('stations', color=MUTED, fontsize=9)
        style(ax, 'y')
    axes[-1, 0].set_xticks(ticks, tick_labels)
    save(fig, path, 'Stations with soil moisture near 5 cm, month by month',
         f'Usable: at least {USABLE_MONTH_PCT}% of the month\'s days have 20 or more hours flagged G.')


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('audit_dir', type=Path, help='Folder written by audit_quality.py')
    parser.add_argument('--out', type=Path, help='Figure folder (default: <audit_dir>/figures)')
    args = parser.parse_args()
    out = args.out or args.audit_dir / 'figures'
    out.mkdir(parents=True, exist_ok=True)
    flags_target(read(args.audit_dir / 'flags_target_by_network.csv'), out / 'flags_target.png')
    good_by_month(read(args.audit_dir / 'flags_target_by_month.csv'), out / 'good_by_month.png')
    station_days(read(args.audit_dir / 'station_coverage.csv'), out / 'station_days.png')
    missing_by_variable(read(args.audit_dir / 'missing_by_variable.csv'), out / 'missing_by_variable.png')
    months_file = args.audit_dir / 'station_months.csv'
    if months_file.exists():
        month_rows = read(months_file)
        station_months(month_rows, out / 'station_months.png')
        stations_by_month(month_rows, out / 'stations_by_month.png')
    else:
        print('skipped the two station-by-month figures: no', months_file)


if __name__ == '__main__':
    main()
