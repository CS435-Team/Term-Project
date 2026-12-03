"""Issue #3: draw report figures from the CSVs written by audit_quality.py.

No Spark needed, only matplotlib. Reads <audit-dir>/*.csv and writes PNG files
into <audit-dir>/figures (or --out).

  flags_target.png         share of target readings carrying each flag, per network
  good_by_month.png        share of target readings flagged G, per calendar month
  station_days.png         stations by % of days passing the coverage rule
  missing_by_variable.png  stations without each variable, and hours missing
"""
import argparse
import csv
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator

INK, MUTED, GRID = '#191919', '#666666', '#e4e4e4'
# Fixed colour per network, so a network keeps its colour in every figure.
NETWORK_COLORS = {'SNOTEL': '#257de0', 'USCRN': '#f47230'}
SPARE_COLORS = ['#00b894', '#f2a600', '#ee7fac', '#008a17', '#6a4ce2', '#ec4647']
STATION_COLOR = '#6a4ce2'        # not a network colour: these bars count stations of every network
MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
MAX_FLAGS = 8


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


if __name__ == '__main__':
    main()
