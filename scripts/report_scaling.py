"""Validate saved benchmark summaries and generate task 13 tables/charts.

Run from the repository root: python3 scripts/report_scaling.py
Requires matplotlib. No Spark jobs are launched.
"""
import csv
import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'results/scaling'
DOC = ROOT / 'doc'


def read(path):
    return json.loads(path.read_text())


def main():
    sizes = {d['years']: d for d in read(DATA / 'input_sizes.json')['windows']}
    rows, funnels = [], []
    for years in (1, 5, 10):
        reference = None
        base = None
        for cores in (1, 2, 4):
            ingest = read(DATA / f'{years}year/e{cores}-ingest.json')
            daily = read(DATA / f'{years}year/e{cores}-daily.json')
            assert ingest['input_measurement_rows'] == ingest['output_measurement_rows'] == sizes[years]['measurement_rows']
            assert ingest['input_files'] == sizes[years]['measurement_files']
            assert ingest['spark_config']['spark.cores.max'] == str(cores)
            assert ingest['spark_config']['spark.executor.cores'] == '1'
            assert ingest['actual_input_partitions'] == 16
            assert daily['settings']['sensor_policy'] == 'concatenate'
            assert daily['master'] == ingest['master']
            assert ingest['spark_version'] == daily['spark_version'] == '4.1.1'
            if reference is None:
                reference = daily['funnel']
            assert reference == daily['funnel'], f'Funnel mismatch: {years} years, {cores} cores'
            total = ingest['wall_clock_seconds'] + daily['wall_clock_seconds']
            if base is None:
                base = total
            rows.append(dict(years=years, executors=cores, cores_per_executor=1,
                             input_bytes=sizes[years]['input_bytes'],
                             input_rows=ingest['output_measurement_rows'],
                             ingest_seconds=ingest['wall_clock_seconds'],
                             daily_seconds=daily['wall_clock_seconds'],
                             combined_seconds=total, combined_speedup=base / total))
        funnels.append(dict(years=years, stages=reference))
    with (ROOT / 'results/rf/h1-strict-delta/rf_grid.csv').open() as f:
        rf = [dict(trees=int(r['numTrees']), depth=int(r['maxDepth']), seconds=float(r['training_seconds'])) for r in csv.DictReader(f)]
    assert {(r['trees'], r['depth']) for r in rf} == {(t, d) for t in (50, 100, 200) for d in (5, 10, 15)}
    assert len(rf) == 9 and all(r['seconds'] > 0 for r in rf)
    (DATA / 'benchmark_table.json').write_text(json.dumps(rows, indent=2) + '\n')
    plt.rcParams.update({'font.size': 11, 'axes.spines.top': False, 'axes.spines.right': False})
    fig, axes = plt.subplots(1, 3, figsize=(14, 4.4), layout='constrained')
    colors = ['#0072B2', '#D55E00', '#009E73']
    for years, color in zip((1, 5, 10), colors):
        subset = [r for r in rows if r['years'] == years]
        for ax, key, title in zip(axes, ('ingest_seconds', 'daily_seconds', 'combined_seconds'), ('Ingestion', 'Daily cleaning and aggregation', 'Combined measured stages')):
            ax.plot([r['executors'] for r in subset], [r[key]/60 for r in subset], marker='o', color=color, label=f'{years} year' + ('s' if years > 1 else ''))
            ax.set(title=title, xlabel='Executors (1 core each)', ylabel='Runtime (minutes)', xticks=[1, 2, 4])
            ax.grid(axis='y', alpha=.2)
    for ax in axes:
        ax.set_ylim(bottom=0)
    axes[0].legend(frameon=False)
    fig.suptitle('Spark pipeline scaling · one measured run per configuration', fontsize=15)
    fig.savefig(DOC / 'task13-pipeline-runtime.png', dpi=180)
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(7.5, 4.6), layout='constrained')
    for depth, color in zip((5, 10, 15), colors):
        subset = sorted((r for r in rf if r['depth'] == depth), key=lambda r:r['trees'])
        ax.plot([r['trees'] for r in subset], [r['seconds'] for r in subset], marker='o', color=color, label=f'Max depth {depth}')
    ax.set(title='RF fit time versus tree count · H1 strict delta', xlabel='Number of trees', ylabel='Forest fit time (seconds)', xticks=[50, 100, 200], ylim=(0, None))
    ax.grid(axis='y', alpha=.2); ax.legend(frameon=False)
    fig.savefig(DOC / 'task13-rf-training.png', dpi=180)
    plt.close(fig)
    lines = ['# Task 13: Spark scalability and runtime measurements', '',
      'All 18 pipeline runs completed: 1, 5 and 10 years × 1, 2 and 4 single-core executors × ingestion and daily aggregation. The saved daily funnels match exactly across executor counts within each date window. This checks aggregate counts, not row-by-row equality of Parquet data.', '',
      '## Experiment and timing definitions', '',
      'The matrix follows the agreed research question in [design.md](design.md#research-questions). Issue #13 gives 25%/50%/100% and 2/4/8 executors as suggested settings; these are not the settings measured here. Temporal windows are nested, ending 2026-11-30, and start on 2025-12-01, 2021-12-01, and 2016-12-01. Networks: SNOTEL and USCRN; region: Four Corners.', '',
      '- Spark 4.1.1 standalone cluster; client driver on Helena; 4 GiB driver, 2 GiB per executor, one core per executor. Dynamic allocation disabled; total cores capped at 1/2/4. Sixteen input and shuffle partitions.',
      '- Shared `file://` paths refer to the filesystem visible to workers, not private driver-local files. Ingestion requires explicit `--shared-file-system` acknowledgement.',
      '- Ingestion timing includes parsing, validation and output writes/readback up to summary creation. Daily timing includes funnel computations and hourly/long/wide output writes up to summary creation. Summary writes, later diagnostic output and Spark shutdown are excluded. Combined time is the sum of these two recorded timers, not elapsed time between separately submitted commands.',
      '- One run per configuration on a shared cluster; no confidence intervals, controlled cache state, repeated trials or claim of isolated hardware scaling. Changing executor count changes aggregate executor memory as well as cores. No standalone non-Spark baseline was measured.', '',
      '## Input size', '',
      'Decimal GB = bytes / 1,000,000,000. Sizes include STM headers, measurement records and static metadata. The retained 10-year files were measured directly. The deleted 1/5-year input sizes were reconstructed by applying their original date filters to the retained files, retaining every header and unchanged static metadata; reconstructed record counts agree with the saved ingestion summaries. See [input_sizes.json](../results/scaling/input_sizes.json).', '',
      '| Years | Input bytes | GB | Parsed hourly records |', '| ---: | ---: | ---: | ---: |']
    for y in (1,5,10):
        d=sizes[y]; lines.append(f"| {y} | {d['input_bytes']:,} | {d['input_bytes']/1e9:.4f} | {d['measurement_rows']:,} |")
    lines += ['', '## Pipeline runtime', '', '| Years | Executors | Ingest (s) | Daily (s) | Combined (s) | Combined speedup |', '| ---: | ---: | ---: | ---: | ---: | ---: |']
    for r in rows:
        lines.append(f"| {r['years']} | {r['executors']} | {r['ingest_seconds']:.3f} | {r['daily_seconds']:.3f} | {r['combined_seconds']:.3f} | {r['combined_speedup']:.2f}× |")
    lines += ['', 'Speedup = same-window one-executor combined time / measured combined time.', '', '![Pipeline runtimes](task13-pipeline-runtime.png)', '', '## Records per cleaning stage', '', 'Each cell is a count. Frozen and unknown-temperature rows are **exclusions**, not successive retained totals. `daily_all` and `daily` count station-variable-days; other stages count hourly rows. Full per-variable breakdowns are preserved in the source JSON summaries.', '', '| Stage | 1 year | 5 years | 10 years |', '| --- | ---: | ---: | ---: |']
    for i, stage in enumerate(funnels[0]['stages']):
        assert all(f['stages'][i]['stage'] == stage['stage'] for f in funnels)
        lines.append('| ' + stage['stage'] + ' | ' + ' | '.join(f"{f['stages'][i]['total']:,}" for f in funnels) + ' |')
    lines += ['', '## Random Forest training time', '',
      'Existing H1 strict-delta grid: 163,100 training rows, 33,233 validation rows, seed 435, Spark 4.1.1 `local[2]`, 4 GiB driver. These are forest `.fit()` timings, excluding separately fitted preprocessing and validation scoring. They are not distributed executor-scaling measurements. Source: [rf_grid.csv](../results/rf/h1-strict-delta/rf_grid.csv), [params.json](../results/rf/h1-strict-delta/params.json), and [task 10 results](task10-results.md).', '',
      '| Trees | Depth 5 (s) | Depth 10 (s) | Depth 15 (s) |', '| ---: | ---: | ---: | ---: |']
    for t in (50,100,200):
        lines.append(f'| {t} | ' + ' | '.join(f"{next(r['seconds'] for r in rf if r['trees']==t and r['depth']==d):.3f}" for d in (5,10,15)) + ' |')
    lines += ['', '![RF training times](task13-rf-training.png)', '', '## Interpretation', '',
      'For the 10-year input, ingestion falls from 7,273.856 s with one executor to 1,812.226 s with four (4.01×). Daily cleaning falls from 2,465.230 s to 1,016.699 s (2.42×); the combined stages achieve 3.44× speedup. Ingestion is close to linear in executor count in this experiment, whereas daily aggregation gains less, consistent with additional shuffle, coordination and I/O costs; these timings alone do not isolate the bottleneck.', '',
      'At fixed RF depth, more trees increase fit time. Increasing depth substantially increases cost: 200 trees take 18.163 s at depth 5 and 230.497 s at depth 15. Compare tree counts within a fixed depth rather than mixing configurations.', '',
      '## Reproduce this report', '',
      '```bash', 'python3 scripts/measure_scaling_inputs.py ~/cs435-scaling/inputs/10year > results/scaling/input_sizes.json', 'python3 scripts/report_scaling.py', '```', '',
      'The report script requires matplotlib, validates all nine pairs of summaries and the RF grid, and regenerates the table and two figures without launching Spark. Raw benchmark summaries are under `results/scaling/{1,5,10}year/`. Completion evidence is saved in `results/scaling/completion_evidence.json`. The earlier 1/5-year data directories were removed to conserve space; their summaries and Spark completion records remain. The three 10-year runs still have all expected `_SUCCESS` markers.', '',
      'See [run_scaling_case.sh](../scripts/run_scaling_case.sh) for the measured Spark settings. It requires prefiltered input files, an existing shared Spark cluster and new output paths. It refuses to overwrite outputs. Input preparation and cluster startup are outside the measured stage timers.', '']
    (DOC / 'task13-results.md').write_text('\n'.join(lines))
    print('Validated 9 ingestion/daily pairs and 9 RF configurations; generated report, table and charts.')


if __name__ == '__main__':
    main()
