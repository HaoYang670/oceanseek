"""Compare Sirius SQL batch and serial cosine searches using the cuVS probe's fixture."""

import argparse
import json
import math
import statistics
import tempfile
from pathlib import Path
from time import perf_counter

import duckdb
import numpy as np
import pyarrow as pa


DIMS = 768
K = 10
SIZES = (1, 8, 64, 256)


def stage(con, fixture):
    for table, filename, count in (('corpus', 'corpus.bin', 32768), ('queries', 'queries.bin', 256)):
        vectors = np.memmap(fixture / filename, mode='r', dtype=np.float32)
        if vectors.size != count * DIMS:
            raise ValueError(f'{filename} must contain {count} x {DIMS} FP32 values')
        batch = pa.table({
            'id': np.arange(count, dtype=np.int64),
            'v': pa.FixedSizeListArray.from_arrays(pa.array(vectors), DIMS),
        })
        con.register('fixture_rows', batch)
        con.execute(f'CREATE TABLE {table} AS SELECT id, v::FLOAT[{DIMS}] AS v FROM fixture_rows')
        con.unregister('fixture_rows')
    for size in SIZES:
        con.execute(f'CREATE TABLE probe{size} AS SELECT * FROM queries WHERE id < {size}')
    con.execute('CHECKPOINT')


def timed(fn):
    start = perf_counter()
    result = fn()
    return result, (perf_counter() - start) * 1000


def neighbors(rows, size):
    pairs = {}
    counts = [0] * size
    for probe, document, distance in rows:
        key = (probe, document)
        if not 0 <= probe < size or key in pairs or not math.isfinite(distance):
            raise ValueError(f'Invalid result for probe {probe}, document {document}')
        pairs[key] = distance
        counts[probe] += 1
    if any(count != K for count in counts):
        raise ValueError(f'Expected {K} neighbors for every probe')
    return pairs


def cpu_reference(con, size):
    return con.execute(f"""
        SELECT p.id, n.id, n.distance FROM probe{size} p, LATERAL (
            SELECT c.id, array_cosine_distance(p.v, c.v) AS distance
            FROM corpus c ORDER BY distance LIMIT {K}
        ) n
    """).fetchall()


def measure(calls, reference, size, runs):
    durations = {name: [] for name in calls}
    errors = {name: 0.0 for name in calls}
    for iteration in range(runs + 1):
        # Alternate order for the paired single-row vs batched join comparison.
        for name in (reversed(calls) if iteration % 2 else calls):
            rows, elapsed = timed(calls[name])
            actual = neighbors(rows, size)
            if actual.keys() != reference.keys():
                raise ValueError(f'Top-{K} ID sets differ from DuckDB at batch size {size}')
            error = max(abs(actual[key] - value) for key, value in reference.items())
            if error >= 1e-4:
                raise ValueError(f'Distance mismatch at batch size {size}: {error}')
            errors[name] = max(error, errors[name])
            durations[name].append(elapsed)
    return {name: dict(first_ms=ms[0], warm_median_ms=statistics.median(ms[1:]),
                       matched_pairs=len(reference), max_abs_error=errors[name])
            for name, ms in durations.items()}


def join_sql(table, scan_probes=False):
    return f"""
        SELECT left_id, right_id, distance
        FROM sirius_knn_join('{table}', 'v', 'corpus', 'v',
            metric => 'cosine', search_mode => 'exact', output_type => 'distance',
            {"probe_source => 'scan'," if scan_probes else ""}
            k => {K}, left_output_columns => ['id'], right_output_columns => ['id'])
    """


def benchmark(con, args):
    _, staging_ms = timed(lambda: stage(con, args.fixture))
    reference = {}
    report = dict(staging_ms=staging_ms, cpu_reference_ms={})
    for size in SIZES:
        rows, report['cpu_reference_ms'][size] = timed(lambda: cpu_reference(con, size))
        reference[size] = neighbors(rows, size)
    if args.cpu_only:
        report['reference_pairs'] = {size: len(pairs) for size, pairs in reference.items()}
        return report

    # Materialize the host probes before loading Sirius; the serial timings include Python binding.
    probes = con.execute('SELECT id, v FROM probe64 ORDER BY id').fetchall()
    singletons = [f'single_probe_{i}' for i, _ in probes]
    start = perf_counter()
    for (i, _), table in zip(probes, singletons):
        con.execute(f'CREATE TABLE {table} AS SELECT * FROM probe64 WHERE id = {i}')
    con.execute('CHECKPOINT')
    report['singleton_stage_ms'] = (perf_counter() - start) * 1000
    extension = str(args.extension.resolve(strict=True)).replace("'", "''")
    _, report['extension_load_ms'] = timed(lambda: con.execute(f"LOAD '{extension}'"))
    con.execute('SET gpu_execution = true')

    def pin(table):
        return con.execute(f"FROM pin_table(name => '{table}', tier => 'gpu', format => 'duckdb')").fetchall()

    _, report['corpus_pin_ms'] = timed(lambda: pin('corpus'))
    report['batch'] = {}
    for size in (64, 1, 8, 256):
        table = f'probe{size}'
        _, pin_ms = timed(lambda: pin(table))
        join = join_sql(table)
        calls = {'batch': lambda: con.execute(join).fetchall()}
        if size == 64:
            _, report['singleton_pin_ms'] = timed(lambda: [pin(t) for t in singletons])
            statements = [join_sql(t) for t in singletons]
            calls['singleton_joins'] = lambda: [r for sql in statements for r in con.execute(sql).fetchall()]
        result = measure(calls, reference[size], size, args.runs)
        report['batch'][size] = dict(probe_pin_ms=pin_ms, **result['batch'])
        if size == 64:
            report['singleton_joins64'] = result['singleton_joins']
            for t in singletons:
                con.execute(f"FROM unpin_table('{t}')").fetchall()
        con.execute(f"FROM unpin_table('{table}')").fetchall()

    single = f"""
        SELECT id, distance FROM sirius_knn_search('corpus', 'v', ?::FLOAT[{DIMS}],
            k => {K}, output_columns => ['id'], metric => 'cosine', use_index => false)
    """

    def serial():
        return [(probe, doc, dist) for probe, vec in probes
                for doc, dist in con.execute(single, [vec]).fetchall()]

    report['serial64'] = measure({'scalar_search': serial}, reference[64], 64, args.runs)['scalar_search']
    con.execute("FROM unpin_table('corpus')").fetchall()
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture', type=Path, required=True,
                        help='Directory produced by cuvs_batch --write-fixture')
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--cpu-only', action='store_true', help='Stage inputs and run only DuckDB exact references')
    mode.add_argument('--extension', type=Path, help='Path to the vector-join build of sirius.duckdb_extension')
    parser.add_argument('--runs', type=int, default=5, help='Number of timed GPU runs after the first call')
    args = parser.parse_args()
    if args.runs < 1:
        parser.error('runs must be positive')
    config = {'threads': 4, 'memory_limit': '4GB', 'allow_unsigned_extensions': bool(args.extension)}
    with tempfile.TemporaryDirectory() as tmp, duckdb.connect(str(Path(tmp) / 'fixture.duckdb'), config=config) as con:
        print(json.dumps(benchmark(con, args), indent=2))


if __name__ == '__main__':
    main()
