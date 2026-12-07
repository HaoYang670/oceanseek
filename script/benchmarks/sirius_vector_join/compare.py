"""Compare exact per-probe OceanSeek SQL with one Sirius vector join on the same snapshot."""

import argparse
import json
import math
import os
import tempfile
from collections import defaultdict
from pathlib import Path
from time import perf_counter

import duckdb
import pyarrow as pa
import pymysql


def stage(source, dest, name, dims, metric):
    """Read only the two benchmark relations. Accept a common filter via an OceanSeek view."""
    dest.execute(f'CREATE TABLE {name} (id BIGINT PRIMARY KEY, vec FLOAT[{dims}] NOT NULL)')
    count = 0
    with source.cursor(pymysql.cursors.SSCursor) as rows:
        # Widen each coordinate before text formatting. MySQL-mode vector output uses FLT_DIG.
        rows.execute(f"""
            SELECT d.id, CONCAT('[', ARRAY_TO_STRING(
                       ARRAY_MAP(i -> CAST(ELEMENT_AT(d.vec, i) AS DOUBLE),
                                 ARRAY_RANGE(1, ARRAY_LENGTH(d.vec) + 1)), ','), ']')
            FROM sirius_bench_{name} d WHERE d.vec IS NOT NULL
        """)
        while batch := rows.fetchmany(1024):
            ids, packed = zip(*batch)
            decoded = [json.loads(v) for v in packed]
            for key, vec in zip(ids, decoded):
                if len(vec) != dims or not all(math.isfinite(v) for v in vec):
                    raise ValueError(f'Invalid dense FLOAT[{dims}] in {name} at id {key}')
                if metric == 'cosine' and not any(vec):
                    raise ValueError(f'Cosine distance is undefined for {name} at id {key}')
            vectors = pa.array(decoded, type=pa.list_(pa.float32(), dims))
            chunk = pa.table({'id': pa.array(ids, type=pa.int64()), 'vec': vectors})
            dest.register('input_chunk', chunk)
            dest.execute(f'INSERT INTO {name} SELECT id, vec FROM input_chunk')
            count += len(ids)
    return count


def native_query(metric, approximate=False):
    ordering = 'dist APPROXIMATE' if approximate else 'dist, id'
    return (f'SELECT id, {metric}_distance(vec, %s) AS dist FROM sirius_bench_corpus '
            f'WHERE vec IS NOT NULL ORDER BY {ordering} LIMIT %s')


def native_search(source, probes, k, metric, approximate=False):
    result = []
    query = native_query(metric, approximate)
    with source.cursor() as cur:
        for probe_id, vec in probes:
            cur.execute(query, (json.dumps(vec, allow_nan=False), k))
            result.extend((probe_id, doc_id, float(dist)) for doc_id, dist in cur)
    return result


def compare(native, joined):
    def by_probe(rows):
        groups = defaultdict(dict)
        for probe_id, doc_id, dist in rows:
            if doc_id in groups[probe_id] or not math.isfinite(dist):
                raise ValueError(f'Duplicate neighbor or undefined distance for probe {probe_id}')
            groups[probe_id][doc_id] = dist
        return groups

    expected, actual = by_probe(native), by_probe(joined)
    if expected.keys() != actual.keys():
        raise ValueError('Probe IDs differ')
    for probe_id, neighbors in expected.items():
        found = actual[probe_id]
        if neighbors.keys() != found.keys():
            raise ValueError(f'Top-k IDs differ for probe {probe_id}. Check cutoff ties and input precision.')
        if any(not math.isclose(dist, found[i], abs_tol=2e-5, rel_tol=2e-5)
               for i, dist in neighbors.items()):
            raise ValueError(f'Distance mismatch for probe {probe_id}')


def run(args, source, dest):
    extension = str(args.extension.resolve(strict=True)).replace("'", "''")
    dest.execute(f"LOAD '{extension}'")
    dest.execute('SET gpu_execution = false')
    with source.cursor() as cur:
        cur.execute('SET SESSION ob_query_timeout=%s', (args.query_timeout_seconds * 1_000_000,))
        cur.execute('SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ')
        cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
    start = perf_counter()
    corpus = stage(source, dest, 'corpus', args.dims, args.metric)
    corpus_staged = perf_counter()
    probes = stage(source, dest, 'probes', args.dims, args.metric)
    probes_staged = perf_counter()
    if min(corpus, probes) == 0:
        raise ValueError('Both benchmark relations need at least one eligible vector')
    dest.execute('CHECKPOINT')
    staged = perf_counter()
    probe_rows = dest.execute('SELECT id, vec FROM probes ORDER BY id').fetchall()
    dest.execute('SET gpu_execution = true')
    pins_ms = {}
    for name in ('corpus', 'probes'):
        before = perf_counter()
        dest.execute(f"SELECT * FROM pin_table(name => '{name}', tier => 'gpu', format => 'duckdb')").fetchall()
        pins_ms[name] = 1000 * (perf_counter() - before)
    join = f"""
        SELECT left_id, right_id, distance
        FROM sirius_knn_join('probes', 'vec', 'corpus', 'vec',
            metric => '{args.metric}', output_type => 'distance', search_mode => 'exact',
            join_mode => 'per-row', k => {args.k},
            left_output_columns => ['id'], right_output_columns => ['id'])
    """
    gpu_ms, native_ms, ann_ms, ann_recall = [], [], [], []
    if args.ann:
        with source.cursor() as cur:
            cur.execute('EXPLAIN ' + native_query(args.metric, approximate=True),
                        (json.dumps(probe_rows[0][1]), args.k))
            ann_plan = cur.fetchall()
    for _ in range(args.runs):
        before = perf_counter()
        joined = dest.execute(join).fetchall()
        gpu_ms.append((perf_counter() - before) * 1000)
        before = perf_counter()
        native = native_search(source, probe_rows, args.k, args.metric)
        native_ms.append((perf_counter() - before) * 1000)
        if len(native) != probes * min(corpus, args.k):
            raise ValueError('Unexpected OceanSeek result count')
        compare(native, joined)
        if args.ann:
            before = perf_counter()
            ann = native_search(source, probe_rows, args.k, args.metric, approximate=True)
            ann_ms.append((perf_counter() - before) * 1000)
            truth = {(p, i) for p, i, _ in native}
            ann_recall.append(len(truth.intersection((p, i) for p, i, _ in ann)) / len(truth))
    stage_ms = 1000 * (staged - start)
    report = dict(corpus=corpus, probes=probes, dims=args.dims, k=args.k, metric=args.metric,
                  corpus_export_stage_ms=1000 * (corpus_staged - start),
                  probe_export_stage_ms=1000 * (probes_staged - corpus_staged),
                  checkpoint_ms=1000 * (staged - probes_staged), pin_ms=pins_ms,
                  first_batch_with_staging_ms=stage_ms + sum(pins_ms.values()) + gpu_ms[0],
                  sirius_join_ms=gpu_ms, oceanseek_sequential_ms=native_ms,
                  matched_pairs=len(native))
    if args.ann:
        report.update(oceanseek_approximate_ms=ann_ms, recall_at_k=ann_recall,
                      oceanseek_approximate_plan=ann_plan)
    print(json.dumps(report, indent=2, default=str))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=2881)
    parser.add_argument('--user', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--extension', type=Path, required=True)
    parser.add_argument('--dims', type=int, required=True)
    parser.add_argument('--k', type=int, default=10)
    parser.add_argument('--runs', type=int, default=5)
    parser.add_argument('--query-timeout-seconds', type=int, default=600,
                        help='OceanSeek session timeout per statement, including full snapshot export')
    parser.add_argument('--metric', choices=('cosine', 'l2'), default='cosine')
    parser.add_argument('--ann', action='store_true',
                        help='Also time APPROXIMATE LIMIT and report recall and the OceanSeek plan')
    args = parser.parse_args()
    if min(args.dims, args.k, args.runs, args.query_timeout_seconds) < 1:
        parser.error('dims, k, runs and query timeout must be positive')
    with tempfile.TemporaryDirectory() as tmp, pymysql.connect(
        host=args.host, port=args.port, user=args.user, password=os.environ.get('OB_PASSWORD', ''),
        database=args.database,
    ) as source, duckdb.connect(str(Path(tmp) / 'join.duckdb'),
                                config={'allow_unsigned_extensions': 'true'}) as dest:
        run(args, source, dest)


if __name__ == '__main__':
    main()
