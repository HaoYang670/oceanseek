"""Measure OceanSeek CPU exact and HNSW cosine retrieval on the cuvs_batch fixture."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import sys
from time import perf_counter
import uuid

import numpy as np
import pymysql


DIMS, CORPUS_ROWS, QUERY_ROWS, K = 768, 32768, 256, 10
INDEX_DDL = ('CREATE VECTOR INDEX corpus_hnsw ON corpus (v) '
             'WITH (DISTANCE=COSINE, TYPE=HNSW, M=16, EF_CONSTRUCTION=200)')
LATERAL = (f'SELECT p.id, n.id, n.dist FROM probes p CROSS JOIN LATERAL '
           f'(SELECT c.id, COSINE_DISTANCE(c.v,p.v) AS dist FROM corpus c '
           f'ORDER BY dist, c.id LIMIT {K}) n WHERE p.id < %s')
EXACT = 'SELECT id, COSINE_DISTANCE(v,%s) AS dist FROM corpus ORDER BY dist, id LIMIT 10'
ANN = 'SELECT id, COSINE_DISTANCE(v,%s) AS dist FROM corpus ORDER BY dist APPROXIMATE LIMIT 10'


def fixture(path):
    arrays = []
    digest = hashlib.sha256()
    for name, rows in (('corpus.bin', CORPUS_ROWS), ('queries.bin', QUERY_ROWS)):
        filename = path / name
        if filename.stat().st_size != rows * DIMS * 4:
            raise ValueError(f'{filename} must contain {rows} x {DIMS} FP32 values')
        array = np.memmap(filename, dtype=np.float32, mode='r', shape=(rows, DIMS))
        digest.update(array)
        arrays.append(array)
    return arrays[0], arrays[1], digest.hexdigest()


def literal(row):
    # Nine significant decimal digits round-trip binary32 values.
    return '[' + ','.join(format(x, '.9g') for x in row.tolist()) + ']'


def setup(con, corpus, probes, digest, reuse):
    if reuse and not re.fullmatch(r'oceanseek_bench_[0-9a-f]{12}', reuse):
        raise ValueError('Expected --reuse-db NAME printed by a previous run')
    database = reuse or 'oceanseek_bench_' + uuid.uuid4().hex[:12]
    print(f'Fixture database: {database}', file=sys.stderr, flush=True)
    with con.cursor() as cur:
        if not reuse:
            cur.execute(f'CREATE DATABASE {database}')
        con.select_db(database)
        if reuse:
            cur.execute('SELECT sha256 FROM fixture_manifest')
            if cur.fetchall() != ((digest,),):
                raise ValueError('Fixture manifest does not match the local binary files')
            for table, rows in (('corpus', len(corpus)), ('probes', len(probes))):
                cur.execute(f'SELECT COUNT(*) FROM {table}')
                if cur.fetchone()[0] != rows:
                    raise ValueError(f'Unexpected row count in {table}')
            return database, {}
        start = perf_counter()
        for table, vectors in (('corpus', corpus), ('probes', probes)):
            cur.execute(f'CREATE TABLE {table} (id BIGINT PRIMARY KEY, v VECTOR({DIMS}) NOT NULL)')
            for first in range(0, len(vectors), 64):
                batch = [(first + offset, literal(row)) for offset, row in enumerate(vectors[first:first + 64])]
                cur.executemany(f'INSERT INTO {table} (id,v) VALUES (%s,%s)', batch)
            print(f'Loaded {len(vectors)} rows into {table}', file=sys.stderr, flush=True)
        loaded = perf_counter()
        cur.execute('CREATE TABLE fixture_manifest (sha256 CHAR(64) PRIMARY KEY)')
        cur.execute('INSERT INTO fixture_manifest VALUES (%s)', (digest,))
        return database, {'fixture_load_s': loaded - start}


def ensure_index(cur):
    cur.execute("SHOW INDEX FROM corpus WHERE Key_name='corpus_hnsw'")
    if cur.fetchall():
        return None
    print('Building cosine HNSW index', file=sys.stderr, flush=True)
    start = perf_counter()
    cur.execute(INDEX_DDL)
    return perf_counter() - start


def execute(cur, sql, params=()):
    cur.execute(sql, params)
    return cur.fetchall()


def compact_plan(plan):
    """Keep every physical operator and omit repeated vector constants from EXPLAIN."""
    plan = re.sub(r"'\[[0-9.eE,+\s-]+\]'", "'<FP32 vector>'", plan)
    tree, _, details = plan.partition('Outputs & filters:')
    if '|UNION ALL' in tree:
        # Every arm repeats the same scan details with another vector and query ID.
        flags = [line.strip() for line in details.splitlines() if 'use_batch=' in line]
        return '\n'.join([tree.rstrip(), *flags])
    return plan


def explain(cur, sql, params):
    rows = execute(cur, 'EXPLAIN BASIC ' + sql, params)
    return compact_plan('\n'.join(' '.join(str(cell) for cell in row) for row in rows))


def union_points(vectors, approximate):
    clause = 'ORDER BY dist APPROXIMATE' if approximate else 'ORDER BY dist,id'
    point = f'(SELECT %s AS qid,id,COSINE_DISTANCE(v,%s) AS dist FROM corpus {clause} LIMIT {K})'
    return ' UNION ALL '.join([point] * len(vectors)), tuple(item for pair in enumerate(vectors) for item in pair)


def reference(corpus, probes):
    # The normalized fixture is close to unit norm; account for its FP32 rounding.
    dots = probes @ corpus.T
    dots /= np.linalg.norm(corpus, axis=1)[None, :]
    dots /= np.linalg.norm(probes, axis=1)[:, None]
    distances = 1.0 - dots
    ids = np.argpartition(distances, K - 1, axis=1)[:, :K]
    return distances, [set(row.tolist()) for row in ids]


def verify(rows, distances, truth, exact):
    found = [set() for _ in truth]
    max_error = 0.
    for q, doc, distance in rows:
        if not 0 <= q < len(found) or not 0 <= doc < distances.shape[1] or doc in found[q]:
            raise ValueError(f'Unexpected pair ({q}, {doc})')
        if not math.isfinite(distance):
            raise ValueError(f'Nonfinite distance for ({q}, {doc})')
        found[q].add(doc)
        max_error = max(max_error, abs(distance - float(distances[q, doc])))
    hits = [len(actual & expected) for actual, expected in zip(found, truth)]
    if any(len(ids) > K for ids in found) or (exact and hits != [K] * len(truth)):
        raise ValueError(f'Unexpected top-{K} for a probe: {hits}')
    if max_error > 1e-4:
        raise ValueError(f'Distance error against the local FP32 fixture is {max_error}')
    return dict(returned=len(rows), recall_at_k=sum(hits) / (len(truth) * K),
                worst_probe_recall=min(hits) / K, max_abs_error=max_error)


def measure(work, runs, distances, truth, exact, first=None):
    batch_ms, query_ms, checks = [], [], []
    for i in range(runs + 1):
        if i == 0 and first is not None:
            rows, elapsed = first
            individual = []
        else:
            start = perf_counter()
            rows, individual = work()
            elapsed = 1000 * (perf_counter() - start)
        batch_ms.append(elapsed)
        checks.append(verify(rows, distances, truth, exact))
        if i:
            query_ms.extend(individual)
    result = dict(first_ms=batch_ms[0], warm_ms=batch_ms[1:], warm_median_ms=median(batch_ms[1:]),
                  recall_at_k=[c['recall_at_k'] for c in checks[1:]],
                  worst_probe_recall=min(c['worst_probe_recall'] for c in checks),
                  min_returned=min(c['returned'] for c in checks),
                  max_abs_error=max(c['max_abs_error'] for c in checks))
    if query_ms:
        result.update(single_request_median_ms=median(query_ms),
                      single_request_p95_ms=float(np.percentile(query_ms, 95)))
    return result


def connect(args, database=None):
    return pymysql.connect(host=args.host, port=args.port, user=args.user, password=os.getenv('OB_PASSWORD', ''),
                           database=database, autocommit=True, connect_timeout=10, read_timeout=900)


def point_queries(cur, sql, probes):
    result, durations = [], []
    for q, vector in probes:
        start = perf_counter()
        neighbors = execute(cur, sql, (vector,))
        durations.append(1000 * (perf_counter() - start))
        result.extend((q, doc, dist) for doc, dist in neighbors)
    return result, durations


def concurrent_points(args, database, sql, indexed_vectors, ef, distances, truth):
    # Each persistent session serves its own slice of the probes on one worker.
    with ExitStack() as stack:
        workers = []
        for worker in range(args.clients):
            con = stack.enter_context(connect(args, database))
            cur = stack.enter_context(con.cursor())
            cur.execute('SET SESSION ob_query_timeout=900000000')
            if ef is not None:
                cur.execute('SET SESSION ob_hnsw_ef_search=%s', (ef,))
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            workers.append((pool, cur, indexed_vectors[worker::args.clients]))

        def search():
            futures = [pool.submit(point_queries, cur, sql, subset) for pool, cur, subset in workers]
            results, durations = [], []
            for future in futures:
                rows, elapsed = future.result()
                results.extend(rows)
                durations.extend(elapsed)
            return results, durations

        return measure(search, args.runs, distances, truth, ef is None)


def parallel_lateral(cur, degree, runs, distances, truth):
    statement = LATERAL.replace('SELECT ', f'SELECT /*+ PARALLEL({degree}) */ ', 1)
    params = (len(truth),)
    plan = explain(cur, statement, params)
    if 'PX COORDINATOR' not in plan or not re.search(rf'\bdop\s*=\s*{degree}\b', plan, re.I):
        raise ValueError(f'EXPLAIN did not confirm requested degree {degree}:\n{plan}')
    result = measure(lambda: (execute(cur, statement, params), []), runs, distances, truth, True)
    return dict(degree=degree, plan=plan, **result)


def run(args):
    corpus, all_probes, sha = fixture(args.fixture)
    probes = all_probes[:args.probes]
    vectors = [literal(row) for row in probes]
    distances, truth = reference(corpus, probes)
    indexed_vectors = list(enumerate(vectors))
    with connect(args) as con, con.cursor() as cur:
        cur.execute('SET SESSION ob_query_timeout=900000000')
        database, setup_stats = setup(con, corpus, all_probes, sha, args.reuse_db)
        cur.execute('SELECT VERSION()')
        report = dict(database=database, version=cur.fetchone()[0], rows=len(corpus), probes=len(probes),
                      dims=DIMS, k=K, fixture_sha256=sha, **setup_stats)
        if args.sirius:
            def search_native_gpu():
                cur.execute("SELECT DBMS_VECTOR.SIRIUS_TOPK('probes','id','v','corpus','id','v',%s,%s)",
                            (len(probes), K))
                return json.loads(cur.fetchone()[0]), []

            report['sirius_native_sql'] = measure(search_native_gpu, args.runs, distances, truth, True)
            print('Native GPU SQL batch verified', file=sys.stderr, flush=True)
        build_s = ensure_index(cur) if args.ef_search else None
        if build_s is not None:
            report['hnsw_build_s'] = build_s
        report['table_ddl'] = execute(cur, 'SHOW CREATE TABLE corpus')[0][1]

        report['concurrent_clients'] = args.clients
        report['client_threads_env'] = {v: os.getenv(v) for v in ('OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS')}
        try:
            units = execute(cur, 'SELECT min_cpu, max_cpu, memory_size FROM oceanbase.GV$OB_UNITS '
                                 'WHERE tenant_id = EFFECTIVE_TENANT_ID()')
            report['tenant_units'] = [dict(min_cpu=float(lo), max_cpu=float(hi), memory_bytes=int(mem))
                                      for lo, hi, mem in units]
        except pymysql.MySQLError as exc:
            report['tenant_units_unavailable'] = str(exc)

        report['exact_plan'] = explain(cur, EXACT, (vectors[0],))
        report['exact_serial'] = measure(lambda: point_queries(cur, EXACT, indexed_vectors),
                                         args.runs, distances, truth, True)
        if args.clients > 1:
            report['exact_concurrent'] = concurrent_points(args, database, EXACT, indexed_vectors,
                                                           None, distances, truth)
        print('Exact serial verified', file=sys.stderr, flush=True)
        # Try one server-side relational batch. A UNION ALL retains each query's own LIMIT
        # on builds without a correlated lateral top-k.
        statement, params = LATERAL, (len(probes),)
        try:
            plan = explain(cur, statement, params)
            start = perf_counter()
            initial = execute(cur, statement, params)
            initial_ms = 1000 * (perf_counter() - start)
        except pymysql.MySQLError as exc:
            if exc.args[0] not in (1054, 1064, 1235, 4007):
                raise
            report['lateral_error'] = str(exc)
            statement, params = union_points(vectors, approximate=False)
            plan = explain(cur, statement, params)
            start = perf_counter()
            initial = execute(cur, statement, params)
            initial_ms = 1000 * (perf_counter() - start)
        report['exact_batch_shape'] = 'union_all' if 'lateral_error' in report else 'lateral'
        report['exact_batch_plan'] = plan
        report['exact_batch'] = measure(lambda: (execute(cur, statement, params), []),
                                        args.runs, distances, truth, True, first=(initial, initial_ms))
        print('Exact SQL batch verified', file=sys.stderr, flush=True)
        if args.parallel_degree:
            report['exact_parallel_lateral'] = parallel_lateral(cur, args.parallel_degree, args.runs, distances, truth)
        report['hnsw'] = []
        for ef in args.ef_search:
            cur.execute('SET SESSION ob_hnsw_ef_search=%s', (ef,))
            cur.execute('SELECT @@ob_hnsw_ef_search')
            if int(cur.fetchone()[0]) != ef:
                raise ValueError(f'Unexpected ob_hnsw_ef_search for {ef}')
            plan = explain(cur, ANN, (vectors[0],))
            if not re.search(r'VECTOR INDEX[^\n]*SCAN', plan, re.IGNORECASE):
                raise ValueError('Missing HNSW index scan in EXPLAIN BASIC:\n' + plan)
            result = measure(lambda: point_queries(cur, ANN, indexed_vectors), args.runs,
                             distances, truth, False)
            if args.clients > 1:
                result['concurrent'] = concurrent_points(args, database, ANN, indexed_vectors, ef, distances, truth)
            if args.ann_batch_ef == ef:
                batch_sql, batch_args = union_points(vectors, approximate=True)
                batch_plan = explain(cur, batch_sql, batch_args)
                scans = re.findall(r'VECTOR INDEX[^\n]*SCAN', batch_plan, re.IGNORECASE)
                if len(scans) != len(probes):
                    raise ValueError(f'Expected one HNSW scan per probe in UNION ALL, found {len(scans)}')
                batch = measure(lambda: (execute(cur, batch_sql, batch_args), []), args.runs,
                                distances, truth, False)
                result['union_batch'] = dict(plan=batch_plan, **batch)
            report['hnsw'].append(dict(ef_search=ef, plan=plan, **result))
            print(f"HNSW ef_search={ef}: recall={min(result['recall_at_k']):.4f}", file=sys.stderr, flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture', type=Path, required=True, help='Output of cuvs_batch --write-fixture')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=2881)
    parser.add_argument('--user', required=True, help='MySQL-mode tenant user; supply password via OB_PASSWORD')
    parser.add_argument('--reuse-db', help='Reuse a benchmark-created database with the same fixture manifest')
    parser.add_argument('--runs', type=int, default=5, help='Warm repetitions after one initial run')
    parser.add_argument('--clients', type=int, default=1, help='Also measure this many concurrent point-query clients')
    parser.add_argument('--parallel-degree', type=int, help='Also time a LATERAL batch with this parallel hint')
    parser.add_argument('--probes', type=int, default=64)
    parser.add_argument('--ann-batch-ef', type=int, help='Also measure one UNION ALL of indexed searches at this ef')
    parser.add_argument('--ef-search', type=int, nargs='*', default=[64, 256, 1024],
                        help='HNSW settings; pass without values for an exact-only run')
    parser.add_argument('--sirius', action='store_true',
                        help='Also measure default, strict GPU SQL on a Sirius-enabled observer')
    args = parser.parse_args()
    if not 1 <= args.probes <= QUERY_ROWS or args.runs < 1 or not all(K <= ef <= 160000 for ef in args.ef_search):
        parser.error('probes must be 1..256, runs must be positive, and ef_search must be 10..160000')
    if not 1 <= args.clients <= args.probes:
        parser.error('clients must be between 1 and the number of probes')
    if args.sirius and (args.probes > 128 or args.probes * K > 960):
        parser.error('SIRIUS_TOPK supports up to 128 probes and 960 returned pairs')
    if args.parallel_degree is not None and args.parallel_degree < 2:
        parser.error('parallel-degree must be at least 2')
    if args.ann_batch_ef is not None and args.ann_batch_ef not in args.ef_search:
        parser.error('ann-batch-ef must be present in ef-search')
    print(json.dumps(run(args), indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
