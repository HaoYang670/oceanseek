"""Time a scaled 18D upstream fixture through native OceanSeek SQL.

Input files contain little-endian, row-major FP32 coordinates from the upstream
generator. Documents use row number + 1 as their primary key. The query matrix
is exactly the 1,000 original upstream queries. A unique native table pair is
dropped on exit. Load and input/oracle checks are outside query timers.
"""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
from statistics import median
import sys
import tempfile
import uuid

import mariadb
import numpy as np
import orjson

from upstream_cold_search import lateral_sql
from upstream_freeze_search import COUNT, DIMS, gpu_batch_loop, timed, verify_top1_rows


def binary_prefix(path, rows):
    if path.stat().st_size < rows * DIMS * 4:
        raise ValueError(f'Incomplete FP32 fixture for {rows} rows: {path}')
    return np.memmap(path, dtype='<f4', mode='r', shape=(rows, DIMS))


def vector_literals(matrix):
    for first in range(0, len(matrix), 1024):
        yield [orjson.dumps(row, option=orjson.OPT_SERIALIZE_NUMPY)
               for row in np.asarray(matrix[first:first + 1024])]


def load_inserts(cur, table, key, matrix, first_id):
    # Text multi-insert works with clients that cannot bind a native VECTOR.
    insert = f'INSERT INTO {table} ({key}, embedding) VALUES '.encode()
    next_id = first_id
    for literals in vector_literals(matrix):
        records = [b'(' + str(i).encode() + b",'" + literal + b"')" for i, literal in enumerate(literals, next_id)]
        cur.execute((insert + b','.join(records)).decode('ascii'))
        next_id += len(literals)


def load_local(args, table, key, matrix, first_id):
    import pymysql
    # Upload an entirely client-side TSV, enabling LOCAL only on this load connection.
    with tempfile.NamedTemporaryFile(prefix='oceanseek-scale-', suffix='.tsv') as tsv:
        next_id = first_id
        for literals in vector_literals(matrix):
            tsv.writelines(str(i).encode() + b'|' + literal + b'\n' for i, literal in enumerate(literals, next_id))
            next_id += len(literals)
        tsv.flush()
        with pymysql.connect(host=args.host, port=args.port, user=args.user, database=args.database,
                             password=os.getenv('OB_PASSWORD', ''), autocommit=True, local_infile=True,
                             read_timeout=args.timeout_s + 30) as conn, conn.cursor() as cur:
            cur.execute(f'SET ob_query_timeout={args.timeout_s * 1000000}, ob_trx_timeout={args.timeout_s * 1000000}')
            cur.execute(f"LOAD DATA LOCAL INFILE %s INTO TABLE {table} FIELDS TERMINATED BY '|' "
                        f"LINES TERMINATED BY '\\n' ({key},embedding)", (tsv.name,))


def verify_input(ps, table, key, matrix, first_id, scn):
    cols = ','.join(f'ELEMENT_AT(embedding,{i + 1})' for i in range(DIMS))
    for first in range(0, len(matrix), 8192):
        end = min(first + 8192, len(matrix))
        query = (f'SELECT {key},{cols} FROM {table} AS OF SNAPSHOT {scn} '
                 f'WHERE {key} >= ? AND {key} < ? ORDER BY {key}')
        ps.execute(query, (first + first_id, end + first_id))
        rows = ps.fetchall()
        keys = np.fromiter((r[0] for r in rows), dtype=np.int64, count=len(rows))
        coords = np.asarray([r[1:] for r in rows], dtype='<f4')
        if (not np.array_equal(keys, np.arange(first + first_id, end + first_id)) or
                not np.array_equal(coords.view('<u4'), matrix[first:end].view('<u4'))):
            raise ValueError(f'Native table differs from FP32 source in [{first},{end})')


def blocked_oracle(docs, queries):
    q = queries.astype('f8')
    q /= np.linalg.norm(q, axis=1)[:, None]
    best = np.full(len(q), -np.inf)
    ids = np.empty(len(q), dtype=np.int64)
    for first in range(0, len(docs), 8192):
        d = docs[first:first + 8192].astype('f8')
        d /= np.linalg.norm(d, axis=1)[:, None]
        scores = q @ d.T
        idx = scores.argmax(axis=1)
        local = scores[np.arange(len(q)), idx]
        changed = local > best
        best[changed] = local[changed]
        ids[changed] = idx[changed] + first + 1
    return ids, 1 - best


def verify(rows, expected, best, docs, queries):
    # Near the first-place boundary different floating-point accumulations
    # can choose different IDs. Retain true FP64 top-1 recall and any such
    # distances; never silently accept an incorrect distant neighbor.
    if len(rows) != len(queries) or [r[0] for r in rows] != list(range(len(queries))):
        raise ValueError('Expected one result per probe in input order')
    ids = np.asarray([r[1] for r in rows], dtype=np.int64)
    if (ids < 1).any() or (ids > len(docs)).any():
        raise ValueError('Unknown document ID')
    q = queries.astype('f8')
    d = docs[ids - 1].astype('f8')
    actual = 1 - np.einsum('ij,ij->i', q, d) / (np.linalg.norm(q, axis=1) * np.linalg.norm(d, axis=1))
    error = verify_top1_rows(rows, ids, actual, 'native scale')
    deficit = float(np.max(np.maximum(actual - best, 0)))
    if deficit > 2e-5:
        raise ValueError(f'Winning score differs from FP64 oracle by {deficit}')
    return {'exact_fp64_ids': int(np.count_nonzero(ids == expected)),
            'max_returned_distance_error': error, 'max_top1_distance_gap': deficit}


def run(args):
    docs, queries = binary_prefix(args.corpus, args.rows), binary_prefix(args.queries, COUNT)
    prior = json.loads(Path(__file__).with_name('upstream-call-count-results.json').read_text())['sql_sweep']
    doc_hash = sha256(docs).hexdigest()
    query_hash = sha256(queries).hexdigest()
    if (sha256(docs[:COUNT]).hexdigest() != prior['corpus_f32_sha256'] or
            query_hash != prior['probes_f32_sha256']):
        raise ValueError('The original 1,000-by-18 fixture prefix must match byte-for-byte')
    (expected, distances), oracle_ms = timed(lambda: blocked_oracle(docs, queries))
    report = {'documents': args.rows, 'dimension': DIMS, 'queries': COUNT, 'top_k': 1,
              'corpus_bytes': docs.nbytes, 'corpus_sha256': doc_hash, 'queries_sha256': query_hash,
              'corpus_ids': 'physical row + 1', 'load_method': args.load_method, 'all_native_input_coordinates_verified': False,
              'oracle': 'Exhaustive, chunked FP64 cosine over every query and document.', 'oracle_ms': oracle_ms}
    tag = uuid.uuid4().hex[:12]
    table, probe = 'scale_docs_' + tag, 'scale_probe_' + tag
    with ExitStack() as stack:
        con = stack.enter_context(mariadb.connect(host=args.host, port=args.port, user=args.user,
                                  password=os.getenv('OB_PASSWORD', ''), database=args.database, autocommit=True))
        cur = stack.enter_context(con.cursor())
        ps = stack.enter_context(con.cursor(binary=True))
        cur.execute(f'SET ob_query_timeout={args.timeout_s * 1000000}')
        cur.execute('SELECT VERSION()')
        report['server'] = cur.fetchone()[0]

        # Drop only tables bearing the unique tag generated by this process.
        def stage(table, key, matrix, first_id):
            cur.execute(f'CREATE TABLE {table} ({key} BIGINT PRIMARY KEY, embedding VECTOR({DIMS}) NOT NULL)')
            stack.callback(cur.execute, f'DROP TABLE {table}')
            if args.load_method == 'local' and len(matrix) > COUNT:
                return timed(lambda: load_local(args, table, key, matrix, first_id))[1]
            return timed(lambda: load_inserts(cur, table, key, matrix, first_id))[1]

        report['load_corpus_ms'] = stage(table, 'c1', docs, 1)
        report['load_probes_ms'] = stage(probe, 'qid', queries, 0)
        print(f'Loaded {len(docs)} native documents and {len(queries)} probes', file=sys.stderr, flush=True)
        cur.execute('SELECT CURRENT_SCN()')
        scn = int(cur.fetchone()[0])
        for t, key, arr, first in [(table, 'c1', docs, 1), (probe, 'qid', queries, 0)]:
            verify_input(ps, t, key, arr, first, scn)
        report['all_native_input_coordinates_verified'] = True
        print('Verified native FP32 source and query rows', file=sys.stderr, flush=True)

        def pin():
            ps.execute("SELECT DBMS_VECTOR.SIRIUS_PIN(?,'c1','embedding',?)", (table, scn))
            return int(ps.fetchone()[0])

        handle, report['pin_ms'] = timed(pin)

        def release():
            ps.execute('SELECT DBMS_VECTOR.SIRIUS_UNPIN(?)', (handle,))
            if ps.fetchone()[0] != 1:
                raise RuntimeError('Unexpected unpin result')

        stack.callback(release)
        search, _, report['query_payload_bytes'] = gpu_batch_loop(ps, handle, queries, COUNT)

        def measure(work, runs):
            checks = []
            samples = []
            for _ in range(runs + 1):
                rows, elapsed = timed(work)
                checks.append(verify(rows, expected, distances, docs, queries))
                samples.append(elapsed)
            return {'first_ms': samples[0], 'warm_ms': samples[1:], 'warm_median_ms': median(samples[1:]),
                    'checks': checks}

        report['gpu_single_sql'] = measure(search, args.gpu_runs)
        print('Native GPU sweeps complete', file=sys.stderr, flush=True)
        if args.cpu_runs:
            sql = lateral_sql(table, probe)
            cur.execute('EXPLAIN BASIC ' + sql)
            plan = '\n'.join(str(r[0]) for r in cur.fetchall()).split('Outputs & filters:')[0].strip()
            if not all(op in plan for op in ('NESTED-LOOP JOIN', 'TOP-N SORT', 'TABLE FULL SCAN')):
                raise RuntimeError('Unexpected native exact CPU execution plan: ' + plan)

            def cpu():
                cur.execute(sql)
                return cur.fetchall()

            report['cpu_single_sql'] = measure(cpu, args.cpu_runs)
            report['cpu_single_sql']['plan'] = plan.replace(table, 'documents').replace(probe, 'probes')
    return report


if __name__ == '__main__':
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, default=2881)
    ap.add_argument('--database', required=True)
    ap.add_argument('--user', required=True)
    ap.add_argument('--corpus', required=True, type=Path)
    ap.add_argument('--queries', required=True, type=Path)
    ap.add_argument('--rows', required=True, type=int)
    ap.add_argument('--load-method', choices=('insert', 'local'), default='insert',
                    help='Use per-batch SQL INSERT or LOAD DATA LOCAL INFILE for the corpus')
    ap.add_argument('--gpu-runs', type=int, default=5)
    ap.add_argument('--cpu-runs', type=int, default=0)
    ap.add_argument('--timeout-s', type=int, default=600)
    args = ap.parse_args()
    if args.rows < COUNT or args.gpu_runs < 1 or args.cpu_runs < 0 or args.timeout_s < 1:
        ap.error('Expected rows >= 1,000, positive GPU runs/timeout, and nonnegative CPU runs')
    print(json.dumps(run(args), indent=2, allow_nan=False))
