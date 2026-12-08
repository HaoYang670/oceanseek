"""Time exact cosine SQL on the same GPU-resident snapshot in Sirius and OceanSeek.

--engine both uses an existing oceanseek_cpu.py fixture database. It creates its
own probe tables, verifies their vectors and the corpus at the pin SCN against
the direct inputs, and drops the probe tables on exit.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
from statistics import median
from struct import pack
import tempfile
from time import perf_counter_ns
import uuid

import numpy as np

from sirius_sql import DIMS, K, join_sql


HISTORICAL_64_MS = 2.2714649994668434


def timed(fn, *args):
    start = perf_counter_ns()
    result = fn(*args)
    return result, (perf_counter_ns() - start) / 1e6


def inputs(path, count, seed):
    def read(name, rows):
        file = path / name
        if file.stat().st_size != rows * DIMS * 4:
            raise ValueError(f'Expected {rows} x {DIMS} FP32 values in {file}')
        return np.memmap(file, dtype='<f4', mode='r', shape=(rows, DIMS))

    corpus, original = read('corpus.bin', 32768), read('queries.bin', 256)
    probes = np.empty((count, DIMS), dtype=np.float32)
    retained = min(len(original), count)
    probes[:retained] = original[:retained]
    if count > retained:
        rng = np.random.Generator(np.random.PCG64(seed))
        extra = rng.standard_normal((count - retained, DIMS), dtype=np.float32)
        extra /= np.linalg.norm(extra, axis=1, keepdims=True)
        probes[retained:] = extra
    return corpus, probes


def reference(corpus, probes, batch):
    # Rank using FP64 so float32 accumulation differences cannot change the oracle.
    docs = corpus.astype(np.float64)
    docs /= np.linalg.norm(docs, axis=1, keepdims=True)
    answers = []
    for first in range(0, len(probes), batch):
        qs = probes[first:first + batch].astype(np.float64)
        qs /= np.linalg.norm(qs, axis=1, keepdims=True)
        scores = 1 - qs @ docs.T
        ids = np.argpartition(scores, K - 1, axis=1)[:, :K]
        answers.append({(first + q, int(i)): float(scores[q, i])
                        for q, neighbors in enumerate(ids) for i in neighbors})
    return answers


def verify(rows, expected, ordered=False):
    found = {(q, i): d for q, i, d in rows}
    if len(found) != len(rows) or found.keys() != expected.keys():
        missing = list(expected.keys() - found.keys())[:5]
        unexpected = list(found.keys() - expected.keys())[:5]
        raise ValueError(f'Neighbor IDs differ or duplicate: missing={missing}, unexpected={unexpected}')
    errors = [abs(float(found[key]) - dist) for key, dist in expected.items()]
    if not all(math.isfinite(d) and d <= 2e-5 for d in errors):
        raise ValueError('Nonfinite distance or absolute error above 2e-5')
    if ordered:
        # These fixtures submit probes in ascending signed-ID order.
        keys = [(q, d, i) for q, i, d in rows]
        if any(left > right for left, right in zip(keys, keys[1:])):
            raise ValueError('Expected probe groups ordered by returned distance and signed document ID')
    return max(errors)


def summary(samples):
    return {'ms': samples, 'median_ms': median(samples),
            'p95_ms': float(np.percentile(samples, 95))}


def native_cpu(args, probes, answers, scn):
    """Four persistent native OceanSeek workers, all reading the GPU corpus snapshot."""
    import mariadb
    from oceanseek_cpu import EXACT, literal, point_queries

    with ExitStack() as stack:
        workers = []
        for _ in range(4):
            con = stack.enter_context(mariadb.connect(host=args.host, port=args.port, user=args.user,
                                      password=os.environ.get('OB_PASSWORD', ''), database=args.database,
                                      autocommit=True))
            cur = stack.enter_context(con.cursor())
            cur.execute('SET ob_query_timeout=600000000')
            workers.append((stack.enter_context(ThreadPoolExecutor(max_workers=1)), cur))
        if scn is None:
            cur.execute('SELECT CURRENT_SCN()')
            scn = int(cur.fetchone()[0])
        sql = EXACT.replace('FROM corpus ', f'FROM corpus AS OF SNAPSHOT {scn} ')
        cur.execute('EXPLAIN BASIC ' + sql, (literal(probes[0]),))
        plan = '\n'.join(str(row[0]) for row in cur.fetchall()).split('Outputs & filters:')[0].strip()
        if 'TABLE FULL SCAN' not in plan or 'TOP-N SORT' not in plan:
            raise ValueError(f'Expected a native exact top-k scan, got {plan}')

        def batch(idx):
            first = idx * args.batch
            requests = [(first + j, literal(row)) for j, row in enumerate(probes[first:first + args.batch])]
            futures = [pool.submit(point_queries, cursor, sql, requests[i::4])
                       for i, (pool, cursor) in enumerate(workers)]
            chunks = [f.result() for f in futures]
            return [hit for hits, _ in chunks for hit in hits], [t for _, times in chunks for t in times]

        (rows, _), first_ms = timed(batch, 0)
        error = verify(rows, answers[0])
        first_new = 1 + args.warmups + args.runs + args.fresh_runs
        times, point_times = [], []
        for idx in range(first_new, first_new + args.cpu_windows):
            (rows, individual), ms = timed(batch, idx)
            times.append(ms)
            point_times.extend(individual)
            error = max(error, verify(rows, answers[idx]))
    return dict(scn=scn, concurrent_clients=len(workers), first_batch_ms=first_ms,
                first_new_probe_id=first_new * args.batch, new_from_client=summary(times),
                individual_query_median_ms=median(point_times),
                individual_query_p95_ms=float(np.percentile(point_times, 95)),
                verified_pairs_per_call=args.batch * K, max_abs_error=error, plan=plan,
                timing='Includes formatting 64 fresh vectors, dispatching 64 SQL queries and fetching all triples.')


def direct(args, stack, corpus, probes, report):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    tmp = stack.enter_context(tempfile.TemporaryDirectory())
    db = stack.enter_context(duckdb.connect(str(Path(tmp) / 'direct.duckdb'), config={
        'threads': 4, 'memory_limit': '4GB', 'allow_unsigned_extensions': 'true'}))
    report['duckdb_version'] = duckdb.__version__
    report['pyarrow_version'] = pa.__version__

    def arrow_table(matrix, first):
        values = pa.FixedSizeListArray.from_arrays(pa.array(matrix.reshape(-1)), DIMS)
        return pa.table({'id': np.arange(first, first + len(matrix), dtype=np.int64), 'v': values})

    def table(name, matrix, first):
        db.register('input_rows', arrow_table(matrix, first))
        try:
            db.execute(f'CREATE TABLE {name} AS SELECT id,v::FLOAT[{DIMS}] AS v FROM input_rows')
        finally:
            db.unregister('input_rows')

    resident_batches = 1 + args.warmups + args.runs
    names = [f'probe_{i}' for i in range(resident_batches + args.fresh_runs)]
    _, report['stage_corpus_ms'] = timed(table, 'corpus', corpus, 0)
    start = perf_counter_ns()
    for idx, name in enumerate(names):
        first = idx * args.batch
        table(name, probes[first:first + args.batch], first)
        if idx >= resident_batches:
            table(f'fresh_pin_{idx}', probes[first:first + args.batch], first)
    report['stage_probe_tables_ms'] = (perf_counter_ns() - start) / 1e6
    _, report['checkpoint_ms'] = timed(db.execute, 'CHECKPOINT')
    extension = str(args.extension.resolve(strict=True)).replace("'", "''")
    _, report['load_extension_ms'] = timed(db.execute, f"LOAD '{extension}'")
    db.execute('SET gpu_execution=true')

    def pin(name):
        db.execute(f"FROM pin_table(name => '{name}',tier => 'gpu',format => 'duckdb')").fetchall()

    _, report['pin_corpus_ms'] = timed(pin, 'corpus')
    report['pin_probe_tables_ms'] = [timed(pin, name)[1] for name in names[:resident_batches]]
    statements = [join_sql(name, scan_probes=idx >= resident_batches)
                  for idx, name in enumerate(names)]
    report['resident_execution'] = 'direct SELECT'
    if args.prepare_direct:
        prep_ms = []
        for idx in range(resident_batches):
            query = statements[idx].replace("'", "''")
            label = f'join_{idx}'
            _, ms = timed(db.execute, f"PREPARE {label} AS SELECT * FROM gpu_execution('{query}')")
            prep_ms.append(ms)
            statements[idx] = f'EXECUTE {label}'
        report['prepare_pinned_joins_ms'] = prep_ms
        report['resident_execution'] = 'EXECUTE of prepared gpu_execution(join SQL)'

    def search(idx):
        return db.execute(statements[idx]).fetchall()

    client_path = None
    client_times = report['new_client_phases_ms'] = {'parquet_write': [], 'join_fetch': []}

    def client(idx):
        nonlocal client_path
        start = perf_counter_ns()
        first = idx * args.batch
        client_path = Path(tmp) / f'client_{idx}.parquet'
        pq.write_table(arrow_table(probes[first:first + args.batch], first), client_path,
                       compression=None, use_dictionary=False)
        written = perf_counter_ns()
        file = str(client_path).replace("'", "''")
        rows = db.execute(f"""
            SELECT left_id,right_id,distance FROM sirius_knn_join_rel(
                (SELECT id,v::FLOAT[{DIMS}] AS v FROM read_parquet('{file}')),
                'v','corpus','v',metric => 'cosine',search_mode => 'exact',
                output_type => 'distance',k => {K},left_output_columns => ['id'],right_output_columns => ['id'])
        """).fetchall()
        client_times['parquet_write'].append((written - start) / 1e6)
        client_times['join_fetch'].append((perf_counter_ns() - written) / 1e6)
        return rows

    def release():
        client_path.unlink(missing_ok=True)

    pinned_name = None

    def pin_and_join(idx):
        nonlocal pinned_name
        name = f'fresh_pin_{idx}'
        pin(name)
        pinned_name = name
        return db.execute(join_sql(name)).fetchall()

    def unpin_fresh():
        nonlocal pinned_name
        if pinned_name is not None:
            db.execute(f"FROM unpin_table('{pinned_name}')").fetchall()
            pinned_name = None

    return {'resident': (search, None), 'new_from_sql_table': (search, None),
            'new_from_client': (client, release), 'new_sql_table_pin_join': (pin_and_join, unpin_fresh)}


def observer(args, stack, corpus, probes, report):
    import mariadb
    import orjson
    from oceanseek_binary import BinarySession
    from oceanseek_cpu import literal

    password = os.environ.get('OB_PASSWORD', '')
    con = stack.enter_context(mariadb.connect(host=args.host, port=args.port, user=args.user,
                              password=password, database=args.database, autocommit=True))
    if not type(con).__module__.startswith('mariadb_binary.'):
        raise RuntimeError('Install mariadb[binary] to measure the native client transport')
    cur = stack.enter_context(con.cursor())
    prepared = stack.enter_context(con.cursor(binary=True))
    cur.execute('SET ob_query_timeout=600000000')
    cur.execute('SELECT VERSION()')
    report['observer_version'] = cur.fetchone()[0]
    report['mariadb_client_version'] = mariadb.__version__
    report['orjson_version'] = orjson.__version__
    try:
        cur.execute("SELECT TABLE_TYPE,SIZE,IS_ACTIVE FROM oceanbase.GV$OB_SSTABLES "
                    "WHERE TABLET_ID IN (SELECT TABLET_ID FROM oceanbase.DBA_OB_TABLE_LOCATIONS "
                    "WHERE DATABASE_NAME=DATABASE() AND TABLE_NAME='corpus') ORDER BY TABLE_TYPE,SIZE")
        report['corpus_storage'] = [dict(type=t, bytes=int(n), active=a) for t, n, a in cur.fetchall()]
    except mariadb.Error as e:
        report['corpus_storage_unavailable_errno'] = e.errno
    name = 'resident_q_' + uuid.uuid4().hex[:12]
    resident_batches = 1 + args.warmups + args.runs
    resident_rows = resident_batches * args.batch
    tables = [(name, 0, probes[:resident_rows])]
    fresh_names = []
    for first in range(resident_rows, resident_rows + args.fresh_runs * args.batch, args.batch):
        fresh_names.append(f'{name}_{first}')
        tables.append((fresh_names[-1], first, probes[first:first + args.batch]))

    def create(table):
        cur.execute(f'CREATE TABLE {table} (id BIGINT PRIMARY KEY,v VECTOR({DIMS}) NOT NULL)')
        stack.callback(cur.execute, f'DROP TABLE {table}')

    def insert(table, matrix, offset):
        for first in range(0, len(matrix), 64):
            rows = matrix[first:first + 64]
            binds = ','.join(['(?,?)'] * len(rows))
            params = tuple(v for i, row in enumerate(rows) for v in (offset + first + i, literal(row)))
            cur.execute(f'INSERT INTO {table} VALUES {binds}', params)

    def stage():
        for table, offset, matrix in tables:
            create(table)
            insert(table, matrix, offset)
    _, report['stage_probe_tables_ms'] = timed(stage)
    with BinarySession(args.host, args.port, args.user, password, args.database) as binary:
        scn = binary.snapshot()
        report['scn'] = scn
        for table, offset, matrix in [('corpus', 0, corpus), *tables]:
            # Compare native FP32 bytes by signed application ID, independent of scan order.
            seen = np.zeros(len(matrix), dtype=bool)
            for ids, values in binary.tiles(table, 'id', 'v', DIMS, scn, 256):
                ids -= offset
                if (np.any(ids < 0) or np.any(ids >= len(matrix)) or np.any(seen[ids])
                        or len(np.unique(ids)) != len(ids)
                        or not np.array_equal(values.view('u4'), matrix[ids].view('u4'))):
                    raise ValueError(f'Native {table} differs from direct inputs at SCN {scn}')
                seen[ids] = True
            if not seen.all():
                raise ValueError(f'Native {table} is missing fixture rows')
    report['native_input_fp32_verified'] = True

    def pin(table):
        prepared.execute("SELECT DBMS_VECTOR.SIRIUS_PIN(?,'id','v',?)", (table, scn))
        return int(prepared.fetchone()[0])

    def unpin(handle):
        prepared.execute('SELECT DBMS_VECTOR.SIRIUS_UNPIN(?)', (handle,))
        if prepared.fetchone()[0] != 1:
            raise ValueError('Unexpected UNPIN result')

    docs, report['pin_corpus_ms'] = timed(pin, 'corpus')
    stack.callback(unpin, docs)
    qs, report['pin_probes_ms'] = timed(pin, name)
    stack.callback(unpin, qs)

    def search(handle, offset):
        prepared.execute('SELECT DBMS_VECTOR.SIRIUS_SEARCH(?,?,?,?,?)', (handle, docs, offset, args.batch, K))
        return orjson.loads(prepared.fetchone()[0])

    client_times = report['new_client_phases_ms'] = {'pack': [], 'sql_fetch': [], 'json_decode': []}

    def fresh(idx):
        table = fresh_names[idx - resident_batches]
        prepared.execute("SELECT DBMS_VECTOR.SIRIUS_SEARCH_TABLE(?,?,'id','v',?,?,?)",
                         (docs, table, scn, args.batch, K))
        return orjson.loads(prepared.fetchone()[0])

    def client(idx):
        start = perf_counter_ns()
        first = idx * args.batch
        payload = np.empty(args.batch, dtype=[('id', '<i8'), ('v', '<f4', (DIMS,))])
        payload['id'] = np.arange(first, first + args.batch)
        payload['v'] = probes[first:first + args.batch]
        request = pack('<4sII', b'SVQ1', DIMS, args.batch) + payload.tobytes()
        packed = perf_counter_ns()
        prepared.execute('SELECT DBMS_VECTOR.SIRIUS_SEARCH_BATCH(?,CAST(? AS BINARY),?)', (docs, request, K))
        result = prepared.fetchone()[0]
        fetched = perf_counter_ns()
        rows = orjson.loads(result)
        client_times['json_decode'].append((perf_counter_ns() - fetched) / 1e6)
        client_times['pack'].append((packed - start) / 1e6)
        client_times['sql_fetch'].append((fetched - packed) / 1e6)
        return rows

    return {'resident': (lambda idx: search(qs, idx * args.batch), None),
            'new_from_sql_table': (fresh, None), 'new_from_client': (client, None)}


def measure(args, calls, answers):
    report = {}
    for method in calls:
        report[method] = {'max_abs_error': 0.0}
    resident_batches = 1 + args.warmups + args.runs
    for kind, indices in (('first', [0]), ('warmup', range(1, args.warmups + 1)),
                          ('distinct', range(args.warmups + 1, resident_batches)),
                          ('original_repeat', [0] * args.runs),
                          ('new_from_sql_table', range(resident_batches, resident_batches + args.fresh_runs)),
                          ('new_from_client', range(resident_batches + args.fresh_runs, len(answers)))):
        if not indices:
            continue
        timings = {name: [] for name in calls}
        releases = {name: [] for name in calls}
        for n, idx in enumerate(indices):
            for name in (reversed(calls) if n % 2 else calls):
                search, release = calls[name].get(kind, calls[name]['resident'])
                try:
                    rows, ms = timed(search, idx)
                finally:
                    if release is not None:
                        releases[name].append(timed(release)[1])
                error = verify(rows, answers[idx], ordered=name == 'observer')
                report[name]['max_abs_error'] = max(report[name]['max_abs_error'], error)
                timings[name].append(ms)
        for name in calls:
            report[name][kind] = summary(timings[name])
            if releases[name]:
                report[name][kind]['cleanup'] = summary(releases[name])
    if 'direct' in calls and args.fresh_runs:
        # Fresh copies preserve both standalone choices without reusing a previously scanned probe table.
        search, release = calls['direct']['new_sql_table_pin_join']
        times, unpins = [], []
        for idx in range(resident_batches, resident_batches + args.fresh_runs):
            try:
                rows, ms = timed(search, idx)
            finally:
                unpins.append(timed(release)[1])
            times.append(ms)
            error = verify(rows, answers[idx])
            report['direct']['max_abs_error'] = max(report['direct']['max_abs_error'], error)
        report['direct']['new_sql_table_pin_join'] = dict(**summary(times), cleanup=summary(unpins))
    if 'direct' in calls and 'observer' in calls:
        for kind in ('distinct', 'original_repeat', 'new_from_sql_table', 'new_from_client'):
            if kind not in report['direct']:
                continue
            direct_ms, observer_ms = (report[m][kind]['median_ms'] for m in ('direct', 'observer'))
            report.setdefault('observer_over_direct', {})[kind] = observer_ms / direct_ms
            direct_samples, observer_samples = (np.asarray(report[m][kind]['ms']) for m in ('direct', 'observer'))
            # Resample matching query pairs together to preserve timing and input correlations.
            rng = np.random.default_rng(0)
            pairs = rng.integers(len(direct_samples), size=(4000, len(direct_samples)))
            ratios = np.median(observer_samples[pairs], axis=1) / np.median(direct_samples[pairs], axis=1)
            interval = np.percentile(ratios, [2.5, 97.5]).tolist()
            report.setdefault('observer_over_direct_bootstrap_95pct', {})[kind] = interval
        if args.batch == 64:
            report['relative_to_historical_resident'] = {
                kind: report['observer'][kind]['median_ms'] / HISTORICAL_64_MS
                for kind in ('distinct', 'new_from_client') if kind in report['observer']}
        if args.fresh_runs:
            best = min(report['direct'][kind]['median_ms'] for kind in ('new_from_sql_table', 'new_sql_table_pin_join'))
            report['observer_over_best_direct_new_sql_table'] = report['observer']['new_from_sql_table']['median_ms'] / best
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture', type=Path, required=True)
    parser.add_argument('--engine', choices=['oracle', 'native-cpu', 'direct', 'observer', 'both'], required=True)
    parser.add_argument('--extension', type=Path)
    parser.add_argument('--prepare-direct', action='store_true',
                        help='Prepare each pinned Sirius join with its explicit gpu_execution SQL wrapper')
    parser.add_argument('--database')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=2881)
    parser.add_argument('--user')
    parser.add_argument('--batch', type=int, default=64)
    parser.add_argument('--runs', type=int, default=30)
    parser.add_argument('--warmups', type=int, default=5)
    parser.add_argument('--fresh-runs', type=int, default=10,
                        help='Disjoint SQL-resident probe batches that have never been pinned')
    parser.add_argument('--client-runs', type=int, default=30,
                        help='New FP32 batches presented by the client after the corpus pin')
    parser.add_argument('--seed', type=int, default=742891)
    parser.add_argument('--cpu-windows', type=int,
                        help='Also measure this many new client batches using four native exact SQL clients')
    parser.add_argument('--cpu-scn', type=int, help='Corpus SCN from a paired GPU run for --engine native-cpu')
    args = parser.parse_args()
    if args.engine in ('both', 'direct') and not args.extension:
        parser.error('direct Sirius requires --extension')
    if args.prepare_direct and args.engine not in ('both', 'direct'):
        parser.error('--prepare-direct requires a direct Sirius engine')
    if args.engine in ('both', 'observer', 'native-cpu') and not (args.database and args.user):
        parser.error('OceanSeek requires --database and --user')
    if args.cpu_windows is None:
        args.cpu_windows = 5 if args.engine == 'native-cpu' else 0
    if not 0 <= args.cpu_windows <= args.client_runs:
        parser.error('cpu-windows must be between zero and client-runs')
    if args.cpu_windows and args.engine not in ('both', 'observer', 'native-cpu'):
        parser.error('native CPU controls require an OceanSeek engine')
    if args.engine == 'native-cpu' and not args.cpu_windows:
        parser.error('native-cpu needs at least one CPU window')
    if args.cpu_scn is not None and (args.engine != 'native-cpu' or args.cpu_scn <= 0):
        parser.error('--cpu-scn is a positive SCN for a separate native-cpu run')
    if not 1 <= args.batch <= 96 or min(args.warmups, args.runs) < 1 or min(args.fresh_runs, args.client_runs) < 0:
        parser.error('expected 1..96 probes, positive warmups and runs and nonnegative fresh runs')
    batches = 1 + args.warmups + args.runs + args.fresh_runs + args.client_runs
    corpus, probes = inputs(args.fixture, batches * args.batch, args.seed)
    answers = reference(corpus, probes, args.batch)
    report = dict(corpus_rows=len(corpus), probe_rows=len(probes), dims=DIMS, k=K,
                  probe_batch=args.batch, warmups=args.warmups, runs=args.runs,
                  fresh_runs=args.fresh_runs, client_runs=args.client_runs, seed=args.seed,
                  numpy_version=np.__version__,
                  corpus_sha256=hashlib.sha256(corpus).hexdigest(),
                  probes_sha256=hashlib.sha256(probes).hexdigest(),
                  expected_pairs_per_call=args.batch * K,
                  historic_64_probe_resident_ms=HISTORICAL_64_MS)
    with ExitStack() as stack:
        calls = {}
        for name, setup in (('direct', direct), ('observer', observer)):
            if args.engine in (name, 'both'):
                report[name + '_setup'] = {}
                calls[name] = setup(args, stack, corpus, probes, report[name + '_setup'])
        if calls:
            report['search_fetch'] = measure(args, calls, answers)
    if args.cpu_windows:
        scn = report.get('observer_setup', {}).get('scn', args.cpu_scn)
        report['native_cpu'] = native_cpu(args, probes, answers, scn)
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
