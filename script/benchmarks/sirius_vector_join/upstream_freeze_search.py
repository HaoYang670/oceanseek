"""Replay the read-only phase of upstream TestVectorIndexFreeze.with_base over SQL.

Sources at oceanbase/oceanseek commit 55843803438a7d4fbf7a77fd038aab21ac2c3b4c:
mittest/simple_server/vector_index/test_vector_index_{freeze,utils}.cpp and
test_vector_index_utils.h. The original test has no latency metric and its
query seed comes from process-global rand(). This driver records an explicit
seed and times complete 1,000-query loops. The input SQL text and GPU records
are prepared before timing. Supply OB_PASSWORD and an existing test database
in which the user may create and drop temporary benchmark tables and indexes.

Use --sweep-batches 64 128 1000 --runs 48 for matched 16-, 8- and 1-call
GPU sweeps on a common snapshot. --cpu-lateral adds a one-statement CPU join.
--sirius-extension adds the standalone GPU control with prebuilt probe Parquet.
"""

import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
from statistics import median
import struct
import subprocess
import tempfile
from time import perf_counter_ns
import uuid

import mariadb
import numpy as np
import orjson

from oceanseek_binary import BinarySession


DIMS = 18
COUNT = 1000
UPSTREAM = "55843803438a7d4fbf7a77fd038aab21ac2c3b4c"

# Use the upstream C++ distribution and decimal formatting, not a Python
# generator seeded with the same number. C++20 mirrors the six-decimal output
# of std::to_string used by the upstream test on our Linux/libstdc++ host.
GENERATOR = r"""
#include <cstdint>
#include <iostream>
#include <random>
#include <string>
int main(int argc, char **argv) {
  if (argc != 2) return 1;
  std::mt19937 rng;
  rng.seed(static_cast<uint32_t>(std::stoul(argv[1])));
  std::uniform_real_distribution<> distrib_real;
  for (int row = 0; row < 1000; ++row) {
    std::cout << '[';
    for (int dim = 0; dim < 18; ++dim) {
      if (dim) std::cout << ',';
      std::cout << std::to_string(distrib_real(rng));
    }
    std::cout << "]\n";
  }
}
"""


def fixture(query_seed):
    with tempfile.TemporaryDirectory() as tmp:
        exe = Path(tmp) / 'gen'
        subprocess.run([os.getenv('CXX', 'c++'), '-std=c++20', '-O2', '-x', 'c++', '-', '-o', str(exe)],
                       input=GENERATOR, text=True, check=True)
        def draw(seed):
            return subprocess.check_output([str(exe), str(seed)], text=True).splitlines()
        # with_base seeds its single preload worker with i-1 for i=0.
        return draw(2**32 - 1), draw(query_seed)


def matrix(strings):
    return np.asarray([json.loads(s) for s in strings], dtype='<f4')


def timed(fn):
    start = perf_counter_ns()
    value = fn()
    return value, (perf_counter_ns() - start) / 1e6


def gpu_batch_loop(ps, handle, probes, batch):
    requests = []
    rows_per_request = []
    for first in range(0, len(probes), batch):
        end = min(first + batch, len(probes))
        rows = end - first
        payload = b''.join(struct.pack('<q', i) + probes[i].tobytes() for i in range(first, end))
        requests.append(struct.pack('<4sII', b'SVQ1', DIMS, rows) + payload)
        rows_per_request.append(rows)

    def execute():
        triples = []
        for request in requests:
            ps.execute('SELECT DBMS_VECTOR.SIRIUS_SEARCH_BATCH(?,CAST(? AS BINARY),1)', (handle, request))
            triples.extend(orjson.loads(ps.fetchone()[0]))
        return triples

    return execute, rows_per_request, sum(map(len, requests))


def verify_top1_rows(rows, native_ids, expected_distances, name):
    if len(rows) != len(native_ids):
        raise ValueError(f'{name}: unexpected result count {len(rows)}')
    for i, (qid, vid, _) in enumerate(rows):
        if qid != i or vid != native_ids[i]:
            raise ValueError(f'{name}: unexpected probe/document ID at original query {i}')
    distances = np.fromiter((row[2] for row in rows), dtype='f8', count=len(rows))
    max_error = float(np.max(np.abs(distances - expected_distances)))
    if not np.isfinite(max_error) or max_error > 2e-5:
        raise ValueError(f'{name}: maximum cosine distance error {max_error}')
    return max_error


def sweep_batches(args, stack, ps, handle, docs, probes, ids, expected_ids, expected_distances):
    """Compare request sizes over one connection, one immutable corpus and the same query IDs."""
    paths, results = {}, {}
    for size in args.sweep_batches:
        (work, sizes, request_bytes), prepare_ms = timed(lambda: gpu_batch_loop(ps, handle, probes, size))
        name = f'oceanseek_sirius_batch_{size}'
        paths[name] = work
        results[name] = dict(rows_per_call=sizes, sql_calls=len(sizes), wire_payload_bytes=request_bytes,
                             encode_ms=prepare_ms)
    if args.sirius_extension:
        from upstream_freeze_sirius import setup_sirius
        name = 'direct_sirius_one_call'
        paths[name], setup = setup_sirius(stack, args.sirius_extension, ids, docs, probes, len(probes))
        results[name] = dict(rows_per_call=[len(probes)], sql_calls=1, setup=setup)

    for stats in results.values():
        stats.update(whole_loop_ms=[], max_abs_distance_error=0.0, verified_loops=0)
    warmups = 5
    names = list(paths)
    for trial in range(-warmups, args.runs):
        offset = trial % len(names)
        order = names[offset:] + names[:offset]
        if (trial // len(names)) % 2:
            order.reverse()
        outputs = {}
        for name in order:
            outputs[name], ms = timed(paths[name])
            if trial >= 0:
                results[name]['whole_loop_ms'].append(ms)
        for name, triples in outputs.items():
            stats = results[name]
            error = verify_top1_rows(triples, expected_ids, expected_distances, name)
            stats['max_abs_distance_error'] = max(stats['max_abs_distance_error'], error)
            stats['verified_loops'] += 1
    for stats in results.values():
        stats['median_ms'] = median(stats['whole_loop_ms'])
        stats['p95_ms'] = float(np.percentile(stats['whole_loop_ms'], 95))
    return dict(sweep_batches=args.sweep_batches, warmup_loops=warmups, timed_loops=args.runs,
                order='Rotate the method that runs first; reverse order after every complete rotation.',
                verification='Every timed and warm-up loop returned all native exact IDs in input order '
                             'and all 1,000 distances equalled FP64 cosine within 2e-5.',
                results=results)


def lateral_control(cur, plan, table, probe_table, expected_ids, expected_distances):
    """Time one exact CPU SQL statement with both input tables already populated."""
    sql = (f'SELECT p.qid, n.c1, n.dist FROM {probe_table} p CROSS JOIN LATERAL '
           f'(SELECT c.c1, COSINE_DISTANCE(c.embedding,p.embedding) AS dist FROM {table} c '
           'ORDER BY dist,c.c1 LIMIT 1) n ORDER BY p.qid')
    query_plan = plan(sql)
    if not all(op in query_plan for op in ('NESTED-LOOP JOIN', 'TOP-N SORT', 'TABLE FULL SCAN')):
        raise RuntimeError('Unexpected native exact lateral plan: ' + query_plan)

    def execute():
        cur.execute(sql)
        return cur.fetchall()

    times = []
    max_error = 0.0
    for trial in range(6):
        rows, ms = timed(execute)
        error = verify_top1_rows(rows, expected_ids, expected_distances, 'native_exact_lateral')
        max_error = max(max_error, error)
        if trial:
            times.append(ms)
    return dict(sql_calls_per_loop=1, warmup_loops=1, verified_loops=6, verified_queries_per_loop=COUNT,
                timing='Complete ordered fetch in one exact CPU SQL, separately timed after the GPU sweep. '
                       'All query vectors already in a native SQL table.', plan=query_plan,
                whole_loop_ms=times, median_ms=median(times), max_abs_distance_error=float(max_error))


def replay(args):
    docs_text, probes_text = fixture(args.query_seed)
    docs, probes = matrix(docs_text), matrix(probes_text)
    x, q = docs.astype('f8'), probes.astype('f8')
    x /= np.linalg.norm(x, axis=1, keepdims=True)
    q /= np.linalg.norm(q, axis=1, keepdims=True)
    distances = 1 - q @ x.T
    best = distances.min(axis=1)

    report = dict(upstream=UPSTREAM, test="TestVectorIndexFreeze.with_base (static preload phase)",
                  query_seed=args.query_seed, corpus_rows=COUNT, probe_rows=COUNT, dimension=DIMS,
                  k=1, batch=args.batch, warmup_loops=1, timed_loops=args.runs,
                  corpus_f32_sha256=sha256(docs).hexdigest(), probes_f32_sha256=sha256(probes).hexdigest(),
                  timing="Wall time to issue one full loop and fetch the results, including decoding GPU triples. "
                         "Data generation, formatting all input requests, input verification and pinning are separate.")
    password = os.environ.get('OB_PASSWORD', '')
    tag = uuid.uuid4().hex[:12]
    table, replica = 'upstream_t1_' + tag, 'upstream_gpu_' + tag
    with ExitStack() as stack:
        con = stack.enter_context(mariadb.connect(host=args.host, port=args.port, database=args.database,
                                  user=args.user, password=password, autocommit=True))
        cur = stack.enter_context(con.cursor())
        ps = stack.enter_context(con.cursor(binary=True))
        cur.execute('SET ob_query_timeout=600000000')
        cur.execute('SELECT VERSION()')
        report['server'] = cur.fetchone()[0]
        cur.execute(f'CREATE TABLE {table} (c1 INT AUTO_INCREMENT, embedding VECTOR(18), '
                    'PRIMARY KEY(c1)) ORGANIZATION HEAP')
        stack.callback(cur.execute, f'DROP TABLE {table}')
        doc_ids = []
        for literal in docs_text:
            cur.execute(f"INSERT INTO {table}(embedding) VALUES ('{literal}')")
            doc_ids.append(int(cur.lastrowid))
        if len(set(doc_ids)) != COUNT:
            raise ValueError('Expected one unique auto-increment ID per upstream insert')
        cur.execute(f'CREATE VECTOR INDEX vec_idx1 ON {table}(embedding) '
                    'WITH (distance=cosine,type=hnsw_sq,lib=vsag)')

        # SIRIUS_PIN requires a signed BIGINT primary key. Preserve all native
        # auto-increment IDs and VECTOR payloads by copying server-side.
        cur.execute(f'CREATE TABLE {replica} (c1 BIGINT PRIMARY KEY, embedding VECTOR(18))')
        stack.callback(cur.execute, f'DROP TABLE {replica}')
        cur.execute(f'INSERT INTO {replica} SELECT c1,embedding FROM {table}')
        if args.cpu_lateral:
            probe_table = 'upstream_probe_' + tag
            cur.execute(f'CREATE TABLE {probe_table} (qid BIGINT PRIMARY KEY, embedding VECTOR(18))')
            stack.callback(cur.execute, f'DROP TABLE {probe_table}')
            cur.executemany(f'INSERT INTO {probe_table} VALUES (?,?)', list(enumerate(probes_text)))
        ids = np.array(doc_ids, dtype='i8')
        pos = {int(k): i for i, k in enumerate(ids)}
        with BinarySession(args.host, args.port, args.user, password, args.database) as binary:
            scn = binary.snapshot()
            seen = set()
            for keys, coords in binary.tiles(replica, 'c1', 'embedding', DIMS, scn, 256):
                for key, coords_row in zip(keys, coords):
                    key = int(key)
                    if key in seen or not np.array_equal(coords_row.view('u4'), docs[pos[key]].view('u4')):
                        raise ValueError('Replica and upstream source inserts differ')
                    seen.add(key)
            if seen != set(pos):
                raise ValueError('Replica missing upstream IDs')
            if args.cpu_lateral:
                probe_ids = []
                for keys, coords in binary.tiles(probe_table, 'qid', 'embedding', DIMS, scn, 256):
                    if ((keys < 0).any() or (keys >= COUNT).any()
                            or not np.array_equal(coords.view('u4'), probes[keys].view('u4'))):
                        raise ValueError('Preloaded CPU probe table differs from the GPU request')
                    probe_ids.extend(keys.tolist())
                if sorted(probe_ids) != list(range(COUNT)):
                    raise ValueError('Preloaded CPU probe table is incomplete')
        report['replica_verified_fp32'] = True
        report['snapshot_scn'] = scn
        def pin():
            ps.execute("SELECT DBMS_VECTOR.SIRIUS_PIN(?,'c1','embedding',?)", (replica, scn))
            return int(ps.fetchone()[0])
        handle, report['pin_ms'] = timed(pin)
        def release():
            ps.execute('SELECT DBMS_VECTOR.SIRIUS_UNPIN(?)', (handle,))
            ps.fetchone()
        stack.callback(release)

        def statements(approx):
            suffix = ' approx limit 1' if approx else ' limit 1'
            return [f"select c1 val from {table} order by cosine_distance(embedding, '{p}'){suffix}"
                    for p in probes_text]
        exact, ann = statements(False), statements(True)
        def plan(sql):
            cur.execute('EXPLAIN BASIC ' + sql)
            return '\n'.join(str(row[0]) for row in cur.fetchall()).split('Outputs & filters:')[0].strip()
        report['exact_plan'], report['ann_plan'] = plan(exact[0]), plan(ann[0])
        if 'TABLE FULL SCAN' not in report['exact_plan'] or 'TOP-N SORT' not in report['exact_plan']:
            raise RuntimeError('Unexpected exact SQL plan: ' + report['exact_plan'])
        if 'VECTOR INDEX SCAN' not in report['ann_plan'] or '(vec_idx1)' not in report['ann_plan']:
            raise RuntimeError('Expected a scan of the HNSW_SQ index: ' + report['ann_plan'])
        minus = [f'({a}) minus ({b})' for a, b in zip(exact, ann)]
        def point_loop(sqls):
            results = []
            for s in sqls:
                cur.execute(s)
                results.append([int(row[0]) for row in cur.fetchall()])
            return results

        if args.sweep_batches:
            native = point_loop(exact)
            if any(len(row) != 1 for row in native):
                raise ValueError('A native exact query did not return one ID')
            native_ids = [row[0] for row in native]
            native_distances = distances[np.arange(COUNT), [pos[vid] for vid in native_ids]]
            if not np.allclose(native_distances, best, rtol=0, atol=1e-12):
                raise ValueError('Native SQL Top-1 differs from the FP64 reference')
            del report['batch']
            report.update(sweep_batches(args, stack, ps, handle, docs, probes, doc_ids,
                                        native_ids, native_distances))
            if args.cpu_lateral:
                report['native_exact_lateral'] = lateral_control(
                    cur, plan, table, probe_table, native_ids, native_distances)
            return report

        # Additional transport control: issue the same independent exact Top-1
        # subqueries over the same number of SQL round trips as the GPU join.
        def group_statements(singles):
            grouped = []
            for first in range(0, COUNT, args.batch):
                arms = [sql.replace('select c1 val', f'select {i} as qid, c1 val', 1)
                        for i, sql in enumerate(singles[first:first + args.batch], first)]
                grouped.append(' UNION ALL '.join(f'({arm})' for arm in arms))
            return grouped
        grouped_exact, grouped_ann = group_statements(exact), group_statements(ann)
        # Check all grouped ANN plans, including its final partial batch.
        grouped_index_scans = [plan(sql).count('VECTOR INDEX SCAN') for sql in grouped_ann]
        report['grouped_ann_index_scan_counts'] = grouped_index_scans
        ann_grouped_indexed = all(count == min(args.batch, COUNT - first) for count, first in
                                  zip(grouped_index_scans, range(0, COUNT, args.batch)))
        def grouped_cpu_loop(statements):
            result = {}
            count = 0
            for sql in statements:
                cur.execute(sql)
                for qid, vid in cur.fetchall():
                    result[qid] = vid
                    count += 1
            if count != COUNT or len(result) != COUNT:
                raise ValueError('Grouped native SQL did not return exactly one ID per probe')
            return [result[i] for i in range(COUNT)]

        gpu_loop, rows_per_request, _ = gpu_batch_loop(ps, handle, probes, args.batch)
        paths = {'upstream_minus': lambda: point_loop(minus), 'native_exact': lambda: point_loop(exact),
                 'native_ann': lambda: point_loop(ann),
                 'native_exact_union_all': lambda: grouped_cpu_loop(grouped_exact),
                 'gpu_exact_join': gpu_loop}
        if ann_grouped_indexed:
            paths['native_ann_union_all'] = lambda: grouped_cpu_loop(grouped_ann)
        report['batch_sql_calls_per_loop'] = len(rows_per_request)
        if args.sirius_extension:
            from upstream_freeze_sirius import setup_sirius
            paths['direct_sirius_exact_join'], report['direct_sirius_setup'] = setup_sirius(
                stack, args.sirius_extension, doc_ids, docs, probes, args.batch)
        trials = {name: [] for name in paths}
        for trial in range(args.runs + 1):
            outputs = {}
            for name in (list(paths) if trial % 2 == 0 else list(reversed(paths))):
                outputs[name], ms = timed(paths[name])
                if trial:
                    trials[name].append(ms)
            ann_ids, cpu_ids = outputs['native_ann'], outputs['native_exact']
            if any(len(row) != 1 for row in cpu_ids + ann_ids):
                raise ValueError('A native singleton query did not return exactly one ID')
            ids_by_path = dict(native_exact=[row[0] for row in cpu_ids], native_ann=[row[0] for row in ann_ids],
                               native_exact_union_all=outputs['native_exact_union_all'])
            if ann_grouped_indexed:
                ids_by_path['native_ann_union_all'] = outputs['native_ann_union_all']
            for name in ('gpu_exact_join', 'direct_sirius_exact_join'):
                if name in outputs:
                    triples = outputs[name]
                    if len(triples) != COUNT or any(len(row) != 3 or row[0] != i for i, row in enumerate(triples)):
                        raise ValueError(f'{name}: expected one triple per original query in input order')
                    ids_by_path[name] = [row[1] for row in triples]
            checks = {}
            for name, result_ids in ids_by_path.items():
                ds = distances[np.arange(COUNT), [pos[k] for k in result_ids]]
                tied_for_first = np.isclose(ds, best, rtol=0, atol=1e-12)
                checks[name + '_recall_at_1'] = float(np.mean(tied_for_first))
                if name not in ('native_ann', 'native_ann_union_all') and not np.all(tied_for_first):
                    raise ValueError(f'{name}: failed FP64 exact Top-1 on {np.count_nonzero(~tied_for_first)} queries')
                if name in ('gpu_exact_join', 'direct_sirius_exact_join'):
                    err = np.abs(np.array([row[2] for row in outputs[name]]) - ds)
                    if not np.all(np.isfinite(err)) or err.max() > 2e-5:
                        raise ValueError(f'{name}: incorrect cosine distance')
                    checks[name + '_max_abs_distance_error'] = float(err.max())
                    checks[name + '_ids_matching_native_exact'] = sum(
                        a == b for a, b in zip(result_ids, ids_by_path['native_exact']))
            differences = outputs['upstream_minus']
            for i, row in enumerate(differences):
                expected = [] if cpu_ids[i] == ann_ids[i] else cpu_ids[i]
                if row != expected:
                    raise ValueError(f'Query {i}: original MINUS and its separately issued arms disagree')
            checks['minus_mismatch_count'] = sum(bool(row) for row in differences)
            checks['exact_vs_ann_id_disagreements'] = sum(a != b for a, b in zip(cpu_ids, ann_ids))
            report.setdefault('checks_per_loop', []).append(checks)
        report['results'] = {n: {'whole_loop_ms': ts, 'median_ms': median(ts)} for n, ts in trials.items()}
    return report


if __name__ == '__main__':
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, default=2881)
    ap.add_argument('--user', required=True)
    ap.add_argument('--database', required=True)
    ap.add_argument('--query-seed', type=int, default=1804289383)
    ap.add_argument('--batch', type=int, default=64)
    ap.add_argument('--sweep-batches', nargs='+', type=int,
                    help='Compare these GPU request sizes on the same pin; run the native exact reference once')
    ap.add_argument('--cpu-lateral', action='store_true',
                    help='Add a separate exact one-statement CPU join using a preloaded probe table')
    ap.add_argument('--runs', type=int, default=3)
    ap.add_argument('--sirius-extension', '--extension', type=Path, help='Also run direct Sirius on the same upstream data')
    args = ap.parse_args()
    if not 0 <= args.query_seed < 2**32 or not 1 <= args.batch <= 128 or args.runs < 1:
        ap.error('expected uint32 seed, 1..128 probes per CPU UNION ALL batch and positive runs; '
                 'use --sweep-batches for larger GPU requests')
    if args.cpu_lateral and not args.sweep_batches:
        ap.error('--cpu-lateral requires --sweep-batches')
    if args.sweep_batches and (len(set(args.sweep_batches)) != len(args.sweep_batches)
                               or not all(1 <= size <= COUNT for size in args.sweep_batches)):
        ap.error(f'sweep sizes must be distinct and between 1 and {COUNT}')
    print(json.dumps(replay(args), indent=2, allow_nan=False))
