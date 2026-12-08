"""Replay the read-only phase of upstream TestVectorIndexFreeze.with_base over SQL.

Sources at oceanbase/oceanseek commit 55843803438a7d4fbf7a77fd038aab21ac2c3b4c:
mittest/simple_server/vector_index/test_vector_index_{freeze,utils}.cpp and
test_vector_index_utils.h. The original test has no latency metric and its
query seed comes from process-global rand(). This driver records an explicit
seed and times complete 1,000-query loops. The input SQL text and GPU records
are prepared before timing. Supply OB_PASSWORD and an existing test database
in which the user may create and drop temporary benchmark tables and indexes.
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

        requests = []
        for first in range(0, COUNT, args.batch):
            end = min(first + args.batch, COUNT)
            payload = b''.join(struct.pack('<q', i) + probes[i].tobytes() for i in range(first, end))
            requests.append(struct.pack('<4sII', b'SVQ1', DIMS, end - first) + payload)
        def gpu_loop():
            triples = []
            for request in requests:
                ps.execute('SELECT DBMS_VECTOR.SIRIUS_SEARCH_BATCH(?,CAST(? AS BINARY),1)', (handle, request))
                triples.extend(orjson.loads(ps.fetchone()[0]))
            return triples
        paths = {'upstream_minus': lambda: point_loop(minus), 'native_exact': lambda: point_loop(exact),
                 'native_ann': lambda: point_loop(ann),
                 'native_exact_union_all': lambda: grouped_cpu_loop(grouped_exact),
                 'gpu_exact_join': gpu_loop}
        if ann_grouped_indexed:
            paths['native_ann_union_all'] = lambda: grouped_cpu_loop(grouped_ann)
        report['batch_sql_calls_per_loop'] = len(requests)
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
    ap.add_argument('--runs', type=int, default=3)
    ap.add_argument('--sirius-extension', '--extension', type=Path, help='Also run direct Sirius on the same upstream data')
    args = ap.parse_args()
    if not 0 <= args.query_seed < 2**32 or not 1 <= args.batch <= 128 or args.runs < 1:
        ap.error('expected uint32 seed, 1..128 probes per batch and positive runs')
    print(json.dumps(replay(args), indent=2, allow_nan=False))
