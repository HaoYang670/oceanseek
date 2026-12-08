"""First requests after an OceanSeek observer restart on its upstream Top-1 fixture.

Prepare once, restart the dedicated observer before *each* measure invocation,
then clean up. Login and SET ob_query_timeout precede timing; the client makes
no fixture reads, EXPLAIN calls or GPU calls before the first measured request.
The caller controls process restarts and the host's storage-cache state.
"""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from time import perf_counter_ns

import mariadb
import numpy as np
import orjson

from check_resident_snapshot import wire
from upstream_freeze_search import COUNT, DIMS, UPSTREAM, fixture, matrix, timed, verify_top1_rows


ARMS = ('point-exact', 'point-ann', 'lateral', 'gpu')


def table_names(tag):
    if not re.fullmatch(r'[a-z][a-z0-9_]{0,23}', tag):
        raise ValueError('Tag must be 1–24 lowercase ASCII letters, digits or underscores, starting with a letter')
    return ('cold_doc_' + tag, 'cold_gpu_' + tag, 'cold_probe_' + tag)


def load_manifest(path, tag, database):
    manifest = json.loads(Path(path).read_text())
    if (manifest['tag'], manifest['database'], manifest['upstream']) != (tag, database, UPSTREAM):
        raise ValueError('Manifest does not match the tag, database and upstream workload')
    if len(manifest['doc_ids']) != COUNT or len(set(manifest['doc_ids'])) != COUNT:
        raise ValueError('Invalid document ID mapping')
    return manifest


def lateral_sql(native, probe):
    return (f'SELECT p.qid, n.c1, n.dist FROM {probe} p CROSS JOIN LATERAL '
            f'(SELECT c.c1, COSINE_DISTANCE(c.embedding,p.embedding) AS dist FROM {native} c '
            'ORDER BY dist,c.c1 LIMIT 1) n ORDER BY p.qid')


def oracle(docs, probes, ids):
    x, q = docs.astype('f8'), probes.astype('f8')
    x /= np.linalg.norm(x, axis=1, keepdims=True)
    q /= np.linalg.norm(q, axis=1, keepdims=True)
    distances = 1 - q @ x.T
    best = np.argmin(distances, axis=1)
    return np.asarray(ids, dtype='i8')[best], distances[np.arange(len(q)), best]


def fetch(cur, sql, args=()):
    if args:
        cur.execute(sql, args)
    else:
        cur.execute(sql)
    return cur.fetchall()


def check_vectors(ps, table, key, ids, expected):
    projection = ','.join(f'ELEMENT_AT(embedding,{i+1})' for i in range(DIMS))
    rows = fetch(ps, f'SELECT {key},{projection} FROM {table} ORDER BY {key}')
    order = np.argsort(ids)
    actual_ids = np.asarray([r[0] for r in rows], dtype='i8')
    actual = np.asarray([r[1:] for r in rows], dtype='<f4')
    if (not np.array_equal(actual_ids, np.asarray(ids)[order])
            or not np.array_equal(actual.view('u4'), expected[order].view('u4'))):
        raise ValueError(f'{table} differs from the upstream fixture')


def prepare(args, cur, ps):
    native, mirror, probe = table_names(args.tag)
    if args.manifest.exists():
        raise FileExistsError(args.manifest)
    docs_text, probes_text = fixture(args.query_seed)
    docs, probes = matrix(docs_text), matrix(probes_text)
    with ExitStack() as on_error:
        def create(name, columns):
            cur.execute(f'CREATE TABLE {name} {columns}')
            on_error.callback(cur.execute, f'DROP TABLE {name}')

        create(native, '(c1 INT AUTO_INCREMENT, embedding VECTOR(18), PRIMARY KEY(c1)) ORGANIZATION HEAP')
        ids = []
        for literal in docs_text:
            cur.execute(f"INSERT INTO {native}(embedding) VALUES ('{literal}')")
            ids.append(int(cur.lastrowid))
        if len(set(ids)) != COUNT:
            raise ValueError('Expected a unique auto-increment ID per document')
        cur.execute(f'CREATE VECTOR INDEX vec_idx1 ON {native}(embedding) '
                    'WITH (distance=cosine,type=hnsw_sq,lib=vsag)')
        create(mirror, '(c1 BIGINT PRIMARY KEY, embedding VECTOR(18))')
        cur.execute(f'INSERT INTO {mirror} SELECT c1,embedding FROM {native}')
        create(probe, '(qid BIGINT PRIMARY KEY, embedding VECTOR(18))')
        cur.executemany(f'INSERT INTO {probe} VALUES (?,?)', list(enumerate(probes_text)))
        check_vectors(ps, native, 'c1', ids, docs)
        check_vectors(ps, mirror, 'c1', ids, docs)
        check_vectors(ps, probe, 'qid', np.arange(COUNT), probes)
        manifest = dict(tag=args.tag, database=args.database, upstream=UPSTREAM,
                        query_seed=args.query_seed, doc_ids=ids,
                        corpus_f32_sha256=sha256(docs).hexdigest(),
                        probes_f32_sha256=sha256(probes).hexdigest())
        with args.manifest.open('x') as f:
            on_error.callback(args.manifest.unlink)
            json.dump(manifest, f, indent=2)
            f.write('\n')
        on_error.pop_all()
    return dict(phase='prepare', tag=args.tag, rows=COUNT, dims=DIMS,
                source_mirror_probe_tables_verified_fp32=True,
                corpus_f32_sha256=manifest['corpus_f32_sha256'], probes_f32_sha256=manifest['probes_f32_sha256'])


def measure(args, cur, ps, manifest):
    native, mirror, probe = table_names(args.tag)
    docs_text, probes_text = fixture(manifest['query_seed'])
    docs, probes = matrix(docs_text), matrix(probes_text)
    if (sha256(docs).hexdigest() != manifest['corpus_f32_sha256']
            or sha256(probes).hexdigest() != manifest['probes_f32_sha256']):
        raise ValueError('Generated upstream coordinates differ from the prepared fixture')
    expected_ids, expected_distances = oracle(docs, probes, manifest['doc_ids'])
    first_parts = {}
    plan_sql = None
    handle = None
    if args.arm in ('point-exact', 'point-ann'):
        suffix = ' approx limit 1' if args.arm == 'point-ann' else ' limit 1'
        statements = [f"select c1 val from {native} order by cosine_distance(embedding, '{p}'){suffix}"
                      for p in probes_text]
        plan_sql = statements[0]

        def search():
            result = []
            for sql in statements:
                rows = fetch(cur, sql)
                if len(rows) != 1:
                    raise ValueError('A point query must return exactly one neighbor')
                result.append(int(rows[0][0]))
            return result
    elif args.arm == 'lateral':
        plan_sql = lateral_sql(native, probe)

        def search():
            return fetch(cur, plan_sql)
    else:
        request = wire(list(enumerate(probes)), dims=DIMS)

        def search():
            ps.execute('SELECT DBMS_VECTOR.SIRIUS_SEARCH_BATCH(?,CAST(? AS BINARY),1)', (handle, request))
            return orjson.loads(ps.fetchone()[0])

    def verify(rows):
        if args.arm in ('point-exact', 'point-ann'):
            if len(rows) != COUNT or not set(rows).issubset(manifest['doc_ids']):
                raise ValueError('Wrong result count or unexpected native point ID')
            matches = int(np.count_nonzero(np.asarray(rows) == expected_ids))
            if args.arm == 'point-exact' and matches != COUNT:
                raise ValueError('Native point iteration disagrees with FP64 top-1')
            return dict(matching_top1=matches, queries=COUNT, recall_at_1=matches / COUNT)
        error = verify_top1_rows(rows, expected_ids, expected_distances, args.arm)
        return dict(matching_top1=COUNT, queries=COUNT, recall_at_1=1.0, max_abs_distance_error=error)

    try:
        start = perf_counter_ns()
        if args.arm == 'gpu':
            scn, first_parts['get_scn_ms'] = timed(lambda: int(fetch(cur, 'SELECT CURRENT_SCN()')[0][0]))
            handle, first_parts['pin_ms'] = timed(lambda: int(fetch(
                ps, "SELECT DBMS_VECTOR.SIRIUS_PIN(?,'c1','embedding',?)", (mirror, scn))[0][0]))
        rows, first_parts['search_ms'] = timed(search)
        first_total_ms = (perf_counter_ns() - start) / 1e6
        checks = [verify(rows)]
        warm = []
        for _ in range(args.warm_runs):
            rows, elapsed = timed(search)
            warm.append(elapsed)
            checks.append(verify(rows))
        plan = None
        if plan_sql:
            lines = fetch(cur, 'EXPLAIN BASIC ' + plan_sql)
            plan = '\n'.join(str(row[0]) for row in lines).split('Outputs & filters:')[0].strip()
            required = {'point-ann': ('VECTOR INDEX SCAN', '(vec_idx1)'),
                        'point-exact': ('TOP-N SORT', 'TABLE FULL SCAN'),
                        'lateral': ('NESTED-LOOP JOIN', 'TOP-N SORT', 'TABLE FULL SCAN')}[args.arm]
            if not all(op in plan for op in required):
                raise ValueError(f'Unexpected {args.arm} plan: {plan}')
    finally:
        if handle is not None:
            fetch(ps, 'SELECT DBMS_VECTOR.SIRIUS_UNPIN(?)', (handle,))
    return dict(phase='measure', upstream=UPSTREAM, arm=args.arm, rows=COUNT, queries=COUNT, dims=DIMS, k=1,
                query_seed=manifest['query_seed'], corpus_f32_sha256=manifest['corpus_f32_sha256'],
                probes_f32_sha256=manifest['probes_f32_sha256'], cold_total_ms=first_total_ms,
                first_parts_ms=first_parts, warm_full_sweep_ms=warm, checks=checks, explain_after_timing=plan,
                timing='Cold measures the first complete workload after login. GPU includes reading the SCN, '
                       'pinning the whole corpus and executing the search. Warm measures only the search. '
                       'Server startup, login, client fixture/input preparation and result checks are excluded.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=('prepare', 'measure', 'cleanup'))
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=2881)
    parser.add_argument('--user', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--tag', required=True, help='Unique fixture tag shared across phases')
    parser.add_argument('--manifest', required=True, type=Path, help='Local manifest written once during prepare')
    parser.add_argument('--query-seed', type=int, default=1804289383, help='Used during prepare')
    parser.add_argument('--arm', choices=ARMS)
    parser.add_argument('--warm-runs', type=int, default=1)
    args = parser.parse_args()
    names = table_names(args.tag)
    if not 0 <= args.query_seed < 2**32 or args.warm_runs < 0 or (args.phase == 'measure' and not args.arm):
        parser.error('Use a uint32 seed, a nonnegative --warm-runs and an --arm for measure')
    with mariadb.connect(host=args.host, port=args.port, user=args.user, database=args.database,
                         password=os.getenv('OB_PASSWORD', ''), autocommit=True) as con, con.cursor() as cur, con.cursor(binary=True) as ps:
        cur.execute('SET ob_query_timeout=600000000')
        if args.phase == 'prepare':
            result = prepare(args, cur, ps)
        else:
            manifest = load_manifest(args.manifest, args.tag, args.database)
            if args.phase == 'measure':
                result = measure(args, cur, ps, manifest)
            else:
                for table in reversed(names):
                    cur.execute(f'DROP TABLE IF EXISTS {table}')
                result = dict(phase='cleanup', tag=args.tag, removed=list(names))
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
