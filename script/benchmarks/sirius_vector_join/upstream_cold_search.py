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
import math
import os
from pathlib import Path
import re
from threading import Event, Thread
from time import perf_counter_ns, time_ns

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
    if manifest.get('source_format') == 'upstream-f32-prefix':
        if not COUNT <= manifest['corpus_rows'] <= np.iinfo(np.int32).max:
            raise ValueError('Invalid scaled row count')
        ids = range(1, manifest['corpus_rows'] + 1)
        if (len(manifest['exact_top1_ids']) != COUNT or len(manifest['exact_top1_distances']) != COUNT
                or any(i not in ids for i in manifest['exact_top1_ids'])):
            raise ValueError('Invalid scaled Top-1 reference')
        manifest['doc_ids'] = ids
    elif len(manifest['doc_ids']) != COUNT or len(set(manifest['doc_ids'])) != COUNT:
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
    scaled = args.corpus is not None
    if scaled:
        from upstream_native_scale import binary_prefix, blocked_oracle, load_inserts, load_local, verify_input
        original_docs = docs
        docs = binary_prefix(args.corpus, args.rows)
        if not np.array_equal(docs[:COUNT].view('u4'), original_docs.view('u4')):
            raise ValueError('Scaled corpus prefix differs from original upstream FP32 fixture')
        expected_ids, expected_distances = blocked_oracle(docs, probes)
    with ExitStack() as on_error:
        def create(name, columns):
            cur.execute(f'CREATE TABLE {name} {columns}')
            on_error.callback(cur.execute, f'DROP TABLE {name}')

        create(native, '(c1 INT AUTO_INCREMENT, embedding VECTOR(18), PRIMARY KEY(c1)) ORGANIZATION HEAP')
        if scaled:
            # Set each native INT key explicitly so the same raw row has the
            # same application ID in both SQL and the separately run CPU program.
            ids = np.arange(1, len(docs) + 1, dtype='i8')
            if args.load_method == 'local':
                load_local(args, native, 'c1', docs, 1)
            else:
                load_inserts(cur, native, 'c1', docs, 1)
        else:
            ids = []
            for literal in docs_text:
                cur.execute(f"INSERT INTO {native}(embedding) VALUES ('{literal}')")
                ids.append(int(cur.lastrowid))
            if len(set(ids)) != COUNT:
                raise ValueError('Expected a unique auto-increment ID per document')
        if not args.exact_only:
            cur.execute(f'CREATE VECTOR INDEX vec_idx1 ON {native}(embedding) '
                        'WITH (distance=cosine,type=hnsw_sq,lib=vsag)')
        create(mirror, '(c1 BIGINT PRIMARY KEY, embedding VECTOR(18))')
        cur.execute(f'INSERT INTO {mirror} SELECT c1,embedding FROM {native}')
        create(probe, '(qid BIGINT PRIMARY KEY, embedding VECTOR(18))')
        cur.executemany(f'INSERT INTO {probe} VALUES (?,?)', list(enumerate(probes_text)))
        manifest = dict(tag=args.tag, database=args.database, upstream=UPSTREAM,
                        query_seed=args.query_seed, corpus_rows=len(docs), exact_only=args.exact_only,
                        corpus_f32_sha256=sha256(docs).hexdigest(),
                        probes_f32_sha256=sha256(probes).hexdigest())
        if scaled:
            scn = int(fetch(cur, 'SELECT CURRENT_SCN()')[0][0])
            verify_input(ps, native, 'c1', docs, 1, scn)
            verify_input(ps, mirror, 'c1', docs, 1, scn)
            verify_input(ps, probe, 'qid', probes, 0, scn)
            manifest.update(source_format='upstream-f32-prefix', doc_id_rule='one-based row number',
                            exact_top1_ids=expected_ids.tolist(), exact_top1_distances=expected_distances.tolist())
        else:
            check_vectors(ps, native, 'c1', ids, docs)
            check_vectors(ps, mirror, 'c1', ids, docs)
            check_vectors(ps, probe, 'qid', np.arange(COUNT), probes)
            manifest['doc_ids'] = ids
        with args.manifest.open('x') as f:
            on_error.callback(args.manifest.unlink)
            json.dump(manifest, f, indent=2)
            f.write('\n')
        on_error.pop_all()
    return dict(phase='prepare', tag=args.tag, rows=len(docs), dims=DIMS, exact_only=args.exact_only,
                source_mirror_probe_tables_verified_fp32=True,
                corpus_f32_sha256=manifest['corpus_f32_sha256'], probes_f32_sha256=manifest['probes_f32_sha256'])


def workarea_counters(cur):
    # Read raw buckets and sum on the client, so this telemetry query itself
    # needs no GROUP BY/ORDER BY workarea. These counters are tenant-wide.
    rows = fetch(cur, 'SELECT OPTIMAL_EXECUTIONS,ONEPASS_EXECUTIONS,MULTIPASSES_EXECUTIONS '
                 'FROM oceanbase.V$SQL_WORKAREA_HISTOGRAM')
    if not rows:
        raise ValueError('No workarea histogram buckets available for this tenant')
    return {key: sum(int(row[i] or 0) for row in rows)
            for i, key in enumerate(('optimal', 'onepass', 'multipass'))}


def audit_native_queries(cur, windows):
    # Prepared statements may omit SQL text from the audit log. Restrict by the
    # current connection and request-start windows; monitoring SQL is outside them.
    session_id = int(fetch(cur, 'SELECT CONNECTION_ID()')[0][0])
    ids = set()
    samples = []
    for begin, end in windows:
        rows = fetch(cur, 'SELECT SQL_ID,COUNT(*),SUM(DISK_READS) FROM oceanbase.GV$OB_SQL_AUDIT '
                     'WHERE SID=? AND REQUEST_TIME BETWEEN ? AND ? AND SQL_ID IS NOT NULL GROUP BY SQL_ID',
                     (session_id, begin, end))
        ids.update(row[0] for row in rows)
        samples.append(dict(audited_statements=sum(int(row[1]) for row in rows),
                            audited_disk_reads=sum(int(row[2] or 0) for row in rows) if rows else None))
    report = dict(audited_statements=sum(s['audited_statements'] for s in samples),
                  audited_disk_reads=(sum(s['audited_disk_reads'] for s in samples)
                                      if all(s['audited_disk_reads'] is not None for s in samples) else None),
                  sql_ids_observed=len(ids), cold_then_warm=samples)
    if ids:
        report['workareas'] = workareas_for_ids(cur, ids)
    return report


def workareas_for_ids(cur, ids):
    ids = tuple(sorted(ids))
    placeholders = ','.join('?' for _ in ids)
    values = fetch(cur, 'SELECT OPERATION_TYPE,TOTAL_EXECUTIONS,ONEPASS_EXECUTIONS,'
                   'MULTIPASSES_EXECUTIONS,MAX_TEMPSEG_SIZE,LAST_TEMPSEG_SIZE '
                   f'FROM oceanbase.V$SQL_WORKAREA WHERE SQL_ID IN ({placeholders})', ids)
    return [dict(operation=row[0], executions=int(row[1] or 0), onepass=int(row[2] or 0),
                 multipass=int(row[3] or 0), max_tempseg_bytes=int(row[4] or 0),
                 last_tempseg_bytes=int(row[5] or 0)) for row in values]


class AuditSampler:
    counters = ('DISK_READS', 'MEMSTORE_READ_ROW_COUNT', 'SSSTORE_READ_ROW_COUNT', 'DATA_BLOCK_READ_CNT',
                'DATA_BLOCK_CACHE_HIT', 'INDEX_BLOCK_READ_CNT', 'INDEX_BLOCK_CACHE_HIT', 'USER_IO_WAIT_TIME')

    def __init__(self, args):
        self.args = args
        self.stop_event = Event()
        self.thread = None
        self.error = None
        self.records = {}
        self.reads = 0

    def start(self, sid):
        self.sid = sid
        self.since = time_ns() // 1000
        self.thread = Thread(target=self.poll)
        self.thread.start()

    def read(self, cur):
        # ObExecuteMode in ob_sql_define.h: client text (2) and prepared execute (6).
        # Prepared-statement setup, internal SQL and distributed subtasks have their own audit rows.
        cols = ','.join(self.counters)
        rows = fetch(cur, f'SELECT REQUEST_TIME,REQUEST_ID,SQL_ID,{cols} FROM oceanbase.GV$OB_SQL_AUDIT '
                     'WHERE SID=? AND REQUEST_TIME>=? AND REQUEST_TYPE IN (2,6) '
                     'AND IS_INNER_SQL=0 AND IS_EXECUTOR_RPC=0', (self.sid, self.since))
        for start, request_id, sql_id, *counts in rows:
            self.records[(int(start), int(request_id))] = (sql_id, counts)
        self.reads += 1

    def poll(self):
        try:
            with connect(self.args) as con, con.cursor() as cur:
                while not self.stop_event.wait(self.args.audit_poll_seconds):
                    self.read(cur)
        except mariadb.Error as exc:
            self.error = str(exc)

    def stop(self):
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join()

    def report(self, cur, windows, arm):
        self.stop()
        if cur is not None and self.thread is not None:
            try:
                self.read(cur)  # Include requests that finished after the last background poll.
            except mariadb.Error as exc:
                self.error = str(exc)
        ids = set()
        samples = []
        for i, (begin, end) in enumerate(windows):
            rows = [row for (start, _), row in self.records.items() if begin <= start <= end]
            ids.update(sql_id for sql_id, _ in rows if sql_id)
            counts = {key.lower(): (sum(int(row[1][j]) for row in rows)
                                    if rows and all(row[1][j] is not None for row in rows) else None)
                      for j, key in enumerate(self.counters)}
            expected = COUNT if arm.startswith('point-') else (3 if arm == 'gpu' and i == 0 else 1)
            samples.append(dict(audited_statements=len(rows), expected_statements=expected,
                                complete=len(rows) == expected, audited_disk_reads=counts.pop('disk_reads'), **counts))
        observed_io = [s['audited_disk_reads'] for s in samples]
        report = dict(audited_statements=sum(s['audited_statements'] for s in samples),
                      audited_disk_reads=sum(observed_io) if all(x is not None for x in observed_io) else None,
                      sql_ids_observed=len(ids), cold_then_warm=samples, complete=all(s['complete'] for s in samples),
                      successful_reads=self.reads, poll_interval_seconds=self.args.audit_poll_seconds)
        if self.error is not None:
            report['unavailable'] = self.error
        if ids and cur is not None:
            try:
                report['workareas'] = workareas_for_ids(cur, ids)
            except mariadb.Error as exc:
                report['workareas_unavailable'] = str(exc)
        return report


def connect(args):
    return mariadb.connect(host=args.host, port=args.port, user=args.user, database=args.database,
                           password=os.getenv('OB_PASSWORD', ''), autocommit=True)


def measure(args, cur, ps, manifest, sampler=None, telemetry=None):
    if args.arm == 'point-ann' and manifest.get('exact_only', False):
        raise ValueError('point-ann requires an HNSW_SQ index, but this fixture was prepared with --exact-only')
    native, mirror, probe = table_names(args.tag)
    docs_text, probes_text = fixture(manifest['query_seed'])
    docs, probes = matrix(docs_text), matrix(probes_text)
    if sha256(probes).hexdigest() != manifest['probes_f32_sha256']:
        raise ValueError('Generated queries differ from the prepared fixture')
    if manifest.get('source_format') == 'upstream-f32-prefix':
        # All corpus reading and FP64 ground-truth construction happened in prepare.
        expected_ids = np.asarray(manifest['exact_top1_ids'], dtype='i8')
        expected_distances = np.asarray(manifest['exact_top1_distances'], dtype='f8')
    else:
        if sha256(docs).hexdigest() != manifest['corpus_f32_sha256']:
            raise ValueError('Generated documents differ from the prepared fixture')
        expected_ids, expected_distances = oracle(docs, probes, manifest['doc_ids'])
    doc_id_set = manifest['doc_ids'] if isinstance(manifest['doc_ids'], range) else set(manifest['doc_ids'])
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
            if len(rows) != COUNT or any(vid not in doc_id_set for vid in rows):
                raise ValueError('Wrong result count or unexpected native point ID')
            matches = int(np.count_nonzero(np.asarray(rows) == expected_ids))
            if args.arm == 'point-exact' and matches != COUNT:
                raise ValueError('Native point iteration disagrees with FP64 top-1')
            return dict(matching_top1=matches, queries=COUNT, recall_at_1=matches / COUNT)
        error = verify_top1_rows(rows, expected_ids, expected_distances, args.arm)
        return dict(matching_top1=COUNT, queries=COUNT, recall_at_1=1.0, max_abs_distance_error=error)

    snapshots = []
    counter_error = sampler.error if sampler and telemetry is None else None
    collect_workarea = args.workarea_stats or sampler is not None

    def sample_workarea():
        nonlocal counter_error
        if collect_workarea and counter_error is None:
            try:
                snapshots.append(workarea_counters(telemetry if sampler else cur))
            except (mariadb.Error, ValueError) as exc:
                counter_error = str(exc)

    sample_workarea()
    audit = {}
    windows = []
    try:
        begin_us = time_ns() // 1000
        start = perf_counter_ns()
        if args.arm == 'gpu':
            scn, first_parts['get_scn_ms'] = timed(lambda: int(fetch(cur, 'SELECT CURRENT_SCN()')[0][0]))
            handle, first_parts['pin_ms'] = timed(lambda: int(fetch(
                ps, "SELECT DBMS_VECTOR.SIRIUS_PIN(?,'c1','embedding',?)", (mirror, scn))[0][0]))
        rows, first_parts['search_ms'] = timed(search)
        first_total_ms = (perf_counter_ns() - start) / 1e6
        windows.append((begin_us, time_ns() // 1000))
        sample_workarea()
        checks = [verify(rows)]
        warm = []
        for _ in range(args.warm_runs):
            begin_us = time_ns() // 1000
            rows, elapsed = timed(search)
            windows.append((begin_us, time_ns() // 1000))
            warm.append(elapsed)
            sample_workarea()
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
            if args.workarea_stats and sampler is None:
                try:
                    audit = audit_native_queries(cur, windows)
                except mariadb.Error as exc:
                    audit['unavailable'] = str(exc)
    finally:
        if handle is not None:
            fetch(ps, 'SELECT DBMS_VECTOR.SIRIUS_UNPIN(?)', (handle,))
    evidence = {}
    if collect_workarea:
        evidence['workarea'] = dict(scope='Local observer, tenant-wide, outside timed sections',
                                    snapshots=snapshots, error=counter_error,
                                    deltas=[{key: right[key] - left[key] for key in left}
                                            for left, right in zip(snapshots, snapshots[1:])])
        if sampler is not None:
            audit = sampler.report(telemetry, windows, args.arm)
            for i, sample in enumerate(audit['cold_then_warm']):
                deltas = evidence['workarea']['deltas']
                sample['tenant_workarea_delta'] = deltas[i] if i < len(deltas) else None
        if plan_sql or sampler is not None:
            evidence['query_audit'] = audit
    return dict(phase='measure', upstream=UPSTREAM, arm=args.arm, rows=len(manifest['doc_ids']), queries=COUNT, dims=DIMS, k=1,
                query_seed=manifest['query_seed'], corpus_f32_sha256=manifest['corpus_f32_sha256'],
                probes_f32_sha256=manifest['probes_f32_sha256'], cold_total_ms=first_total_ms,
                first_parts_ms=first_parts, warm_full_sweep_ms=warm, checks=checks, explain_after_timing=plan,
                **evidence,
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
    parser.add_argument('--corpus', type=Path, help='Prepare the specified prefix of an upstream 18D FP32 file')
    parser.add_argument('--rows', type=int, default=COUNT, help='Number of documents during prepare')
    parser.add_argument('--exact-only', action='store_true',
                        help='Prepare the native, GPU mirror and probe tables without building the HNSW_SQ index')
    parser.add_argument('--load-method', choices=('local', 'insert'), default='local',
                        help='Scaled prepare only: LOAD DATA LOCAL INFILE or batched INSERT')
    parser.add_argument('--timeout-s', type=int, default=600)
    parser.add_argument('--arm', choices=ARMS)
    parser.add_argument('--warm-runs', type=int, default=1)
    parser.add_argument('--workarea-stats', action='store_true',
                        help='Collect optional tenant workarea spill deltas and native query audit outside timing')
    parser.add_argument('--audit-poll-seconds', type=float, default=0,
                        help='Measure only: poll SQL audit on a separate connection during long sweeps '
                             'and collect workarea deltas; default 0 disables polling')
    args = parser.parse_args()
    if args.exact_only and args.phase != 'prepare':
        parser.error('--exact-only applies only during prepare')
    if (not math.isfinite(args.audit_poll_seconds) or args.audit_poll_seconds < 0
            or (args.audit_poll_seconds and args.phase != 'measure')):
        parser.error('--audit-poll-seconds requires a nonnegative finite interval and is used only during measure')
    if (args.timeout_s <= 0 or not COUNT <= args.rows <= np.iinfo(np.int32).max
            or (args.rows != COUNT and not args.corpus) or (args.corpus and args.phase != 'prepare')):
        parser.error('--corpus and --rows are prepare options; rows must fit the native INT primary key')
    names = table_names(args.tag)
    if not 0 <= args.query_seed < 2**32 or args.warm_runs < 0 or (args.phase == 'measure' and not args.arm):
        parser.error('Use a uint32 seed, a nonnegative --warm-runs and an --arm for measure')
    with connect(args) as con, con.cursor() as cur, con.cursor(binary=True) as ps:
        cur.execute(f'SET ob_query_timeout={args.timeout_s * 1000000}')
        if args.phase == 'prepare':
            result = prepare(args, cur, ps)
        else:
            manifest = load_manifest(args.manifest, args.tag, args.database)
            if args.phase == 'measure':
                with ExitStack() as stack:
                    sampler = telemetry = None
                    if args.audit_poll_seconds:
                        sampler = AuditSampler(args)
                        try:
                            audit_con = stack.enter_context(connect(args))
                            telemetry = stack.enter_context(audit_con.cursor())
                            sampler.start(int(fetch(cur, 'SELECT CONNECTION_ID()')[0][0]))
                            stack.callback(sampler.stop)
                        except mariadb.Error as exc:
                            sampler.error = str(exc)
                    result = measure(args, cur, ps, manifest, sampler, telemetry)
            else:
                for table in reversed(names):
                    cur.execute(f'DROP TABLE IF EXISTS {table}')
                result = dict(phase='cleanup', tag=args.tag, removed=list(names))
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
