"""Measure refreshing a resident snapshot after two committed document updates.

Uses the persisted, disposable fixture from upstream_cold_search.py prepare.
Each commit swaps two winning document vectors without changing their native
IDs. The old handle must retain its answers, and the new GPU snapshot and
native CPU search must return the changed nearest-neighbor IDs. Both physical
tables are updated in one transaction and restored before exit.
"""

import argparse
import json
import os
from hashlib import sha256
from pathlib import Path
from statistics import median
from time import perf_counter_ns

import mariadb
import numpy as np
import orjson

from check_resident_snapshot import wire
from upstream_cold_search import lateral_sql, load_manifest, oracle, table_names
from upstream_freeze_search import COUNT, DIMS, fixture, matrix, timed, verify_top1_rows


def set_pair(connection_options, tables, ids, coordinates, literals, swapped, require_state=None):
    """Recognize and lock both expected versions before writing either table."""
    projection = ','.join(f'ELEMENT_AT(embedding,{i})' for i in range(1, DIMS + 1))
    with mariadb.connect(**connection_options, autocommit=False) as con, con.cursor(binary=True) as cur:
        states = []
        for table in tables:
            cur.execute(f'SELECT c1,{projection} FROM {table} WHERE c1 IN (?,?) ORDER BY c1 FOR UPDATE', ids)
            rows = cur.fetchall()
            if tuple(row[0] for row in rows) != ids:
                raise ValueError(f'Missing selected document IDs in {table}')
            actual = np.asarray([row[1:] for row in rows], dtype='<f4').view('u4')
            if np.array_equal(actual, coordinates.view('u4')):
                states.append(False)
            elif np.array_equal(actual, coordinates[::-1].view('u4')):
                states.append(True)
            else:
                raise ValueError(f'Selected documents no longer belong to the expected fixture in {table}')
        if states[0] != states[1] or (require_state is not None and states[0] != require_state):
            raise ValueError('Unexpected fixture state before update')
        if states[0] != swapped:
            target = literals[::-1] if swapped else literals
            for table in tables:
                for doc_id, text in zip(ids, target):
                    cur.execute(f'UPDATE {table} SET embedding=? WHERE c1=?', (text, doc_id))
                    if cur.rowcount != 1:
                        raise ValueError(f'Expected exactly one document update for {table}.{doc_id}')
        con.commit()


def run(args):
    tag = json.loads(args.manifest.read_text())['tag']
    manifest = load_manifest(args.manifest, tag, args.database)
    native, mirror, query_table = table_names(tag)
    doc_text, query_text = fixture(manifest['query_seed'])
    docs, queries = matrix(doc_text), matrix(query_text)
    if (sha256(docs).hexdigest() != manifest['corpus_f32_sha256']
            or sha256(queries).hexdigest() != manifest['probes_f32_sha256']):
        raise ValueError('Manifest FP32 digests differ from regenerated fixture')
    doc_ids = np.asarray(manifest['doc_ids'], dtype='i8')
    original, distances = oracle(docs, queries, doc_ids)
    original = np.asarray(original, dtype='i8')
    winners, counts = np.unique(original, return_counts=True)
    chosen = tuple(sorted(int(winners[i]) for i in np.argsort(-counts, kind='stable')[:2]))
    if len(chosen) != 2:
        raise ValueError('Expected at least two distinct winning documents')
    positions = [manifest['doc_ids'].index(key) for key in chosen]
    coordinates = docs[positions]
    literals = [doc_text[i] for i in positions]
    changed = np.where(original == chosen[0], chosen[1], np.where(original == chosen[1], chosen[0], original))
    expected = {False: original, True: changed}
    request = wire(list(enumerate(queries)), dims=DIMS)
    cpu_sql = lateral_sql(native, query_table)
    connection = dict(host=args.host, port=args.port, user=args.user,
                      password=os.environ.get('OB_PASSWORD', ''), database=args.database)
    report = dict(query_seed=manifest['query_seed'], corpus_rows=len(doc_ids), probes=len(queries), dimension=DIMS,
                  k=1, corpus_f32_sha256=manifest['corpus_f32_sha256'], probes_f32_sha256=manifest['probes_f32_sha256'],
                  swapped_document_ids=chosen, queries_changing_winner=int((changed != original).sum()),
                  warmup_searches_per_path=1, trials=[],
                  timing='Warm server. Two winning documents exchange vectors atomically in the native INT table and '
                         'its ID-preserving BIGINT GPU mirror before each trial. '
                         'GPU timer covers obtaining an SCN, rebuilding the complete native snapshot, one search and fetch/decode. '
                         'CPU timer covers one native exact LATERAL search and fetch using the preloaded query table. '
                         'Input formatting, mutation/commit, stale-handle checks, oracle and unpin are outside both timers.')
    ms = 1e-6
    # The manifest belongs to this disposable fixture. Refuse unexpected row values
    # before the first mutation; finally attempts restoration even if a commit reply was lost.
    set_pair(connection, (native, mirror), chosen, coordinates, literals, False)
    try:
        with mariadb.connect(**connection, autocommit=True) as con, con.cursor() as sql, con.cursor(binary=True) as ps:
            sql.execute('SET ob_query_timeout=600000000')
            def cpu():
                sql.execute(cpu_sql)
                return sql.fetchall()
            def snapshot():
                sql.execute('SELECT CURRENT_SCN()')
                return int(sql.fetchone()[0])
            def pin(scn):
                ps.execute("SELECT DBMS_VECTOR.SIRIUS_PIN(?,'c1','embedding',?)", (mirror, scn))
                return int(ps.fetchone()[0])
            def search(handle):
                ps.execute('SELECT DBMS_VECTOR.SIRIUS_SEARCH_BATCH(?,CAST(? AS BINARY),1)', (handle, request))
                return orjson.loads(ps.fetchone()[0])
            def unpin(handle):
                ps.execute('SELECT DBMS_VECTOR.SIRIUS_UNPIN(?)', (handle,))
                if ps.fetchone()[0] != 1:
                    raise ValueError('Unexpected UNPIN result')
            old_scn = snapshot()
            old_handle = pin(old_scn)
            verify_top1_rows(cpu(), original, distances, 'warm CPU')
            verify_top1_rows(search(old_handle), original, distances, 'warm GPU')
            state = False
            for i in range(args.runs):
                new_state = not state
                set_pair(connection, (native, mirror), chosen, coordinates, literals, new_state, require_state=state)
                gpu_first = i % 4 in (0, 3)
                if not gpu_first:
                    cpu_rows, cpu_ms = timed(cpu)
                start = perf_counter_ns()
                new_scn = snapshot()
                after_scn = perf_counter_ns()
                new_handle = pin(new_scn)
                after_pin = perf_counter_ns()
                gpu_rows = search(new_handle)
                finish = perf_counter_ns()
                if gpu_first:
                    cpu_rows, cpu_ms = timed(cpu)
                if new_scn <= old_scn or new_handle == old_handle:
                    raise ValueError('Updated data requires a distinct visible snapshot')
                exp = expected[new_state]
                report['trials'].append(dict(
                    order='GPU,CPU' if gpu_first else 'CPU,GPU', swapped=new_state,
                    scn_ms=(after_scn-start)*ms, pin_ms=(after_pin-after_scn)*ms,
                    search_ms=(finish-after_pin)*ms, gpu_total_ms=(finish-start)*ms,
                    cpu_total_ms=cpu_ms,
                    old_handle_max_error=verify_top1_rows(search(old_handle), expected[state], distances, 'old GPU snapshot'),
                    gpu_max_error=verify_top1_rows(gpu_rows, exp, distances, 'refreshed GPU snapshot'),
                    cpu_max_error=verify_top1_rows(cpu_rows, exp, distances, 'updated CPU table')))
                unpin(old_handle)
                state, old_scn, old_handle = new_state, new_scn, new_handle
            unpin(old_handle)
    finally:
        set_pair(connection, (native, mirror), chosen, coordinates, literals, False)
    set_pair(connection, (native, mirror), chosen, coordinates, literals, False, require_state=False)
    report['source_pair_restored'] = True
    fields = ('scn_ms', 'pin_ms', 'search_ms', 'gpu_total_ms', 'cpu_total_ms')
    report['medians_ms'] = {field: median(t[field] for t in report['trials']) for field in fields}
    report['verified_queries_per_path_per_trial'] = COUNT
    return report


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--host', default='127.0.0.1')
    p.add_argument('--port', type=int, default=2881)
    p.add_argument('--database', required=True)
    p.add_argument('--user', required=True)
    p.add_argument('--manifest', type=Path, required=True)
    p.add_argument('--runs', type=int, default=6)
    args = p.parse_args()
    if args.runs < 1:
        p.error('--runs must be positive')
    print(json.dumps(run(args), indent=2, allow_nan=False))
