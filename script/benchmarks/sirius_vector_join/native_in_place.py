"""Run a batch of exact cosine searches inside OceanSeek. Only IDs and distances cross the wire."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from time import perf_counter

import pymysql


def quote(name):
    if not name or '\0' in name:
        raise ValueError('Expected a SQL identifier')
    return '`' + name.replace('`', '``') + '`'


def search(connections, corpus, probes, id_col, vec_col, limit, k):
    if min(len(connections), limit, k) < 1:
        raise ValueError('Need at least one connection, one probe, and positive k')
    doc, probe, key, vec = map(quote, (corpus, probes, id_col, vec_col))
    with connections[0].cursor() as c:
        c.execute('SELECT CURRENT_SCN()')
        scn = int(c.fetchone()[0])
        c.execute(f'SELECT {key} FROM {probe} AS OF SNAPSHOT %s '
                  f'WHERE {vec} IS NOT NULL ORDER BY {key} LIMIT %s', (scn, limit))
        ids = [r[0] for r in c.fetchall()]
    if not ids:
        return []
    workers = min(len(connections), len(ids))

    def lookup(worker):
        # Each connection reads the same versions of both relations. The SQL client
        # only partitions probe keys; the correlated vector always stays in OceanSeek.
        with connections[worker].cursor() as c:
            c.execute(f"""
                SELECT p.{key}, n.doc_id, n.distance
                FROM {probe} AS OF SNAPSHOT %s p
                CROSS JOIN LATERAL (
                    SELECT d.{key} AS doc_id, COSINE_DISTANCE(d.{vec}, p.{vec}) AS distance
                    FROM {doc} AS OF SNAPSHOT %s d
                    WHERE d.{vec} IS NOT NULL AND COSINE_DISTANCE(d.{vec}, p.{vec}) IS NOT NULL
                    ORDER BY distance, doc_id LIMIT %s
                ) n
                WHERE p.{key} IN %s
            """, (scn, scn, k, tuple(ids[worker::workers])))
            return c.fetchall()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        hits = [row for batch in pool.map(lookup, range(workers)) for row in batch]
    return sorted(hits, key=lambda row: (row[0], row[2], row[1]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=2881)
    parser.add_argument('--database', required=True)
    parser.add_argument('--user', required=True)
    parser.add_argument('--corpus-table', default='corpus')
    parser.add_argument('--probe-table', default='probes')
    parser.add_argument('--id-column', default='id')
    parser.add_argument('--vector-column', default='v')
    parser.add_argument('--probes', type=int, default=64)
    parser.add_argument('--k', type=int, default=10)
    parser.add_argument('--workers', type=int, default=4)
    args = parser.parse_args()
    if min(args.k, args.probes, args.workers) < 1:
        parser.error('k, probes and workers must be positive')
    with ExitStack() as stack:
        connections = [stack.enter_context(pymysql.connect(
            host=args.host, port=args.port, user=args.user, password=os.environ.get('OB_PASSWORD', ''),
            database=args.database, autocommit=True)) for _ in range(min(args.workers, args.probes))]
        t0 = perf_counter()
        rows = search(connections, args.corpus_table, args.probe_table,
                      args.id_column, args.vector_column, args.probes, args.k)
        ms = (perf_counter() - t0) * 1000
    print(json.dumps(dict(backend='OceanSeek CPU', search_fetch_ms=ms, rows=rows,
                          columns=['probe_id', 'document_id', 'distance']), allow_nan=False))


if __name__ == '__main__':
    main()
