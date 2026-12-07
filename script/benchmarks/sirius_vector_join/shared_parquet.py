"""Run exact Sirius top-k against an existing immutable Parquet corpus and probe relation."""

import argparse
import json
from pathlib import Path
from time import perf_counter

import duckdb


def sql_path(path):
    return "'" + str(path.resolve(strict=True)).replace("'", "''") + "'"


def open_session(extension, corpus, dims):
    if dims < 1:
        raise ValueError('dims must be positive')
    con = duckdb.connect(':memory:', config={'allow_unsigned_extensions': True, 'threads': 4})
    try:
        con.execute(f'LOAD {sql_path(extension)}')
        con.execute('SET gpu_execution = true')
        con.execute('SET enable_duckdb_fallback = false')
        # A catalog view stores the file reference and projection. No CTAS, pin or checkpoint.
        con.execute(f'CREATE VIEW corpus AS SELECT id, v::FLOAT[{dims}] AS v '
                    f'FROM read_parquet({sql_path(corpus)})')
    except Exception:
        con.close()
        raise
    return con


def search(con, probes, dims, k, id_range=None):
    if dims < 1 or k < 1:
        raise ValueError('dims and k must be positive')
    predicate = ''
    if id_range is not None:
        start, stop = id_range
        if stop <= start:
            raise ValueError('probe ID interval must be nonempty')
        predicate = f'WHERE id >= {int(start)} AND id < {int(stop)}'
    return con.execute(f"""
        SELECT left_id, right_id, distance
        FROM sirius_knn_join_rel(
            (SELECT id, v::FLOAT[{dims}] AS v FROM read_parquet({sql_path(probes)}) {predicate}),
            'v', 'corpus', 'v', metric => 'cosine', output_type => 'distance',
            search_mode => 'exact', join_mode => 'per-row', k => {int(k)},
            build_source => 'scan', left_output_columns => ['id'], right_output_columns => ['id'])
    """).fetchall()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--corpus', required=True, type=Path)
    parser.add_argument('--probes', required=True, type=Path)
    parser.add_argument('--extension', required=True, type=Path)
    parser.add_argument('--dims', required=True, type=int)
    parser.add_argument('--k', default=10, type=int)
    parser.add_argument('--probe-id-range', type=int, nargs=2, metavar=('START', 'STOP'),
                        help='Optional half-open interval of integer probe IDs')
    args = parser.parse_args()
    start = perf_counter()
    with open_session(args.extension, args.corpus, args.dims) as con:
        ready = perf_counter()
        rows = search(con, args.probes, args.dims, args.k, args.probe_id_range)
        elapsed = perf_counter() - ready
    rows.sort(key=lambda r: (r[0], r[2], r[1]))
    print(json.dumps(dict(setup_ms=1000 * (ready - start), search_fetch_ms=1000 * elapsed,
                          columns=['probe_id', 'document_id', 'distance'], rows=rows), allow_nan=False))


if __name__ == '__main__':
    main()
