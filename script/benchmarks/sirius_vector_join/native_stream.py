"""Stream an OceanSeek snapshot in binary batches and search borrowed FP32 buffers with Sirius."""

import argparse
import ctypes as ct
import json
import os
from pathlib import Path
from time import perf_counter

import numpy as np

from oceanseek_binary import BinarySession


class MappedSearch:
    """The native call finishes all GPU reads before its borrowed host tile may be released."""

    def __init__(self, library, probes, k):
        self.lib = ct.CDLL(str(library.resolve(strict=True)))
        ptr, i64 = ct.c_void_p, ct.c_int64
        self.lib.sirius_host_create.argtypes = [ptr, i64, i64, i64, ct.POINTER(ptr)]
        self.lib.sirius_host_search.argtypes = [ptr, ptr, i64, ptr, ptr]
        self.lib.sirius_host_destroy.argtypes = [ptr]
        self.lib.sirius_host_destroy.restype = None
        self.lib.sirius_host_error.restype = ct.c_char_p
        self.context = ptr()
        self.probes = len(probes)
        self.k = k
        self.check(self.lib.sirius_host_create(probes.ctypes.data, len(probes), probes.shape[1],
                                               k, ct.byref(self.context)))

    def check(self, status):
        if status:
            raise RuntimeError(self.lib.sirius_host_error().decode(errors='replace'))

    def tile(self, ids, matrix):
        cols = min(self.k, len(ids))
        indices = np.empty((self.probes, cols), dtype=np.int64)
        distances = np.empty((self.probes, cols), dtype=np.float32)
        self.check(self.lib.sirius_host_search(self.context, matrix.ctypes.data, len(ids),
                                               indices.ctypes.data, distances.ctypes.data))
        if np.any(indices < 0) or np.any(indices >= len(ids)) or not np.isfinite(distances).all():
            raise ValueError('Invalid neighbor returned; exact cosine requires finite, nonzero vectors')
        return ids[indices], distances

    def close(self):
        self.lib.sirius_host_destroy(self.context)
        self.context = None


def query(session, args):
    t0 = perf_counter()
    scn = session.snapshot()
    pack_start = session.pack_seconds

    def scan(table, limit=None):
        return session.tiles(table, args.id_column, args.vector_column, args.dims,
                             scn, args.tile_rows, limit=limit)

    # Only probes are collected. The native corpus is streamed one tile at a time.
    probes = list(scan(args.probe_table, limit=args.probes))
    if not probes:
        return [], dict(corpus_rows_scanned=0, probes=0, total_ms=(perf_counter() - t0) * 1000)
    qids = np.concatenate([ids for ids, _ in probes])
    matrix = np.concatenate([v for _, v in probes])
    if len(np.unique(qids)) != len(qids) or not np.isfinite(matrix).all() or not matrix.any(axis=1).all():
        raise ValueError('Expected unique probe IDs and finite nonzero probes')
    engine = MappedSearch(args.library, matrix, args.k)
    best_ids = np.empty((len(qids), 0), dtype=np.int64)
    best_distances = np.empty((len(qids), 0), dtype=np.float32)
    seen, peak_batch, tiles, gpu_seconds = 0, 0, 0, 0.0
    start_scan = perf_counter()
    try:
        for ids, corpus in scan(args.corpus_table):
            peak_batch = max(peak_batch, len(ids))
            # Validate bounded row views without packing/compacting the corpus.
            if not np.isfinite(corpus).all() or not corpus.any(axis=1).all():
                raise ValueError('Cosine requires finite nonzero corpus vectors')
            start_tile = perf_counter()
            local_ids, local_distances = engine.tile(ids, corpus)
            gpu_seconds += perf_counter() - start_tile
            all_ids = np.concatenate((best_ids, local_ids), axis=1)
            all_distances = np.concatenate((best_distances, local_distances), axis=1)
            order = np.lexsort((all_ids, all_distances), axis=1)[:, :args.k]
            best_ids = np.take_along_axis(all_ids, order, axis=1)
            best_distances = np.take_along_axis(all_distances, order, axis=1)
            tiles += 1
            seen += len(ids)
    finally:
        engine.close()
    rows = [(int(qids[i]), int(doc), float(dist)) for i in range(len(qids))
            for doc, dist in zip(best_ids[i], best_distances[i])]
    end = perf_counter()
    return rows, dict(scn=scn, probes=len(qids), corpus_rows_scanned=seen,
                      corpus_fp32_payload_bytes=seen * args.dims * 4, peak_tile_rows=peak_batch,
                      client_pack_ms=(session.pack_seconds - pack_start) * 1000,
                      tiles=tiles, tile_rows_limit=args.tile_rows,
                      probe_fetch_and_setup_ms=1000 * (start_scan - t0),
                      scan_reduce_ms=1000 * (end - start_scan), mapped_search_ms=1000 * gpu_seconds,
                      total_ms=1000 * (end - t0))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=2881, help='OceanSeek MySQL port')
    parser.add_argument('--user', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--corpus-table', default='corpus')
    parser.add_argument('--probe-table', default='probes')
    parser.add_argument('--id-column', default='id')
    parser.add_argument('--vector-column', default='v')
    parser.add_argument('--dims', type=int, required=True)
    parser.add_argument('--probes', type=int, default=64)
    parser.add_argument('--k', type=int, default=10)
    parser.add_argument('--tile-rows', type=int, default=4096)
    parser.add_argument('--library', type=Path, required=True)
    args = parser.parse_args()
    if min(args.dims, args.probes, args.k, args.tile_rows) < 1:
        parser.error('dims, probes, k and tile-rows must be positive')
    with BinarySession(args.host, args.port, args.user, os.environ.get('OB_PASSWORD', ''), args.database) as session:
        rows, stats = query(session, args)
    print(json.dumps(dict(stats=stats, columns=['probe_id', 'document_id', 'distance'], rows=rows),
                     allow_nan=False))


if __name__ == '__main__':
    main()
