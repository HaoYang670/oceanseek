#!/usr/bin/env python3
"""Check the resident C ABI and time disjoint 64-probe windows against exact FP64 cosine."""
import argparse
import ctypes as ct
import json
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import numpy as np

address = ct.c_void_p
extent = ct.c_int64


class Bridge:
    def __init__(self, path):
        self.lib = ct.CDLL(str(path.resolve()))
        self.lib.sirius_resident_error.restype = ct.c_char_p
        self.lib.sirius_resident_create.argtypes = [extent, extent, ct.POINTER(address)]
        self.lib.sirius_resident_upload.argtypes = [address, extent, extent, address, address]
        self.lib.sirius_resident_finalize.argtypes = [address]
        self.lib.sirius_resident_join.argtypes = [address, address, extent, extent, extent, address, address, address]
        self.lib.sirius_resident_join_host.argtypes = [
            address, address, address, extent, extent, address, address, address,
        ]
        self.lib.sirius_resident_destroy.argtypes = [address]
        self.lib.sirius_resident_destroy.restype = None

    def check(self, status):
        if status:
            raise RuntimeError(self.lib.sirius_resident_error().decode())

    @contextmanager
    def handle(self, rows, dims):
        handle = address()
        self.check(self.lib.sirius_resident_create(rows, dims, ct.byref(handle)))
        try:
            yield handle
        finally:
            self.lib.sirius_resident_destroy(handle)

    def upload(self, handle, first, ids, vectors):
        return self.lib.sirius_resident_upload(handle, first, len(ids), ids.ctypes.data, vectors.ctypes.data)

    @contextmanager
    def relation(self, ids, vectors):
        with self.handle(*vectors.shape) as handle:
            for first in range(0, len(ids), 1024):
                self.check(self.upload(handle, first, ids[first:first+1024], vectors[first:first+1024]))
            self.check(self.lib.sirius_resident_finalize(handle))
            yield handle

    def search(self, probes, corpus, offset, nq, k, width):
        probe_ids = np.empty(nq, np.int64)
        doc_ids = np.empty((nq, width), np.int64)
        distances = np.empty((nq, width), np.float32)
        self.check(self.lib.sirius_resident_join(probes, corpus, offset, nq, k, probe_ids.ctypes.data,
                                                 doc_ids.ctypes.data, distances.ctypes.data))
        return probe_ids, doc_ids, distances


    def search_host(self, corpus, ids, vectors, k, width):
        nq = len(ids)
        probe_ids = np.empty(nq, np.int64)
        doc_ids = np.empty((nq, width), np.int64)
        distances = np.empty((nq, width), np.float32)
        self.check(self.lib.sirius_resident_join_host(corpus, ids.ctypes.data, vectors.ctypes.data, nq, k,
                                                      probe_ids.ctypes.data, doc_ids.ctypes.data,
                                                      distances.ctypes.data))
        return probe_ids, doc_ids, distances


def check_edges(b):
    ids = np.array([-(2**63), -42, 0, 2**63-1], np.int64)
    x = np.array([[1, 0], [1, 0], [1e30, 0], [0, 1e-35]], np.float32)
    with b.handle(4, 2) as corpus:
        assert b.lib.sirius_resident_finalize(corpus) != 0
        assert b.upload(corpus, 0, ids[::-1].copy(), x) != 0
        b.check(b.upload(corpus, 0, ids[:2], x[:2]))
        for row in ([0, 0], [1, float("nan")], [float("inf"), 1]):
            assert b.upload(corpus, 2, ids[2:], np.array([row, [1, 1]], np.float32)) == 2
        b.check(b.upload(corpus, 2, ids[2:], x[2:]))
        b.check(b.lib.sirius_resident_finalize(corpus))
        assert b.upload(corpus, 0, ids, x) != 0
        assert b.lib.sirius_resident_join(corpus, corpus, 4, 1, 1, None, None, None) != 0

        def test_search(_):
            probes, neighbors, dists = b.search(corpus, corpus, 2, 1, 8, 4)
            np.testing.assert_array_equal(probes, [0])
            np.testing.assert_array_equal(neighbors, [ids])
            np.testing.assert_allclose(dists, [[0, 0, 0, 1]], atol=1e-6)
            _, ties, dist = b.search(corpus, corpus, 0, 1, 2, 2)
            assert ties[0, 0] < ties[0, 1] and set(ties[0]) <= set(ids[:3])
            np.testing.assert_allclose(dist, [[0, 0]], atol=1e-6)

        with ThreadPoolExecutor(3) as pool:
            list(pool.map(test_search, range(6)))
        live_ids = np.array([2**63-1, -(2**63)], np.int64)
        live = np.array([[0, 1e35], [-1e-42, 0]], np.float32)
        qids, hits, ds = b.search_host(corpus, live_ids, live, 8, 4)
        np.testing.assert_array_equal(qids, live_ids)
        np.testing.assert_array_equal(hits, np.broadcast_to(ids[[3, 0, 1, 2]], (2, 4)))
        np.testing.assert_allclose(ds, [[0, 1, 1, 1], [1, 2, 2, 2]], atol=1e-6)
        with b.relation(np.array([], np.int64), np.empty((0, 2), np.float32)) as empty:
            b.check(b.lib.sirius_resident_join(corpus, empty, 0, 1, 2, None, None, None))
            b.check(b.lib.sirius_resident_join(empty, corpus, 0, 0, 2, None, None, None))
            join = b.lib.sirius_resident_join_host
            b.check(join(empty, None, None, 0, 1, None, None, None))
            b.check(join(empty, live_ids.ctypes.data, live.ctypes.data, 2, 1, None, None, None))
            dup = np.array([3, 3], np.int64)
            assert join(empty, dup.ctypes.data, live.ctypes.data, 2, 1, None, None, None) == 2
            for row in ([0, 0], [1, float("inf")], [float("nan"), 2]):
                live[0] = row
                assert join(empty, live_ids.ctypes.data, live.ctypes.data, 2, 1, None, None, None) == 2
    handle = address()
    assert b.lib.sirius_resident_create(2**31-1, 16384, ct.byref(handle)) != 0 and not handle.value


def check_upload_retry(b):
    # Cross the old 4 MiB chunk boundary. Only one lane handles the last coordinate.
    dims = 769
    tile_rows = (4 << 20) // (dims * np.dtype(np.float32).itemsize)
    rows = 1 + tile_rows + 5
    ids = np.arange(rows, dtype=np.int64) * 137 - 2**60
    vectors = np.random.default_rng(901).standard_normal((rows, dims), dtype=np.float32)
    invalid = np.zeros((4, dims), dtype=np.float32)
    invalid[:3, 0] = 1
    invalid[:, -1] = [np.nan, np.inf, -np.inf, -0.0]
    with b.handle(rows, dims) as corpus:
        b.check(b.upload(corpus, 0, ids[:1], vectors[:1]))
        for row in invalid:
            vectors[-1] = row
            assert b.upload(corpus, 1, ids[1:], vectors[1:]) == 2
            assert b.lib.sirius_resident_finalize(corpus) != 0

        # The retry must replace even rows already transferred before the error.
        tiny = np.finfo(np.float32).smallest_subnormal
        large = np.finfo(np.float32).max
        vectors[1] = 0
        vectors[1, [0, -1]] = [-tiny, 2 * tiny]
        vectors[-1] = 0
        vectors[-1, [0, -1]] = [large, -large / 2]
        b.check(b.upload(corpus, 1, ids[1:], vectors[1:]))
        b.check(b.lib.sirius_resident_finalize(corpus))

        selected = [0, 1, tile_rows, tile_rows + 1, rows - 1]
        probes, expected_ids = vectors[selected], ids[selected]
        qids, hits, distances = b.search_host(corpus, expected_ids, probes, 1, 1)
        np.testing.assert_array_equal(qids, expected_ids)
        np.testing.assert_array_equal(hits[:, 0], expected_ids)
        np.testing.assert_allclose(distances, 0, atol=2e-6)
        for row in invalid:
            probes[-1] = row
            assert b.lib.sirius_resident_join_host(
                corpus, expected_ids.ctypes.data, probes.ctypes.data, len(probes), 1,
                qids.ctypes.data, hits.ctypes.data, distances.ctypes.data) == 2
        _, hits, _ = b.search_host(corpus, expected_ids, vectors[selected], 1, 1)
        np.testing.assert_array_equal(hits[:, 0], expected_ids)


def check_probe_count_limit(b):
    # At the upper bound, each query's unique best match in this fixture is itself.
    limit = 1024
    rng = np.random.default_rng(67102)
    vectors = rng.standard_normal((limit + 1, 18), dtype=np.float32)
    ids = np.arange(limit + 1, dtype=np.int64) * 137 - 2**60
    with b.relation(ids, vectors) as corpus:
        qids, hits, ds = b.search(corpus, corpus, 1, limit, 1, 1)
        np.testing.assert_array_equal(qids, ids[1:])
        np.testing.assert_array_equal(hits[:, 0], ids[1:])
        np.testing.assert_allclose(ds, 0, atol=2e-6)
        reversed_ids = ids[:limit][::-1].copy()
        qids, hits, ds = b.search_host(corpus, reversed_ids, vectors[:limit], 1, 1)
        np.testing.assert_array_equal(qids, reversed_ids)
        np.testing.assert_array_equal(hits[:, 0], ids[:limit])
        np.testing.assert_allclose(ds, 0, atol=2e-6)
        join = b.lib.sirius_resident_join_host
        reversed_ids[-1] = reversed_ids[0]
        assert join(corpus, reversed_ids.ctypes.data, vectors.ctypes.data, limit, 1, None, None, None) == 2
        # All input and output buffers are valid for 1,025 rows: rejection
        # must come from the documented bound, independently of the pointers.
        out_qids = np.empty_like(ids)
        out_ids = np.empty_like(ids)
        out_distances = np.empty(limit + 1, dtype=np.float32)
        outputs = (out_qids.ctypes.data, out_ids.ctypes.data, out_distances.ctypes.data)
        assert join(corpus, ids.ctypes.data, vectors.ctypes.data, limit + 1, 1, *outputs) != 0
        assert b.lib.sirius_resident_join(corpus, corpus, 0, limit + 1, 1, *outputs) != 0


def check_magnitude_limits(b):
    # Exercise both sides of the rescaling threshold at the maximum dimension,
    # plus the largest finite coordinate and the smallest positive subnormal.
    large, small = np.float32(2**20), np.float32(2**-20)
    levels = np.array([large, -large, small, -small, np.finfo(np.float32).max,
                       np.nextafter(np.float32(0), np.float32(1)),
                       np.nextafter(large, np.float32(np.inf)),
                       np.nextafter(small, np.float32(0))], np.float32)
    rng = np.random.default_rng(492983)
    x = (2 * rng.integers(0, 2, (len(levels), 16384), dtype=np.int8) - 1) * levels[:, None]
    x[0] = large
    x[2] = 0
    x[2, 0] = small
    ids = np.arange(len(x), dtype=np.int64)
    with b.relation(ids, x) as c:
        _, hits, distances = b.search_host(c, ids, x, len(ids), len(ids))
    normalized = x.astype(np.float64)
    normalized /= np.linalg.norm(normalized, axis=1)[:, None]
    expected = 1 - normalized @ normalized.T
    np.testing.assert_array_equal(np.sort(hits, axis=1), np.broadcast_to(ids, hits.shape))
    np.testing.assert_allclose(distances, np.take_along_axis(expected, hits, axis=1), rtol=0, atol=2e-6)


def run_fixture(b, fixture, cycles, trace):
    corpus = np.fromfile(fixture / "corpus.bin", np.float32).reshape(32768, 768)
    queries = np.fromfile(fixture / "queries.bin", np.float32).reshape(256, 768)
    cids = np.arange(len(corpus), dtype=np.int64) * 100003 - 2**61
    qids = np.arange(len(queries), dtype=np.int64) * 31 - 2**60
    x = corpus.astype(np.float64)
    q = queries.astype(np.float64)
    x /= np.linalg.norm(x, axis=1)[:, None]
    q /= np.linalg.norm(q, axis=1)[:, None]
    ref_dist = 1 - q @ x.T
    candidates = np.argpartition(ref_dist, 9, axis=1)[:, :10]
    ref_ids = np.sort(cids[candidates], axis=1)
    worst_error = 0.0
    elapsed = []
    start = time.perf_counter_ns()
    with b.relation(cids, corpus) as c:
        corpus_ms = (time.perf_counter_ns() - start) / 1e6
        start = time.perf_counter_ns()
        with b.relation(qids, queries) as p:
            probe_ms = (time.perf_counter_ns() - start) / 1e6
            for i in range(4 * (1 + cycles)):
                offset = (i % 4) * 64
                if trace and i == 4:
                    assert b.lib.cudaProfilerStart() == 0
                start = time.perf_counter_ns()
                out_qid, hits, distances = b.search(p, c, offset, 64, 10, 10)
                elapsed.append((time.perf_counter_ns() - start) / 1e6)
                np.testing.assert_array_equal(out_qid, qids[offset:offset+64])
                np.testing.assert_array_equal(np.sort(hits, axis=1), ref_ids[offset:offset+64])
                rows = (hits - cids[0]) // 100003
                expected = np.take_along_axis(ref_dist[offset:offset+64], rows, axis=1)
                worst_error = max(worst_error, float(np.abs(distances - expected).max()))
            if trace:
                assert b.lib.cudaProfilerStop() == 0
    assert worst_error < 2e-6
    return {
        "corpus_rows": len(corpus), "dimensions": 768, "distinct_probes": 256,
        "probe_batch": 64, "k": 10, "rows_per_upload": 1024,
        "corpus_pin_ms": corpus_ms, "probe_pin_ms": probe_ms, "warmup_ms": elapsed[:4],
        "warm_ms": elapsed[4:], "median_ms": float(np.median(elapsed[4:])),
        "p95_ms": float(np.percentile(elapsed[4:], 95)), "max_abs_distance_error": worst_error,
        "verified_neighbors_per_four_batches": 2560,
    }


def run_live_fixture(b, fixture, cycles, trace):
    corpus = np.fromfile(fixture / "corpus.bin", np.float32).reshape(32768, 768)
    cids = np.arange(len(corpus), dtype=np.int64) * 100003 - 2**61
    batches = 4 * (1 + cycles)
    # Generate distinct input coordinates and signed IDs for every call. Nothing
    # in these arrays has been submitted to Sirius before its own measured batch.
    rng = np.random.default_rng(49383)
    queries = rng.standard_normal((batches, 64, 768), dtype=np.float32)
    qids = (np.arange(batches * 64, dtype=np.int64) - 2**60).reshape(batches, 64)[:, ::-1].copy()
    elapsed, outputs = [], []
    start = time.perf_counter_ns()
    with b.relation(cids, corpus) as c:
        pin_ms = (time.perf_counter_ns() - start) / 1e6
        for i in range(batches):
            if trace and i == 4:
                assert b.lib.cudaProfilerStart() == 0
            start = time.perf_counter_ns()
            outputs.append(b.search_host(c, qids[i], queries[i], 10, 10))
            elapsed.append((time.perf_counter_ns() - start) / 1e6)
        if trace:
            assert b.lib.cudaProfilerStop() == 0

    x = corpus.astype(np.float64)
    x /= np.linalg.norm(x, axis=1)[:, None]
    worst_error = 0.0
    for i, (out_qid, hits, distances) in enumerate(outputs):
        q = queries[i].astype(np.float64)
        q /= np.linalg.norm(q, axis=1)[:, None]
        reference = 1 - q @ x.T
        candidates = np.argpartition(reference, 9, axis=1)[:, :10]
        np.testing.assert_array_equal(out_qid, qids[i])
        np.testing.assert_array_equal(np.sort(hits, axis=1), np.sort(cids[candidates], axis=1))
        rows = (hits - cids[0]) // 100003
        expected = np.take_along_axis(reference, rows, axis=1)
        worst_error = max(worst_error, float(np.abs(distances - expected).max()))
    assert worst_error < 2e-6
    return {
        "mode": "fresh_host_probes", "seed": 49383, "corpus_rows": len(corpus), "dimensions": 768,
        "probe_batch": 64, "k": 10, "rows_per_upload": 1024, "distinct_probes": batches * 64,
        "corpus_pin_ms": pin_ms, "warmup_ms": elapsed[:4], "warm_ms": elapsed[4:],
        "median_ms": float(np.median(elapsed[4:])), "p95_ms": float(np.percentile(elapsed[4:], 95)),
        "max_abs_distance_error": worst_error, "verified_neighbors": batches * 640,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--live", action="store_true", help="generate a new host probe matrix on every call")
    parser.add_argument("--cycles", type=int, default=5)
    parser.add_argument("--profile", action="store_true", help="capture only warm joins with CUDA profiler API")
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("--cycles must be positive")
    bridge = Bridge(args.library)
    check_edges(bridge)
    check_upload_retry(bridge)
    check_probe_count_limit(bridge)
    check_magnitude_limits(bridge)
    result = {"edge_checks": "passed"}
    if args.fixture:
        run = run_live_fixture if args.live else run_fixture
        result.update(run(bridge, args.fixture, args.cycles, args.profile))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
