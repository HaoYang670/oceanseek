"""Exercise the mapped GPU batch ABI and optionally check the C++ control against FP64."""

import argparse
import ctypes as ct
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from io import StringIO
import json
import mmap
from pathlib import Path
import re
import subprocess

import numpy as np


class Bridge:
    def __init__(self, path):
        self.lib = ct.CDLL(str(path.resolve()))
        ptr, i64 = ct.c_void_p, ct.c_int64
        self.lib.sirius_host_create.argtypes = [ptr, i64, i64, i64, ct.POINTER(ptr)]
        self.lib.sirius_host_search_rows.argtypes = [ptr, ptr, ptr, i64, ptr, ptr]
        self.lib.sirius_host_error.restype = ct.c_char_p
        self.lib.sirius_host_destroy.argtypes = [ptr]
        self.lib.sirius_host_destroy.restype = None

    @contextmanager
    def context(self, queries, k):
        handle = ct.c_void_p()
        rc = self.lib.sirius_host_create(queries.ctypes.data, *queries.shape, k, ct.byref(handle))
        if rc:
            raise ValueError(self.lib.sirius_host_error().decode())
        try:
            yield handle
        finally:
            self.lib.sirius_host_destroy(handle)

    def search(self, handle, addresses, ids, nq, k, expect_error=None):
        ix = np.empty((nq, min(k, len(ids))), dtype=np.int64)
        ds = np.empty(ix.shape, dtype=np.float32)
        rc = self.lib.sirius_host_search_rows(handle, addresses.ctypes.data, ids.ctypes.data,
                                              len(ids), ix.ctypes.data, ds.ctypes.data)
        if expect_error:
            assert rc and expect_error in self.lib.sirius_host_error().decode()
            assert rc == (2 if expect_error == "finite nonzero" else 1)
        elif rc:
            raise ValueError(self.lib.sirius_host_error().decode())
        return ix, ds


def check_batch(bridge):
    queries = np.array([[1, 0, 0], [0, 1, 0]], np.float32)
    page = mmap.PAGESIZE
    with mmap.mmap(-1, 6 * page) as arena:
        base = ct.addressof(ct.c_char.from_buffer(arena))
        sources = [base + page - 1, base + 5 * page - 2]
        vector = np.array([1, 0, 0], np.float32)
        for p in sources:
            ct.memmove(p, vector.ctypes.data, vector.nbytes)
        # Identical vectors, overlapping pointers, one page crossing and a disconnected range.
        rows = np.array(sources * 1024, np.uintp)
        ids = np.arange(len(rows), 0, -1, dtype=np.int64) * 1000003 - 2**62
        ids[0], ids[-1] = np.iinfo(np.int64).max, np.iinfo(np.int64).min

        def verify(n):
            with bridge.context(queries, 5) as ctx:
                ix, ds = bridge.search(ctx, rows[:n], ids[:n], 2, 5)
                wanted = np.argsort(ids[:n])[:5]
                for q in range(2):
                    np.testing.assert_array_equal(ix[q], wanted)
                    np.testing.assert_array_equal(ds[q], np.full(len(wanted), q))

        # Both contexts borrow the same pages, and the last batch is shorter than k.
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(verify, [len(rows), len(rows), 2, 2]))

        # Leave the second range registered by an external owner. The first range
        # must be rolled back, the external registration must survive, and retry must work.
        runtime = bridge.lib  # Resolve CUDA through the exact runtime linked by the bridge.
        runtime.cudaHostRegister.argtypes = [ct.c_void_p, ct.c_size_t, ct.c_uint]
        runtime.cudaHostUnregister.argtypes = [ct.c_void_p]
        foreign = base + 5 * page
        assert runtime.cudaHostRegister(foreign, page, 2) == 0
        try:
            with bridge.context(queries, 5) as ctx:
                bridge.search(ctx, rows, ids, 2, 5, "register native corpus pages")
            assert runtime.cudaHostRegister(base, 2 * page, 2) == 0
            assert runtime.cudaHostUnregister(base) == 0
        finally:
            assert runtime.cudaHostUnregister(foreign) == 0
        verify(len(rows))
        with bridge.context(queries, 5) as ctx:
            bad_ptr = np.array([0], np.uintp)
            bridge.search(ctx, bad_ptr, ids[:1], 2, 5, "invalid corpus row address")
            bridge.search(ctx, rows, np.empty(4097, np.int64), 2, 5, "supported shape")
            for bad in (0, np.nan, np.inf):
                vec = np.full(3, bad, np.float32)
                ct.memmove(sources[1], vec.ctypes.data, vec.nbytes)
                bridge.search(ctx, rows, ids, 2, 5, "finite nonzero")
        # Both probe dispatches, >1 shared-memory chunk, and all shape maxima.
        q = np.ones((128, 16384), np.float32)
        with bridge.context(q, 64) as ctx:
            ix, ds = bridge.search(ctx, np.array([q.ctypes.data], np.uintp), ids[:1], 128, 64)
            np.testing.assert_array_equal(ix, 0)
            np.testing.assert_array_equal(ds, 0)


def check_control(executable, fixture, batch_rows, mode):
    corpus_path, queries_path = fixture / "corpus.bin", fixture / "queries.bin"
    result = subprocess.run([executable, corpus_path, queries_path, str(batch_rows), mode],
                            capture_output=True, text=True, check=True)
    output = np.loadtxt(StringIO(result.stdout), delimiter=",").reshape(64, 10, 3)
    times = [float(x) for x in re.findall(r"elapsed_ms=(\S+)", result.stderr)]
    assert len(times) == 5
    corpus = np.memmap(corpus_path, mode="r", dtype=np.float32, shape=(32768, 768))
    probes = np.memmap(queries_path, mode="r", dtype=np.float32, shape=(64, 768)).astype(np.float64)
    probes /= np.linalg.norm(probes, axis=1, keepdims=True)
    matrix = np.empty((64, len(corpus)), np.float64)
    for first in range(0, len(corpus), 1024):
        vectors = corpus[first:first + 1024].astype(np.float64)
        vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
        matrix[:, first:first + len(vectors)] = 1 - probes @ vectors.T
    order = np.argsort(matrix, axis=1)[:, :10]
    expected = np.take_along_axis(matrix, order, axis=1)
    np.testing.assert_array_equal(output[:, :, 0], np.broadcast_to(np.arange(64)[:, None], (64, 10)))
    np.testing.assert_array_equal(output[:, :, 1], ((order * 8191 + 17) % 32768 - 16384) * 1000003)
    np.testing.assert_allclose(output[:, :, 2], expected, rtol=0, atol=2e-6)
    print(json.dumps(dict(mode=mode, elapsed_ms=times, warm_median_ms=float(np.median(times[1:])),
                          matched_ids=640, max_abs_error=float(np.max(np.abs(output[:, :, 2] - expected))))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("--control", type=Path)
    parser.add_argument("--fixture", type=Path)
    parser.add_argument("--batch-rows", type=int, default=1000)
    parser.add_argument("--mode", choices=("scatter", "scatter-row"), default="scatter")
    args = parser.parse_args()
    if bool(args.control) != bool(args.fixture):
        parser.error("--control and --fixture must be supplied together")
    check_batch(Bridge(args.library))
    print("Mapped batch edge cases passed.")
    if args.control:
        check_control(args.control.resolve(), args.fixture, args.batch_rows, args.mode)
