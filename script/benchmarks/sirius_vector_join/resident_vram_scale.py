"""Measure one growing FP32 document corpus through the OceanSeek/Sirius resident C ABI.

The two inputs are row-major little-endian FP32, with 18 coordinates per row by default.
Document IDs are 1-based, probe IDs are 0-based. Each timed call submits the
same 1,000 probes together and returns the nearest k IDs and distances per probe.
SQL ingestion/dispatch and a full-corpus correctness oracle are separate.
--measure-cold must be run in a fresh process; it starts before loading CUDA
and the bridge and includes reading/uploading the corpus and the first result.
"""

import argparse
import ctypes as ct
import hashlib
import json
import os
from pathlib import Path
import resource
from statistics import median
import threading
from time import perf_counter, thread_time

import numpy as np

from check_resident_join import Bridge
from upstream_scale_verify import precise_distances, validate_ranking


PROBES = 1000
MIB = 1 << 20


class Memory(ct.Structure):
    _fields_ = [('version', ct.c_uint)] + [
        (name, ct.c_ulonglong) for name in ('total', 'reserved', 'free', 'used')]


class Process(ct.Structure):
    _fields_ = [('pid', ct.c_uint), ('used', ct.c_ulonglong),
                ('gpu_instance', ct.c_uint), ('compute_instance', ct.c_uint)]


class Monitor:
    """Sample NVML on CUDA device zero (including CUDA_VISIBLE_DEVICES remapping)."""

    def __init__(self):
        self.cuda = ct.CDLL('libcudart.so.12')
        self.nvml = ct.CDLL('libnvidia-ml.so.1')
        self.check(self.nvml.nvmlInit_v2())
        pci = ct.create_string_buffer(32)
        self.check(self.cuda.cudaDeviceGetPCIBusId(pci, len(pci), 0))
        self.device = ct.c_void_p()
        self.check(self.nvml.nvmlDeviceGetHandleByPciBusId_v2(pci, ct.byref(self.device)))
        self.pci = pci.value.decode()
        self.stop_event = threading.Event()
        self.interval = 0.025
        self.stats = {'samples': 0}
        self.error = None

    @staticmethod
    def check(status):
        if status:
            raise RuntimeError(f'NVIDIA memory query failed with status {status}')

    def read(self):
        m = Memory(version=ct.sizeof(Memory) | (2 << 24))
        self.check(self.nvml.nvmlDeviceGetMemoryInfo_v2(self.device, ct.byref(m)))
        n = ct.c_uint()
        query = self.nvml.nvmlDeviceGetComputeRunningProcesses_v3
        status = query(self.device, ct.byref(n), None)
        if status not in (0, 7):  # NVML_ERROR_INSUFFICIENT_SIZE reports the required count.
            self.check(status)
        processes = (Process * (n.value + 8))()
        n.value = len(processes)
        self.check(query(self.device, ct.byref(n), processes))
        own = next((p.used for p in processes[:n.value] if p.pid == os.getpid()), 0)
        return dict(total=m.total, used=m.used, free=m.free, reserved=m.reserved, process_used=own)

    def cuda_memory(self):
        free, total = ct.c_size_t(), ct.c_size_t()
        self.check(self.cuda.cudaMemGetInfo(ct.byref(free), ct.byref(total)))
        return dict(free=free.value, total=total.value)

    def record(self):
        sample = self.read()
        for key in ('used', 'process_used'):
            self.stats['peak_'+key] = max(sample[key], self.stats.get('peak_'+key, 0))
        self.stats['minimum_free'] = min(sample['free'], self.stats.get('minimum_free', sample['free']))
        for line in Path('/proc/self/status').read_text().splitlines():
            if line.startswith('VmSwap:'):
                swap = int(line.split()[1]) * 1024
                self.stats['peak_host_swap_bytes'] = max(swap, self.stats.get('peak_host_swap_bytes', 0))
                break
        self.stats['samples'] += 1

    def poll(self):
        try:
            while not self.stop_event.wait(self.interval):
                self.record()
        except Exception as exc:
            self.error = exc

    def __enter__(self):
        self.record()
        self.thread = threading.Thread(target=self.poll, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, typ, value, traceback):
        self.stop_event.set()
        self.thread.join()
        self.record()
        self.check(self.nvml.nvmlShutdown())
        if self.error is not None and typ is None:
            raise self.error


def storage_io_bytes():
    """Linux process storage accounting, including read-ahead (excludes page-cache hits)."""
    counters = dict(line.split(': ') for line in Path('/proc/self/io').read_text().splitlines())
    return {key: int(counters[key]) for key in ('read_bytes', 'write_bytes')}


def run(args):
    dims = args.dimensions
    k = args.k
    device_bytes_per_row = 4 * (dims + 1)  # Coordinates and the cuVS cosine norm.
    queries = np.fromfile(args.queries, dtype='<f4').reshape(PROBES, dims)
    query_ids = np.arange(PROBES, dtype='<i8')
    payload_bytes = args.rows * dims * 4
    if args.documents.stat().st_size < payload_bytes:
        raise ValueError('Corpus file is shorter than the requested prefix')
    if args.ready_rows is not None and int(args.ready_rows.read_text()) < args.rows:
        raise ValueError('The generator has not published the requested prefix')
    meminfo = Path('/proc/meminfo')
    if meminfo.is_file():
        available_kib = next(int(line.split()[1]) for line in meminfo.read_text().splitlines()
                             if line.startswith('MemAvailable:'))
        if available_kib * 1024 < args.rows * 8 + min(args.rows, args.chunk_rows) * dims * 4 + 2 * 1024 * MIB:
            raise ValueError('Insufficient host memory for document IDs, upload buffer and 2 GiB reserve')

    # Input files and a prepared host probe matrix are the common starting
    # point. No CUDA/NVML calls or dynamic bridge load precede this timestamp.
    cold_io_start = storage_io_bytes() if args.measure_cold else None
    cold_start = perf_counter()
    monitor = Monitor()
    digest = hashlib.sha256() if args.hash_documents else None
    with monitor:
        before = monitor.read()
        bridge = Bridge(args.library)
        cuda = monitor.cuda_memory()
        initialized = monitor.read()
        available = min(cuda['free'], initialized['free'])
        guard = (args.keep_free_mib + args.workspace_mib) * MIB
        if args.rows * device_bytes_per_row + guard > available:
            raise ValueError(f'{args.rows} documents exceed available budget; at most '
                             f'{max(0, available-guard)//device_bytes_per_row} at the selected margin')

        cold_init_ms = (perf_counter() - cold_start) * 1000
        start = perf_counter()
        with bridge.handle(args.rows, dims) as corpus, args.documents.open('rb') as source:
            create_ms = (perf_counter() - start) * 1000
            read_ms, read_cpu_ms, ids_ms = 0.0, 0.0, 0.0
            hash_ms, upload_ms, release_ms = 0.0, 0.0, 0.0
            progress_bytes = 4 << 30
            for first in range(0, args.rows, args.chunk_rows):
                count = min(args.chunk_rows, args.rows-first)
                start = perf_counter()
                cpu_start = thread_time()
                values = np.fromfile(source, dtype='<f4', count=count * dims).reshape(count, dims)
                read_cpu_ms += (thread_time() - cpu_start) * 1000
                read_ms += (perf_counter() - start) * 1000
                start = perf_counter()
                ids = np.arange(first + 1, first + count + 1, dtype='<i8')
                ids_ms += (perf_counter() - start) * 1000
                if digest is not None:
                    start = perf_counter()
                    digest.update(values)
                    hash_ms += (perf_counter() - start) * 1000
                start = perf_counter()
                bridge.check(bridge.upload(corpus, first, ids, values))
                release_start = perf_counter()
                del values, ids
                release_ms += (perf_counter() - release_start) * 1000
                upload_ms += (release_start - start) * 1000
                if (first + count) * dims * 4 >= progress_bytes:
                    print(f'Uploaded {first + count:,}/{args.rows:,} documents', flush=True)
                    progress_bytes += 4 << 30

            start = perf_counter()
            bridge.check(bridge.lib.sirius_resident_finalize(corpus))
            finalize_ms = (perf_counter() - start) * 1000
            pinned = monitor.read()
            pinned_cuda = monitor.cuda_memory()
            if min(pinned_cuda['free'], pinned['free']) < guard:
                raise ValueError('Remaining device memory after finalize fell below workspace and free margin')
            print(f'All {args.rows:,} documents resident, {pinned["free"]/MIB:.0f} MiB free before search', flush=True)
            elapsed, previous_ids = [], None
            warm_reads = []
            warm_writes = []
            distance_checks = []
            cold_metrics = {}
            for trial in range(args.runs + 1):
                if monitor.read()['free'] < guard:
                    raise ValueError('Another GPU allocation consumed the search margin')
                if args.measure_cold and trial > 0:
                    warm_io_start = storage_io_bytes()
                capture = args.profile_warm and trial == 1
                if capture:
                    monitor.check(monitor.cuda.cudaProfilerStart())
                start = perf_counter()
                try:
                    qids, hits, distances = bridge.search_host(corpus, query_ids, queries, k, k)
                    finish = perf_counter()
                finally:
                    if capture:
                        monitor.check(monitor.cuda.cudaProfilerStop())
                elapsed.append((finish - start) * 1000)
                if args.measure_cold:
                    end_io = storage_io_bytes()
                    if trial == 0:
                        cold_metrics = dict(
                            cold_first_request_ms=(finish - cold_start) * 1000,
                            cuda_and_bridge_init_ms=cold_init_ms,
                            cold_process_storage_read_bytes=end_io['read_bytes'] - cold_io_start['read_bytes'],
                            cold_process_storage_write_bytes=end_io['write_bytes'] - cold_io_start['write_bytes'],
                            cold_timing='Fresh process, host queries ready: CUDA/bridge initialization, ID allocation, '
                                        'corpus read, validation, upload and index construction, first full GPU join '
                                        f'through the synchronous return of all {PROBES*k:,} IDs and distances. '
                                        'Excludes preparing inputs, integrity hashing and the correctness oracle.')
                    else:
                        warm_reads.append(end_io['read_bytes'] - warm_io_start['read_bytes'])
                        warm_writes.append(end_io['write_bytes'] - warm_io_start['write_bytes'])
                print(f'Full search {len(elapsed)}: {elapsed[-1]:.3f} ms', flush=True)
                np.testing.assert_array_equal(qids, query_ids)
                if np.any(hits < 1) or np.any(hits > args.rows):
                    raise ValueError('Out-of-range returned document ID')
                validate_ranking(hits, distances)
                if previous_ids is not None:
                    np.testing.assert_array_equal(hits, previous_ids)
                previous_ids = hits.copy()
                if args.measure_cold:
                    distance_checks.append(distances.copy())
            if args.measure_cold:
                cold_metrics['warm_process_storage_read_bytes'] = warm_reads
                cold_metrics['warm_process_storage_write_bytes'] = warm_writes
            # Exclude the subsequent file-backed FP64 verification from the join's host RSS.
            join_host_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
            with args.documents.open('rb') as f:
                mapped = np.memmap(f, mode='r', dtype='<f4', shape=(args.rows, dims))
                exact = precise_distances(mapped, queries.astype(np.float64), hits)
                del mapped
            np.testing.assert_allclose(distances, exact, atol=2e-5, rtol=0)
            if args.measure_cold:
                cold_metrics['returned_winner_distance_error_by_sweep'] = []
                for values in distance_checks:
                    np.testing.assert_allclose(values, exact, atol=2e-5, rtol=0)
                    cold_metrics['returned_winner_distance_error_by_sweep'].append(
                        float(np.max(np.abs(values - exact))))
        released = monitor.read()
    scope = ('Process-cold resident C ABI request including corpus preparation'
             if args.measure_cold else f'One fresh-probe resident C ABI call, k={k}; GPU coordinates and norms already resident')
    if args.measure_cold and args.runs:
        scope += ', followed by resident warm sweeps'
    # Existing Top-1 reports store one scalar per probe.
    output_shape = (PROBES,) if k == 1 else (PROBES, k)
    return dict(**cold_metrics, scope=scope, warm_profile_capture=args.profile_warm,
                rows=args.rows, probes=PROBES, dimensions=dims, k=k, doc_id_first=1, doc_id_last=args.rows,
                queries_sha256=hashlib.sha256(queries).hexdigest(), comparisons=args.rows*PROBES,
                corpus_sha256=digest.hexdigest() if digest is not None else None,
                corpus_fp32_bytes=payload_bytes, device_norm_bytes=args.rows*4, host_id_bytes=args.rows*8,
                device_pci=monitor.pci, keep_free_mib=args.keep_free_mib, workspace_mib=args.workspace_mib,
                nvml_before=before, nvml_initialized=initialized, nvml_pinned=pinned, cuda_pinned=pinned_cuda,
                nvml_released=released, nvml_sampling_interval_ms=monitor.interval*1000,
                nvml_sampled=monitor.stats, host_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024,
                join_host_peak_rss_bytes=join_host_peak,
                allocate_ms=create_ms, host_read_and_ids_ms=read_ms+ids_ms, corpus_hash_ms=hash_ms,
                file_read_ms=read_ms, file_read_thread_cpu_ms=read_cpu_ms, id_generation_ms=ids_ms,
                upload_and_validation_ms=upload_ms+release_ms, bridge_upload_ms=upload_ms, buffer_release_ms=release_ms,
                finalize_ms=finalize_ms, first_search_ms=elapsed[0], warm_ms=elapsed[1:],
                median_ms=median(elapsed[1:]) if args.runs else None,
                winner_distance_max_fp64_error=float(np.max(np.abs(distances-exact))),
                ids=hits.reshape(output_shape).tolist(), distances=distances.reshape(output_shape).tolist())


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    for flag in ('documents', 'queries', 'library', 'output'):
        p.add_argument('--'+flag, type=Path, required=True)
    p.add_argument('--ready-rows', type=Path, help='Generator watermark if data generation is concurrent')
    p.add_argument('--rows', type=int, required=True)
    p.add_argument('--dimensions', type=int, default=18)
    p.add_argument('--k', type=int, default=1, help='Neighbors per query (1 to 64, at most the corpus size)')
    p.add_argument('--chunk-rows', type=int, default=262144)
    p.add_argument('--runs', type=int, default=3,
                   help='Additional warm sweeps. Use 0 with --measure-cold for a cold-only CUDA profile.')
    mode = p.add_mutually_exclusive_group()
    mode.add_argument('--hash-documents', action='store_true', help='Hash the actual FP32 prefix during upload')
    mode.add_argument('--measure-cold', action='store_true',
                      help='Time the first entire request in a fresh process, including CUDA and corpus loading')
    mode.add_argument('--profile-warm', action='store_true',
                      help='Capture only the first warm search under Nsight Systems using cudaProfilerApi; '
                           'run separately from latency measurements')
    p.add_argument('--keep-free-mib', type=int, default=1536)
    p.add_argument('--workspace-mib', type=int, default=768)
    args = p.parse_args()
    if not 1 <= args.k <= min(64, args.rows):
        p.error('--k must be between 1 and min(64, rows)')
    if args.runs < 0 or (args.runs == 0 and not args.measure_cold):
        p.error('--runs must be positive, or zero with --measure-cold')
    if not (1 <= args.rows <= 2**31-1 and 1 <= args.dimensions <= 16384 and args.chunk_rows > 0
            and args.keep_free_mib >= 1024 and args.workspace_mib >= 512):
        p.error('Invalid row count, dimensions, runs, upload chunk, or device reserve')
    record = run(args)
    args.output.write_text(json.dumps(record, indent=2, allow_nan=False)+'\n')
    summary = ['rows', 'nvml_pinned', 'nvml_sampled', 'median_ms', 'winner_distance_max_fp64_error']
    if args.measure_cold:
        summary.extend(['cold_first_request_ms', 'file_read_ms', 'bridge_upload_ms', 'first_search_ms'])
    print(json.dumps({key: record[key] for key in summary}))
