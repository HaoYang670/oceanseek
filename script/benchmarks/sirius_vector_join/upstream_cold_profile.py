"""Summarize one cold-only resident_vram_scale.py run and its Nsight Systems SQLite export.

GPU timings use CUDA activity intervals. The file timer measures np.fromfile,
including host allocation and copying. Runtime calls overlap device activity
and include process teardown. All durations are milliseconds.
"""
import argparse
from collections import Counter, defaultdict
from contextlib import closing
import json
from pathlib import Path
import sqlite3


def busy_ns(events):
    """Length of the union of the intervals on the profiler's common clock."""
    end = None
    total = 0
    for event in sorted(events, key=lambda row: row['start']):
        start, stop = event['start'], event['end']
        if stop < start:
            raise ValueError('Invalid CUDA activity interval')
        if end is None or start >= end:
            total += stop - start
        elif stop > end:
            total += stop - end
        end = stop if end is None else max(end, stop)
    return total


def total_ns(events):
    return sum(e['end'] - e['start'] for e in events)


def summarize(events, field):
    groups = defaultdict(list)
    for row in events:
        groups[row[field]].append(row)
    result = []
    for name, group in groups.items():
        item = {field: name, 'calls': len(group), 'total_ms': total_ns(group) / 1e6}
        if field == 'direction':
            item['bytes'] = sum(e['bytes'] for e in group)
        result.append(item)
    return sorted(result, key=lambda item: item['total_ms'], reverse=True)


def analyze(db, run):
    if run.get('warm_ms') != [] or 'cold_first_request_ms' not in run or 'file_read_ms' not in run:
        raise ValueError('Expected resident_vram_scale.py --measure-cold --runs 0')
    db.row_factory = sqlite3.Row
    kernels = db.execute('''
        SELECT k.start, k.end, k.streamId, k.correlationId, s.value AS name
        FROM CUPTI_ACTIVITY_KIND_KERNEL k JOIN StringIds s ON s.id=k.shortName
        ORDER BY k.start''').fetchall()
    copies = db.execute('''
        SELECT m.start, m.end, m.streamId, m.correlationId, m.bytes, kind.label AS direction
        FROM CUPTI_ACTIVITY_KIND_MEMCPY m JOIN ENUM_CUDA_MEMCPY_OPER kind ON kind.id=m.copyKind
        ORDER BY m.start''').fetchall()
    runtime = db.execute('''
        SELECT r.start, r.end, r.globalTid, r.correlationId, s.value AS name
        FROM CUPTI_ACTIVITY_KIND_RUNTIME r JOIN StringIds s ON s.id=r.nameId
        ORDER BY r.globalTid, r.start''').fetchall()
    warnings = [row[0] for row in db.execute('SELECT text FROM DIAGNOSTIC_EVENT WHERE severity IN (2, 3)')]

    uploads = [e for e in copies if e['direction'] == 'Host-to-Device']
    downloads = [e for e in copies if e['direction'] == 'Device-to-Host']
    if not uploads or not kernels:
        raise ValueError('Missing GPU uploads or kernels')
    # The bridge completes snapshot preparation before uploading the full
    # query matrix in one copy. The only downloads are the IDs and distances.
    query = uploads[-1]
    corpus = uploads[:-1]
    build = [e for e in kernels if e['start'] < query['start']]
    search = [e for e in kernels if e['start'] >= query['start']]
    gemm = [e for e in kernels if 'sgemm' in e['name'].lower()]
    result_count = run['probes'] * run['k']
    kernel_busy = busy_ns(kernels)
    copy_busy = busy_ns(copies)
    gpu_busy = busy_ns(kernels + copies)
    # upload_vectors synchronizes every corpus copy on the caller's thread.
    # The wall interval includes launch, staging and wait as well as device DMA.
    corpus_ids = {e['correlationId'] for e in corpus}
    copy_sync_ns = [sync['end'] - copy['start'] for copy, sync in zip(runtime, runtime[1:])
                    if copy['correlationId'] in corpus_ids and copy['globalTid'] == sync['globalTid']
                    and sync['name'].startswith('cudaStreamSynchronize')]

    def correlated(prefix, activities):
        # Every launch or copy should correspond to one device event in this run.
        expected = Counter(r['correlationId'] for r in runtime if r['name'].startswith(prefix))
        return expected == Counter(a['correlationId'] for a in activities)

    # Each upload synchronizes before the next read and all builds and searches
    # occur after the final read. Each device activity belongs to a single stream.
    cold_ms = run['cold_first_request_ms']
    read_ms = run['file_read_ms']
    other_ms = cold_ms - read_ms - gpu_busy / 1e6
    checks = dict(
        corpus_bytes=sum(e['bytes'] for e in corpus) == run['rows'] * run['dimensions'] * 4,
        query_bytes=query['bytes'] == run['probes'] * run['dimensions'] * 4,
        result_bytes=sorted(e['bytes'] for e in downloads) == [result_count * 4, result_count * 8],
        kernel_correlations=correlated('cudaLaunchKernel', kernels),
        copy_correlations=correlated('cudaMemcpy', copies),
        corpus_synchronizations=len(copy_sync_ns) == len(corpus),
        build_and_search=bool(build and search),
        single_stream=len({e['streamId'] for e in kernels + copies}) == 1,
        serial_activity=gpu_busy == total_ns(kernels) + total_ns(copies),
        within_cold_wall=other_ms >= 0,
    )
    return dict(
        dimensions=run['dimensions'], rows=run['rows'], probes=run['probes'], k=run['k'],
        cold_first_request_ms=cold_ms, file_read_ms=read_ms, other_wall_ms=other_ms,
        file_read_pct=100 * read_ms / cold_ms,
        kernel_pct=100 * kernel_busy / 1e6 / cold_ms,
        copy_pct=100 * copy_busy / 1e6 / cold_ms,
        other_pct=100 * other_ms / cold_ms,
        kernel_ms=kernel_busy / 1e6, kernel_sum_ms=total_ns(kernels) / 1e6,
        build_kernel_ms=busy_ns(build) / 1e6, search_kernel_ms=busy_ns(search) / 1e6,
        sgemm_ms=busy_ns(gemm) / 1e6, kernels=summarize(kernels, 'name'),
        h2d_ms=busy_ns(uploads) / 1e6, d2h_ms=busy_ns(downloads) / 1e6,
        corpus_h2d_ms=busy_ns(corpus) / 1e6, query_h2d_ms=busy_ns([query]) / 1e6,
        corpus_copy_sync_wall_ms=sum(copy_sync_ns) / 1e6,
        h2d_bytes=sum(e['bytes'] for e in uploads), d2h_bytes=sum(e['bytes'] for e in downloads),
        copy_ms=copy_busy / 1e6, copies=summarize(copies, 'direction'),
        gpu_busy_ms=gpu_busy / 1e6, overlap_ms=(kernel_busy + copy_busy - gpu_busy) / 1e6,
        cuda_api=summarize(runtime, 'name'), checks=checks, warnings=warnings)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sqlite', type=Path, required=True)
    parser.add_argument('--run', type=Path, required=True, help='JSON emitted by the profiled worker')
    args = parser.parse_args()
    with closing(sqlite3.connect(args.sqlite.resolve().as_uri() + '?mode=ro', uri=True)) as connection:
        profile = analyze(connection, json.loads(args.run.read_text()))
    print(json.dumps(profile, indent=2, allow_nan=False))
    failed = [key for key, value in profile['checks'].items() if not value]
    if failed:
        parser.exit(1, 'Failed checks: ' + ', '.join(failed) + '\n')
