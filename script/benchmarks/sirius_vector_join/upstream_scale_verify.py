"""Audit scaled FP32 search winners against an exhaustive FP64 cosine oracle."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np


DIMS = 18
PROBES = 1000


def precise_distances(docs, queries, doc_ids):
    selected = docs[doc_ids - 1].astype(np.float64)
    dots = np.einsum('ij,ij->i', queries, selected)
    return 1.0 - dots / (np.linalg.norm(queries, axis=1) * np.linalg.norm(selected, axis=1))


def cpu_top1(docs, queries):
    """Scale each dot by the document norm before selection; the query norm is constant per probe."""
    best = np.full(len(queries), -np.inf)
    winners = np.zeros(len(queries), dtype=np.int64)
    qids = np.arange(len(queries))
    for first in range(0, len(docs), 1024):
        chunk = docs[first:first + 1024].astype(np.float64)
        scores = queries @ chunk.T
        scores /= np.linalg.norm(chunk, axis=1)[None, :]
        idx = scores.argmax(axis=1)
        values = scores[qids, idx]
        update = values > best
        winners[update] = first + idx[update] + 1
        best[update] = values[update]
    return winners, 1.0 - best / np.linalg.norm(queries, axis=1)


def verify_winners(result, docs, queries, true_ids, true_dist, strict_ids):
    ids = np.asarray(result['ids'])
    fp32 = np.asarray(result['distances'], dtype=np.float64)
    if (ids.shape != (PROBES,) or ids.dtype.kind not in 'iu' or fp32.shape != (PROBES,)
            or np.any((ids < 1) | (ids > len(docs)))):
        raise ValueError('Missing query or out-of-range FP32 winner')
    exact_winner_dist = precise_distances(docs, queries, ids)
    errors = np.abs(fp32 - exact_winner_dist)
    deficit = exact_winner_dist - true_dist
    if not np.all(np.isfinite(errors)) or errors.max() > 2e-5:
        raise ValueError('FP32 returned distance exceeds the cosine error tolerance')
    if deficit.min() < -5e-14:
        raise ValueError('FP32 candidate beats the exhaustive FP64 oracle by more than round-off')
    if deficit.max() > 2e-5:
        q = int(deficit.argmax())
        raise ValueError(f'Query {q}: FP32 winner {ids[q]} is {deficit[q]:.8g} above the FP64 optimum')
    misses = np.flatnonzero(ids != true_ids)
    if strict_ids and len(misses):
        raise ValueError(f'FP32 Top-1 document differs from the FP64 reference for {len(misses)} queries')
    return dict(
        matching_fp64_ids=PROBES - len(misses), top1_recall=float(1 - len(misses) / PROBES),
        max_reported_distance_error=float(errors.max()),
        max_fp64_distance_above_optimum=float(np.maximum(deficit, 0).max()),
        distinct_id_mismatches=[dict(query_id=int(q), fp32_id=int(ids[q]), fp64_id=int(true_ids[q]),
                                     fp64_distance_gap=float(deficit[q])) for q in misses])


def run(args):
    dimensions = getattr(args, 'dimensions', DIMS)
    docs = np.memmap(args.documents, dtype='<f4', mode='r', shape=(args.rows, dimensions))
    queries_f32 = np.fromfile(args.queries, dtype='<f4').reshape(PROBES, dimensions)
    query_hash = hashlib.sha256(queries_f32).hexdigest()
    queries = queries_f32.astype(np.float64)
    truth = np.genfromtxt(args.oracle, delimiter='\t', names=True, dtype=['i8', 'i8', 'f8'])
    qids = np.arange(PROBES)
    if not np.array_equal(truth['query_id'], qids):
        raise ValueError('The reference must contain each original query ID in order')
    true_ids, true_dist = truth['document_id'], truth['cosine_distance']
    if np.any((true_ids < 1) | (true_ids > len(docs))):
        raise ValueError('Oracle returned an out-of-range document ID')
    if not np.allclose(precise_distances(docs, queries, true_ids), true_dist, rtol=0, atol=5e-14):
        raise ValueError('Stored FP64 oracle distance differs from direct FP64 dot/norm calculation')
    report = dict(rows=len(docs), queries=PROBES, dimensions=dimensions, top_k=1,
                  queries_sha256=query_hash,
                  oracle_tsv_sha256=hashlib.sha256(args.oracle.read_bytes()).hexdigest())
    if args.cpu_reference:
        cpu_ids, cpu_dist = cpu_top1(docs, queries)
        max_error = float(np.max(np.abs(cpu_dist - true_dist)))
        if not np.array_equal(cpu_ids, true_ids) or not np.allclose(cpu_dist, true_dist, rtol=0, atol=5e-14):
            raise ValueError('Independent exhaustive CPU FP64 reference disagrees with the GPU FP64 oracle')
        report['cpu_oracle_check'] = dict(queries_matching_ids=PROBES, max_abs_distance_error=max_error)
    if args.bridge:
        bridge = json.loads(args.bridge.read_text())
        if (bridge['rows'] != len(docs) or bridge.get('dimensions', DIMS) != dimensions
                or bridge['queries_sha256'] != query_hash):
            raise ValueError('Bridge output and reference use different inputs')
        report['bridge_check'] = verify_winners(bridge, docs, queries, true_ids, true_dist, args.strict_ids)
    if args.cpu_sweeps:
        cpu = json.loads(args.cpu_sweeps.read_text())
        if (cpu['rows'], cpu['queries'], cpu['dimensions']) != (len(docs), PROBES, dimensions):
            raise ValueError('CPU output and reference use different shapes')
        if not cpu['sweeps']:
            raise ValueError('Expected a CPU cold sweep and any following warm sweeps')
        report['cpu_sweep_checks'] = [
            verify_winners(sweep, docs, queries, true_ids, true_dist, args.strict_ids)
            for sweep in cpu['sweeps']]
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--documents', type=Path, required=True)
    parser.add_argument('--queries', type=Path, required=True)
    parser.add_argument('--rows', type=int, required=True)
    parser.add_argument('--dimensions', type=int, default=DIMS, help='Width of each FP32 vector (default: 18)')
    parser.add_argument('--oracle', type=Path, required=True)
    parser.add_argument('--bridge', type=Path, help='JSON output from resident_vram_scale.py')
    parser.add_argument('--cpu-sweeps', type=Path, help='Verify each sweep from upstream_scale_cpu.cpp')
    parser.add_argument('--strict-ids', action='store_true', help='Require exact FP64 winner ID agreement')
    parser.add_argument('--cpu-reference', action='store_true',
                        help='Independently check every cosine comparison on CPU; use small stages for calibration')
    args = parser.parse_args()
    if args.rows <= 0 or args.dimensions <= 0 or not (args.bridge or args.cpu_sweeps or args.cpu_reference):
        parser.error('positive row and dimension counts and at least one verification mode are required')
    print(json.dumps(run(args), indent=2, allow_nan=False))
