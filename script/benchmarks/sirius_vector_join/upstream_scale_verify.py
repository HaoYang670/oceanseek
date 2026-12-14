"""Audit scaled FP32 search winners against an exhaustive FP64 cosine oracle.

The oracle TSV lists k consecutive rows per query in (distance, document ID)
order. For k > 1, JSON results use a separate list for each query.
"""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np


DIMS = 18
PROBES = 1000


def precise_distances(docs, queries, doc_ids):
    if doc_ids.ndim == 2:
        # Limit the FP64 gather to one document per query, even on wide vectors.
        return np.column_stack([precise_distances(docs, queries, rank) for rank in doc_ids.T])
    selected = docs[doc_ids - 1].astype(np.float64)
    dots = np.einsum('ij,ij->i', queries, selected)
    return 1.0 - dots / (np.linalg.norm(queries, axis=1) * np.linalg.norm(selected, axis=1))


def score_tiles(docs, queries):
    """Scale each dot by the document norm before selection; the query norm is constant per probe."""
    for first in range(0, len(docs), 1024):
        chunk = docs[first:first + 1024].astype(np.float64)
        scores = queries @ chunk.T
        scores /= np.linalg.norm(chunk, axis=1)[None, :]
        yield first, scores


def cpu_top1(docs, queries):
    best = np.full(len(queries), -np.inf)
    winners = np.zeros(len(queries), dtype=np.int64)
    qids = np.arange(len(queries))
    for first, scores in score_tiles(docs, queries):
        idx = scores.argmax(axis=1)
        values = scores[qids, idx]
        update = values > best
        winners[update] = first + idx[update] + 1
        best[update] = values[update]
    return winners, 1.0 - best / np.linalg.norm(queries, axis=1)


def cpu_topk(docs, queries, k):
    if k == 1:
        return cpu_top1(docs, queries)
    best = np.empty((len(queries), 0))
    winners = np.empty((len(queries), 0), dtype=np.int64)
    for first, scores in score_tiles(docs, queries):
        # Earlier tiles contain smaller IDs, so stable selection breaks ties by ID.
        ids = np.arange(first + 1, first + scores.shape[1] + 1)
        candidates = np.concatenate((winners, np.broadcast_to(ids, scores.shape)), axis=1)
        combined = np.concatenate((best, scores), axis=1)
        order = np.argsort(-combined, axis=1, kind='stable')[:, :k]
        winners = np.take_along_axis(candidates, order, axis=1)
        best = np.take_along_axis(combined, order, axis=1)
    return winners, 1.0 - best / np.linalg.norm(queries, axis=1)[:, None]


def validate_ranking(ids, distances):
    if not np.all(np.isfinite(distances) & (distances >= 0) & (distances <= 2)):
        raise ValueError('Invalid cosine distance in ranked results')
    if np.any(np.diff(np.sort(ids, axis=1), axis=1) == 0):
        raise ValueError('Duplicate document ID for the same query')
    ties = distances[:, 1:] == distances[:, :-1]
    if np.any(np.diff(distances, axis=1) < 0) or np.any(ties & (ids[:, 1:] < ids[:, :-1])):
        raise ValueError('Expected neighbors ordered by increasing distance, then document ID')


def compare_topk(ids, exact_dist, true_ids, true_dist, errors, strict_ids):
    # FP32 ties can swap two winners. Only a separately sorted FP64 set of distances
    # is bounded below, rank by rank, by the exhaustive FP64 oracle.
    if np.any(np.sort(exact_dist, axis=1) < true_dist - 5e-14):
        raise ValueError('FP32 candidates beat the exhaustive FP64 oracle by more than round-off')
    gap = exact_dist - true_dist
    max_gap = float(np.max(np.abs(gap)))
    if max_gap > 2e-5:
        raise ValueError(f'FP64 gap at a returned rank exceeds the cosine tolerance: {max_gap:.8g}')
    mismatches = np.argwhere(ids != true_ids)
    if strict_ids and len(mismatches):
        raise ValueError(f'FP32 Top-{ids.shape[1]} order differs from the FP64 oracle in {len(mismatches)} positions')
    overlap = (ids[:, :, None] == true_ids[:, None, :]).any(axis=2)
    return dict(
        matching_fp64_ids=int(overlap.sum()), top_k_recall=float(overlap.mean()),
        queries_matching_sets=int(overlap.all(axis=1).sum()),
        matching_fp64_ranks=ids.size - len(mismatches),
        queries_matching_order=int((ids == true_ids).all(axis=1).sum()),
        max_reported_distance_error=float(errors.max()), max_abs_fp64_rank_gap=max_gap,
        max_fp64_distance_above_optimum=float(np.maximum(gap, 0).max()),
        rank_mismatches=[dict(query_id=int(q), rank=int(rank + 1), fp32_id=int(ids[q, rank]),
                              fp64_id=int(true_ids[q, rank]), fp64_distance_gap=float(gap[q, rank]))
                         for q, rank in mismatches[:10]])


def verify_winners(result, docs, queries, true_ids, true_dist, strict_ids):
    ids = np.asarray(result['ids'])
    fp32 = np.asarray(result['distances'], dtype=np.float64)
    if (ids.shape != true_ids.shape or ids.dtype.kind not in 'iu' or fp32.shape != true_dist.shape
            or np.any((ids < 1) | (ids > len(docs)))):
        raise ValueError('Missing query or out-of-range FP32 winner')
    if ids.ndim == 2:
        validate_ranking(ids, fp32)
    exact_winner_dist = precise_distances(docs, queries, ids)
    errors = np.abs(fp32 - exact_winner_dist)
    if not np.all(np.isfinite(errors)) or errors.max() > 2e-5:
        raise ValueError('FP32 returned distance exceeds the cosine error tolerance')
    if ids.ndim == 2:
        return compare_topk(ids, exact_winner_dist, true_ids, true_dist, errors, strict_ids)
    deficit = exact_winner_dist - true_dist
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
    k = getattr(args, 'k', 1)
    if not 1 <= k <= min(64, args.rows):
        raise ValueError('Expected 1 <= k <= 64 and at least k documents')
    docs = np.memmap(args.documents, dtype='<f4', mode='r', shape=(args.rows, dimensions))
    queries_f32 = np.fromfile(args.queries, dtype='<f4').reshape(PROBES, dimensions)
    query_hash = hashlib.sha256(queries_f32).hexdigest()
    queries = queries_f32.astype(np.float64)
    truth = np.genfromtxt(args.oracle, delimiter='\t', names=True, dtype=['i8', 'i8', 'f8'])
    qids = np.repeat(np.arange(PROBES), k)
    if not np.array_equal(truth['query_id'], qids):
        raise ValueError('The reference must contain each original query ID in order')
    true_ids, true_dist = truth['document_id'], truth['cosine_distance']
    if np.any((true_ids < 1) | (true_ids > len(docs))):
        raise ValueError('Oracle returned an out-of-range document ID')
    if k > 1:
        true_ids = true_ids.reshape(PROBES, k)
        true_dist = true_dist.reshape(PROBES, k)
        validate_ranking(true_ids, true_dist)
    if not np.allclose(precise_distances(docs, queries, true_ids), true_dist, rtol=0, atol=5e-14):
        raise ValueError('Stored FP64 oracle distance differs from direct FP64 dot/norm calculation')
    report = dict(rows=len(docs), queries=PROBES, dimensions=dimensions, top_k=k,
                  queries_sha256=query_hash,
                  oracle_tsv_sha256=hashlib.sha256(args.oracle.read_bytes()).hexdigest())
    if args.cpu_reference:
        cpu_ids, cpu_dist = cpu_topk(docs, queries, k)
        max_error = float(np.max(np.abs(cpu_dist - true_dist)))
        if not np.array_equal(cpu_ids, true_ids) or not np.allclose(cpu_dist, true_dist, rtol=0, atol=5e-14):
            raise ValueError('Independent exhaustive CPU FP64 reference disagrees with the GPU FP64 oracle')
        report['cpu_oracle_check'] = dict(queries_matching_ids=PROBES, max_abs_distance_error=max_error)
    if args.bridge:
        bridge = json.loads(args.bridge.read_text())
        if (bridge['rows'] != len(docs) or bridge.get('dimensions', DIMS) != dimensions
                or bridge.get('k', 1) != k or bridge.get('probes', PROBES) != PROBES
                or bridge['queries_sha256'] != query_hash):
            raise ValueError('Bridge output and reference use different inputs')
        report['bridge_check'] = verify_winners(bridge, docs, queries, true_ids, true_dist, args.strict_ids)
    if args.cpu_sweeps:
        cpu = json.loads(args.cpu_sweeps.read_text())
        cpu_shape = (cpu['rows'], cpu['queries'], cpu['dimensions'], cpu.get('top_k', 1))
        if cpu_shape != (len(docs), PROBES, dimensions, k):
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
    parser.add_argument('--k', type=int, default=1, help='Ranked neighbors per query (1–64, default: 1)')
    parser.add_argument('--oracle', type=Path, required=True)
    parser.add_argument('--bridge', type=Path, help='JSON output from resident_vram_scale.py')
    parser.add_argument('--cpu-sweeps', type=Path, help='Verify each sweep from upstream_scale_cpu.cpp')
    parser.add_argument('--strict-ids', action='store_true', help='Require FP64 document IDs at every rank')
    parser.add_argument('--cpu-reference', action='store_true',
                        help='Independently check every cosine comparison on CPU; use small stages for calibration')
    args = parser.parse_args()
    if args.rows <= 0 or args.dimensions <= 0 or not (args.bridge or args.cpu_sweeps or args.cpu_reference):
        parser.error('positive row and dimension counts and at least one verification mode are required')
    print(json.dumps(run(args), indent=2, allow_nan=False))
