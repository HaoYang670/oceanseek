"""Direct Sirius SQL control for the OceanSeek vector-index freeze replay."""

from operator import itemgetter
from pathlib import Path
import tempfile
from time import perf_counter_ns


def setup_sirius(stack, extension, doc_ids, docs, probes, batch_size):
    """Return a timed full-loop callable; pinning and probe-file creation happen here."""
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    dims = docs.shape[1]
    if len(doc_ids) != len(docs) or probes.shape[1] != dims or batch_size < 1:
        raise ValueError('Expected one document ID per vector, matching dimensions and a positive batch size')
    if docs.dtype != '<f4' or probes.dtype != '<f4':
        raise ValueError('Expected source FP32 document and query vectors')

    def arrow_table(ids, vectors):
        coords = pa.FixedSizeListArray.from_arrays(pa.array(vectors.reshape(-1)), dims)
        return pa.table({'id': pa.array(ids, type=pa.int64()), 'v': coords})

    temp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
    db = stack.enter_context(duckdb.connect(str(temp / 'replay.duckdb'), config={
        'threads': 4, 'memory_limit': '4GB', 'allow_unsigned_extensions': 'true',
    }))
    db.register('input_docs', arrow_table(doc_ids, docs))
    try:
        db.execute(f'CREATE TABLE corpus AS SELECT id, v::FLOAT[{dims}] AS v FROM input_docs')
    finally:
        db.unregister('input_docs')
    db.execute('CHECKPOINT')
    extension_sql = str(Path(extension).resolve(strict=True)).replace("'", "''")
    db.execute(f"LOAD '{extension_sql}'")
    db.execute('SET gpu_execution=true')
    start = perf_counter_ns()
    db.execute("FROM pin_table(name => 'corpus', tier => 'gpu', format => 'duckdb')").fetchall()
    pin_ms = (perf_counter_ns() - start) / 1e6
    stack.callback(db.execute, "FROM unpin_table('corpus')")

    statements = []
    start = perf_counter_ns()
    for first in range(0, len(probes), batch_size):
        end = min(first + batch_size, len(probes))
        file = temp / f'probes_{first}.parquet'
        pq.write_table(arrow_table(range(first, end), probes[first:end]), file,
                       compression=None, use_dictionary=False)
        file_sql = str(file).replace("'", "''")
        statements.append(f"""
            SELECT left_id, right_id, distance FROM sirius_knn_join_rel(
                (SELECT id, v::FLOAT[{dims}] AS v FROM read_parquet('{file_sql}')),
                'v','corpus','v',metric => 'cosine',search_mode => 'exact',output_type => 'distance',
                k => 1,left_output_columns => ['id'],right_output_columns => ['id'])
        """)
    prepare_ms = (perf_counter_ns() - start) / 1e6

    def full_loop():
        rows = []
        for sql in statements:
            rows.extend(db.execute(sql).fetchall())
        # The SQL operator does not promise output order. Expose the same
        # per-probe ordering as the integrated batch API and time its restoration.
        rows.sort(key=itemgetter(0))
        return rows

    return full_loop, {
        'operator': 'sirius_knn_join_rel, exact cosine top-1',
        'duckdb_version': duckdb.__version__, 'pyarrow_version': pa.__version__,
        'corpus_pin_ms': pin_ms, 'probe_parquet_prepare_ms': prepare_ms,
        'query_files_per_loop': len(statements),
        'timing': 'From prepared inputs: read one uncompressed Parquet file per batch, '
                  'run direct GPU SQL, fetch all triples and restore original query order. '
                  'Corpus staging and pinning, probe file creation and SQL string construction are excluded.',
    }
