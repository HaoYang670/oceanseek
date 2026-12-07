# Batched vector search with Sirius

This experiment evaluates an explicit batch of independent searches over one eligible set of documents. For 64 probes and top-10 retrieval, the result contains up to 640 triples of probe ID, document ID and distance. Each probe gets its own ranking.

## Result on the RTX 8000

**One 64-probe Sirius SQL join took 2.27 ms warm. The same 64 probes submitted individually to the same join operator took 133.69 ms, a 59× difference.** Both searched 32,768 resident 768-dimensional FP32 vectors using exact cosine top-10. All 640 neighbor IDs matched DuckDB's exact CPU SQL reference. The largest absolute distance error across those two SQL variants was 2.4e-7. Timings include fetching every result and use the median of five alternating warm runs. An independent run of the paired control measured 2.54 ms versus 136.75 ms.

The first 64-probe join took 58.57 ms after pinning. Reading the binary fixture, creating DuckDB tables and checkpointing took 1.59 s. Loading the extension took 407 ms, pinning the corpus took 59.31 ms and pinning the 64-probe table took 2.49 ms. This favors a long-lived worker that reuses an eligible corpus across batches. A separate test of 64 parameterized `sirius_knn_search` calls took 3.90 s and includes a different executor path and Python binding of each 768-component vector. [Recorded SQL output](rtx8000-sql.json)

OceanSeek end-to-end speedup is open. Its documented Compose deployment calls for 32 GiB of available RAM; the test host had about 21 GiB available when checked. We exercised the comparison runner's staging, GPU join and result validation with a simulated source and non-contiguous application IDs. The live OceanSeek query, native index plan, recall and complete hybrid-request latency still need measurement. [OceanSeek deployment guide](https://docs.oceanbase.com/oceanseek/V4.6.3-get-started-with-oceanseek)

## Where it fits in OceanSeek

OceanSeek already accepts multiple KNN clauses in a hybrid search. Those clauses contribute to **one** ranked list. The HNSW adapter constructs a VSAG query dataset with one element; the exact scan evaluates one search vector against batches of candidate rows. Sirius's `vector-join` branch accepts a table of probes and a table of vectors. Its `per-row` mode computes one top-k per probe.

- [OceanSeek multi-KNN resolver](https://github.com/HaoYang670/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/src/sql/hybrid_search/ob_hybrid_search_dsl_resolver.cpp#L6011-L6039) and [document-level fusion](https://github.com/HaoYang670/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/src/sql/das/iter/ob_das_fusion_iter.cpp#L1565-L1633)
- [OceanSeek HNSW adapter](https://github.com/HaoYang670/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/deps/oblib/src/lib/vector/ob_vsag_adaptor.cpp#L1358-L1404) and [filtered exact scan](https://github.com/HaoYang670/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/src/sql/das/iter/ob_das_vec_index_brute_scan_iter.cpp#L386-L518)
- [Sirius per-row top-k SQL tests](https://github.com/sirius-db/sirius/blob/946eb4093b19b542d67366152732fb690fe74de1/test/cpp/integration/test_gpu_execution_vector_join_exact_per_row.cpp)

The most promising integration is the vector retrieval step of a batch API or bulk SQL job. Group probes that share the tenant, read snapshot, eligible rows, embedding column, distance metric and k. Apply access controls and shared filters **before** top-k. A post-filter can discard the nearest ineligible document and miss the nearest eligible one. Return document keys and distances to OceanSeek for row lookup and per-probe text/scalar fusion. A reusable device copy needs a defined snapshot lifetime, update/delete handling and eviction. An immutable snapshot is sufficient for this experiment.

For a native prototype, the existing code generator already selects among brute force, HNSW and IVF scan types. An opt-in batched exact retrieval path could dispatch one eligible partition at a time. With disjoint document keys, taking each partition's local top-k and merging those lists per probe yields the global exact top-k under the same ordering. The cache key must include the effective read version. OceanSeek uses the SQL transaction snapshot for synchronous vector scans and a published partition snapshot for async vector indexes. [Scan selection](https://github.com/HaoYang670/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/src/sql/code_generator/ob_hybrid_search_cg_service_vec.cpp#L446-L539) · [Read snapshot selection](https://github.com/HaoYang670/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/src/sql/das/iter/ob_das_vec_index_scan_iter.cpp#L107-L130)

## Local kernel measurement

The fixture contains 32,768 seeded, normalized FP32 corpus vectors with 768 components, up to 256 probes and k=10. On a Quadro RTX 8000 using CUDA 12.9 and cuVS 27.02.00a44, the 64-probe call took **0.972 ms**. Issuing the identical 64 probes sequentially to the same resident cuVS index took **14.301 ms**. Both returned all 640 expected IDs. The maximum absolute distance error across batch sizes was 2.1e-7.

| Probes per call | Resident cuVS batch, ms | CPU exact batch, ms | Top-10 IDs matched |
| ---: | ---: | ---: | ---: |
| 1 | 0.235 | 10.301 | 10/10 |
| 8 | 0.336 | 15.007 | 80/80 |
| 64 | 0.972 | 24.773 | 640/640 |
| 256 | 2.127 | 47.015 | 2,560/2,560 |

These are medians of seven warm runs. GPU timing includes probe upload, exact cosine search, synchronization, and downloading IDs and distances. Uploading the 96 MiB corpus took **23.548 ms** separately. Brute-force index construction plus destruction took 0.263 ms. The CPU reference uses eight OpenBLAS threads for a batched matrix multiply and OpenMP for top-k. The host had other compilation work, so CPU timings can vary. SQL execution, filtering, snapshot export, batching delay, and hybrid fusion are outside this measurement.

To reproduce from this directory, set `P` to a Linux x86-64 CUDA 12 environment containing cuVS C headers/libraries, DLPack, CUDA development headers and OpenBLAS.

```sh
g++ -O3 -fopenmp -std=c++17 -I"$P/include" -I"$P/targets/x86_64-linux/include" \
  cuvs_batch.cpp -L"$P/lib" -Wl,-rpath-link,"$P/lib" -lcuvs_c -lcudart -lblas -o /tmp/cuvs_batch
env LD_LIBRARY_PATH="$P/lib:$P/targets/x86_64-linux/lib" \
  OPENBLAS_NUM_THREADS=8 OMP_NUM_THREADS=8 /tmp/cuvs_batch
```

## Running the Sirius SQL feature branch

The local SM75 build used Sirius `946eb409`, its DuckDB 1.5.6 submodule, CUDA 12.9, cuDF 27.02.00a335 and cuVS 27.02.00a44. The cuDF and cuVS artifacts in the branch's original lockfile returned HTTP 404. Re-solving those nightly dependencies exposed one cuDF API change. The included patch updates three Parquet metadata calls to accept a shared pointer from the reader. It applies to this specific revision and cuDF build.

From this benchmark directory, save its location as `BENCH_DIR=$PWD`. In a separate Sirius checkout at the pinned commit, use Pixi and run:

```sh
git submodule update --init --depth=1 --jobs 3 duckdb substrait cucascade
pixi update --no-install -e cuda12 -p linux-64-cuda12 libcuvs libcudf libcuvs-headers librmm libraft-headers
pixi update --no-install -e cuda12 -p linux-64-cuda12 libkvikio libucxx ucxx
export CONDA_OVERRIDE_CUDA=12.9
pixi install --locked -e cuda12
git apply "$BENCH_DIR/cudf-a335.patch"
pixi run -e cuda12 env CMAKE_BUILD_PARALLEL_LEVEL=6 CUDAARCHS=75 CARGO_BUILD_JOBS=2 \
  make TEST_BUILD_TARGET= 'MAIN_BUILD_TARGETS=duckdb sirius_loadable_extension'
```

Set `P` to the resulting `.pixi/envs/cuda12` directory and compile the cuVS benchmark as above. The fixture writer creates a new directory containing the exact FP32 inputs. The SQL driver needs NumPy, PyArrow and the matching Python DuckDB client. It checks each per-probe result against exact CPU SQL and measures one GPU batch join, 64 singleton joins using the same operator, and 64 calls to the single-probe search function. The singleton tables are prepared and pinned before timing.

```sh
env LD_LIBRARY_PATH="$P/lib:$P/targets/x86_64-linux/lib" /tmp/cuvs_batch --write-fixture /tmp/sirius-vectors
export SIRIUS_CONFIG_FILE="$BENCH_DIR/sirius.yaml"
pixi run -e cuda12 python "$BENCH_DIR/sirius_sql.py" --fixture /tmp/sirius-vectors \
  --extension "$PWD/build/release/extension/sirius/sirius.duckdb_extension"
```

## Comparing the databases

`compare.py` is a client-side experiment. It opens one read-only repeatable-read OceanSeek transaction, stages eligible vectors and application IDs in a temporary DuckDB database, checkpoints, pins both tables, and calls `sirius_knn_join`. It compares every returned ID and distance with an exact OceanSeek SQL query per probe from the same transaction. With `--ann` it also times `ORDER BY distance APPROXIMATE LIMIT k`, computes recall@k and prints the plan for the first probe. Inspect the plan to confirm the intended vector index is used.

Use a MySQL-mode OceanSeek connection and two tables or views named `sirius_bench_corpus` and `sirius_bench_probes`. Each exposes a unique signed integer `id` and dense `VECTOR(D)` column `vec`. For example, a benchmark schema could expose these views over existing tables:

```sql
CREATE VIEW sirius_bench_corpus AS
  SELECT document_id AS id, embedding AS vec FROM documents WHERE collection_id = 42;
CREATE VIEW sirius_bench_probes AS
  SELECT request_id AS id, embedding AS vec FROM query_batch WHERE batch_id = 7;
```

Supply finite vectors and avoid tied distances at the kth neighbor for strict ID comparison. The runner skips NULL vectors and rejects zero vectors when measuring cosine distance. It widens FP32 coordinates to DOUBLE before text export because the default MySQL-mode vector formatter can round to six significant digits. This prototype pays the conversion and wire costs in the staging phase. Use the same eligibility conditions for every probe in the batch. Start with a small corpus and scale only as device and local disk capacity allow.

Build [the pinned Sirius revision](https://github.com/sirius-db/sirius/tree/946eb4093b19b542d67366152732fb690fe74de1) for the test GPU. Use a Python environment with its compatible DuckDB client (the branch specifies 1.5.6), PyArrow, and PyMySQL. Supply the OceanSeek password via `OB_PASSWORD` if needed.

```sh
python compare.py --database bench --user 'bench@tenant' --host 127.0.0.1 --port 2881 \
  --dims 768 --metric cosine --k 10 --runs 5 --ann \
  --extension /path/to/sirius.duckdb_extension
```

The output separates export/staging/checkpoint, pinning, first-batch cost and each query time. Native timings include sequential client round trips. Repeat with the application's actual concurrency, shared-filter selectivity, index settings, query distribution and batch arrival rate before choosing a routing threshold. Compare latency at the required recall. Record queueing, result lookup, and fusion when evaluating the full hybrid request.
