# Batched vector search with Sirius

This experiment evaluates an explicit batch of independent searches over one eligible set of documents. For 64 probes and top-10 retrieval, the result contains up to 640 triples of probe ID, document ID and distance. Each probe gets its own ranking.

## GPU validation of resident vectors

The [resident bridge](sirius_resident.cpp) uploads each document batch directly into its final device allocation. A [CUDA kernel](sirius_row_cosine.cu) checks each row in place and rescales extreme finite values by a power of two to keep FP32 cosine arithmetic in range. A zero row, infinity or NaN rejects the batch. The bridge reads back a four-byte status before accepting the IDs and advancing the upload offset. On failure, the caller can retry that offset. Fresh host queries use the same kernel, including when the corpus is empty. The CPU still checks IDs and batch metadata.

The validation runs during upload because the SQL pin operation must report invalid coordinates immediately. Sirius computes document norms during finalization. One successful upload now requires one host-to-device copy and one status response. The former bridge scanned coordinates on the CPU and divided large calls into 4 MiB chunks. Rebuild the bridge with `build_sirius_host_batch.sh` and run `python3 check_resident_join.py "$LIBRARY"` to exercise invalid rows, retry, subnormal and large coordinates, and concurrent joins.

### Effect on cold and warm GPU joins

The following measurements compare two builds of the same GPU join on the RTX 8000. Each processes **1,597,830 documents, 1,000 queries and cosine Top-10** outside SQL. We alternated the previous and updated bridges, using three fresh processes per build and width. Both linked the same Sirius CUDA object. The table shows unprofiled medians in seconds for a complete batch. Cold includes loading the evicted file and preparing a new snapshot. Warm repeats the search on that snapshot.

| Dimensions | Cold before | Cold after | Cold latency reduction | Warm before | Warm after |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 768 | 5.796 | 5.342 | 7.8% | 0.279 | 0.277 |
| 1,024 | 7.557 | 6.898 | 8.7% | 0.325 | 0.321 |
| 1,536 | 11.087 | 10.266 | 7.4% | 0.464 | 0.460 |
| 2,048 | 14.708 | 13.428 | 8.7% | 0.595 | 0.590 |
| 3,072 | 21.839 | 20.108 | 7.9% | 0.860 | 0.861 |

At 3,072D, the original host validation took 2.603 s in a separate timed control. The new GPU validation kernels took 0.033 s for the corpus in a separate Nsight trace. The full request saved 1.731 s. In these profiles, document transfer time increased from 3.006 s to 4.087 s as the number of copies decreased from 4,779 to 98. The source file read still took a median 14.677 s after the change. The 98 document batches and one probe batch returned 396 bytes of status in total.

In a second 3,072D comparison, both bridges received **341 rows per upload**, matching the 4 MiB batch limit of the SQL snapshot loader. Both then issued one document transfer per call. The median cold request fell from 21.086 s to 19.530 s (7.4%). The file read took 14.334 s in both runs. This control exercises the bridge directly and excludes SQL dispatch and native table scans.

All cold and warm runs returned the same 10,000 IDs and FP32 distances as the original GPU build at their respective widths. This preserves the FP64 near-tie differences documented below. We observed zero swap, zero timed cold storage writes and zero warm disk I/O. [Matched trials, validation timings and transfer counts](upstream-device-validation-results.json)

To repeat the comparison, follow the [dimension sweep commands](#reproducing-the-dimension-sweep-and-the-768d-comparison) with the capacity library from commit `2e807b3b` and a second library built from the updated sources. Run both with 16,384 rows per upload. The original dimension sweep and cold profiles below used the CPU validation build.

## Top-10 vector join from 768 to 3,072 dimensions

Each full batch searches **1,597,830 documents for 1,000 queries** and returns 10,000 ranked neighbors. Both workers score all 1,597,830,000 pairs with FP32 cosine similarity outside SQL. We extended the [OceanSeek synthetic generator](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/mittest/simple_server/vector_index/test_vector_index_utils.cpp#L44-L112) to each width, grouping the same seeded coordinate streams into wider rows. CPU and GPU read identical document and query bytes at each width. This row count lets the widest input fit in the same **18.29 GiB** coordinate budget as the earlier 6,391,320-row 768D run.

| Dimensions | CPU cold (s) | GPU cold (s) | Cold speedup | CPU warm (s) | GPU warm (s) | Warm speedup |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 768 | 6.817 | 5.880 | 1.16× | 3.452 | 0.277 | 12.48× |
| 1,024 | 9.380 | 7.660 | 1.22× | 4.464 | 0.317 | 14.10× |
| 1,536 | 13.816 | 11.172 | 1.24× | 6.606 | 0.453 | 14.59× |
| 2,048 | 18.541 | 14.699 | 1.26× | 8.639 | 0.586 | 14.75× |
| 3,072 | 27.802 | 21.775 | 1.28× | 12.991 | 0.867 | 14.98× |

The table shows medians of three fresh processes per path and width. Speedups divide the unrounded CPU median by the GPU median. Cold includes reading the evicted input, preparing the corpus and returning the first batch. Warm repeats the batch in the same process with all documents resident. The 3,072D CPU warm samples were 16.577, 12.991 and 12.754 seconds, compared with 0.870, 0.867 and 0.865 seconds on GPU.

The eight-core i7-10700K worker used OpenBLAS to score 256 documents against all 1,000 queries at once, then AVX2 to update its Top-10 lists. The RTX 8000 worker used the same resident Sirius GPU bridge at every width. In separate warm profiles, FP32 matrix multiplication grew from 224 ms to 810 ms as dimensions quadrupled. Other kernels together took 44–48 ms per batch. On the 3,072D cold path, reading the documents and creating IDs took 14.61 s and validating and uploading them took 5.94 s.

| Dimensions | Peak CPU worker RAM (GiB) | Peak GPU worker VRAM (GiB) | GPU IDs matching FP64 out of 10,000 | Matrix multiplication share of GPU kernel time |
| ---: | ---: | ---: | ---: | ---: |
| 768 | 4.60 | 5.25 | 9,999 | 82.3% |
| 1,024 | 6.12 | 6.77 | 9,999 | 85.9% |
| 1,536 | 9.18 | 9.82 | 10,000 | 89.7% |
| 2,048 | 12.23 | 12.87 | 9,996 | 92.2% |
| 3,072 | 18.33 | 18.97 | 9,996 | 94.6% |

We compared each query's ten IDs with an independent exhaustive FP64 reference. CPU matched all ten IDs per query at every width. The largest difference in true cosine distance between an omitted and a selected neighbor on GPU was 0.00000142. At 3,072D, GPU matched the full FP64 order for 975 of 1,000 queries and first place for 999. The results include per-rank checks and all changes in set membership.

All 30 workers had swap disabled and recorded zero swap, zero cold writes and zero warm disk I/O. Every normalized CPU corpus page was resident after each sweep. The GPU retained coordinates, norms and search workspace in VRAM, with a separate 12.19 MiB ID map on the host. Each trace recorded one query upload and exactly 120,000 bytes of results downloaded. Nsight flagged possible missing events. Runtime and activity counts matched for kernels, transfers, allocations and frees at all five widths. [Per-run timings, residency, FP64 comparisons and GPU traces](upstream-top10-dimensions-results.json) · [Reproduction commands](#reproducing-the-dimension-sweep-and-the-768d-comparison)

## Exact 768D vector join on CPU and GPU

We used **6,391,320 documents and 1,000 queries**, all 768-dimensional FP32 vectors. We regenerated both inputs using the [OceanSeek test's MT19937 generator](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/mittest/simple_server/vector_index/test_vector_index_utils.cpp#L44-L112), retaining the seeds and extending the width from 18 to 768. Top-1 and Top-10 used byte-identical inputs and the same GPU library. Both joins ran directly outside SQL and evaluated cosine similarity for all 6,391,320,000 pairs.

| Seconds per complete batch | Optimized CPU join | Sirius GPU join | GPU speedup |
| --- | ---: | ---: | ---: |
| Top-1 cold, including corpus preparation | 27.246 | 22.489 | **1.21×** |
| Top-1 warm, full corpus resident | 13.125 | 1.083 | **12.12×** |
| Top-10 cold, including corpus preparation | 27.428 | 22.395 | **1.22×** |
| Top-10 warm, full corpus resident | 13.193 | 1.089 | **12.12×** |

Each value is the median of three fresh processes per path and K. Each process started with the queries ready and zero document pages in the Linux file cache, then repeated the full join once against resident vectors. Speedups use unrounded medians.

### Top-10 results

Increasing K from 1 to 10 raised both warm medians by about 0.5%, within the observed run-to-run variation. Both paths do the same matrix multiplication for either K. The eight-core CPU checks eight scores at a time with AVX2 and updates each query's sorted list only for competitive candidates. It merges the eight workers' lists at the end. The Sirius GPU receives all 1,000 queries in a single call. Matrix multiplication accounted for 82.7% of summed kernel time in a separate warm trace.

Each cold and warm sweep returned all **10,000** document IDs in the exhaustive FP64 reference for their respective queries. The CPU matched the full order for 999 of 1,000 queries, the GPU for 997. The differences were adjacent swaps with FP64 cosine distance gaps of at most 0.0000004. CPU and GPU agreed with each other on the full order for 998 queries. Every first-place ID matched the previous Top-1 run.

The CPU worker peaked at 18.32 GiB RSS with all 4,793,490 corpus pages resident after every sweep. The GPU worker peaked at 18.98 GiB VRAM. Both had zero swap, zero warm storage I/O and zero cold storage writes. The GPU trace captured a 3,072,000-byte query upload, 120,000 bytes of results downloaded and exclusively device-backed GPU workspace. Nsight flagged possible missing events. Runtime and activity counts matched for all 203 kernels, three transfers, 111 allocations and 111 frees. [Top-10 trials, ranking differences, memory checks and trace](upstream-768d-top10-results.json)

### Top-1 results

Every cold and warm sweep matched all 1,000 IDs from an independent exhaustive FP64 calculation. The largest absolute distance error was below 0.000001. [Top-1 trials, build details, spill checks and GPU profile](upstream-768d-join-results.json)

The Intel Core i7-10700K worker used eight physical cores, one OpenBLAS thread per worker, and AVX2 Top-1 reduction. A small calibration favored scoring all 1,000 probes against 256 documents per matrix multiplication. The CPU overlapped input reads with normalization and scoring. The Quadro RTX 8000 worker used the integration's capacity build of the Sirius resident C ABI. On a cold GPU run, reading documents and creating IDs took a median 14.67 s, and validation and upload took 6.30 s.

**Residency.** Each worker had swap disabled, with zero measured swap. The CPU worker peaked at 18.31 GiB RSS. All 4,793,490 pages of its normalized corpus were resident after every sweep. The GPU worker peaked at 18.98 GiB VRAM, including 18.31 GiB of coordinates and norms. Host memory included a 48.76 MiB ID map. Both workers recorded zero warm storage reads or writes, and zero cold storage writes.

A separate warm Nsight Systems capture recorded a single 3,072,000-byte upload of query coordinates and two downloads totaling 12,000 bytes of results. All 111 workspace allocations were on device. No unified memory migration was observed. FP32 matrix multiplication took 84% of summed kernel time. Nsight flagged possible missing CUDA events. Runtime and activity counts agreed for all 203 kernels, three copies, 111 allocations and 111 frees.

### Cold GPU time by stage

On the same 1,597,830-document, 1,000-query Top-10 workload, **file reads took 60.6–66.4%** of cold latency and **GPU kernels took 4.2–4.9%**. These are new cold-only measurements through the resident GPU bridge on the RTX 8000. Each row averages three fresh Nsight Systems runs with the document file evicted. The four stages add up to wall time before rounding.

| Dimensions | Total (s) | File reads (s) | CUDA transfers (s) | GPU kernels (s) | Other host and runtime (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 768 | 6.060 | 3.672 (60.6%) | 0.810 | 0.297 (4.9%) | 1.281 |
| 1,024 | 7.740 | 4.875 (63.0%) | 1.048 | 0.338 (4.4%) | 1.479 |
| 1,536 | 11.363 | 7.352 (64.7%) | 1.536 | 0.492 (4.3%) | 1.981 |
| 2,048 | 14.897 | 9.767 (65.6%) | 2.033 | 0.626 (4.2%) | 2.471 |
| 3,072 | 22.032 | 14.640 (66.4%) | 3.009 | 0.916 (4.2%) | 3.467 |

**File reads** measure the time spent in `np.fromfile`, including allocating and filling host buffers. In two separate unprofiled 3,072D controls with a fresh GPU snapshot, the file-read phase took 14.607 s with zero pages cached and 3.323 s with the whole file in the OS cache. The latter recorded zero physical reads. Total latency fell from 21.768 s to 10.541 s. The 11.28 s difference in the read phase estimates the impact of storage and cache misses on this machine.

**CUDA transfers and kernels** use recorded device activity. At 3,072D, transfers took 3.006 s for document uploads, 2.37 ms for the query matrix and 0.015 ms for the results. Kernels took 37 ms to compute document norms and 879 ms for the join, including 832 ms of matrix multiplication. Every upload finished before the next input read. The GPU intervals had no overlap, and all launch and copy counts matched their runtime records.

**Other time** includes CPU validation, ID handling, CUDA initialization, allocation, staging and synchronization overhead. At 3,072D, the bridge spent 2.605 s outside the corpus copy-and-wait calls. A separate diagnostic build timed `prepare_vectors` in `upload_vectors` with a steady clock and measured 2.603 s for validation. The main traces used the original library.

The profiled means were 1.1–1.5% above a separate unprofiled cold control at each width. All 15 traces and 15 controls returned the same IDs and distances as the prior GPU sweep. Swap usage was zero. Only the traced processes recorded small storage writes (20–24 KiB). [Cold-run samples, controls and per-kernel timings](upstream-top10-cold-profile-results.json) · [Profile commands](#profiling-the-first-gpu-request)

### Reproducing the dimension sweep and the 768D comparison

Use a fresh `WORK` directory, the CUDA 12.9 environment `P`, and the capacity library built in the scaling section below. Generate the flat document stream once. Its first 1,597,830 rows at 3,072D occupy the same bytes as 6,391,320 rows at 768D. Each narrower run reads just the prefix it needs. The generator rounds each random coordinate independently of the row boundaries.

```bash
export LD_LIBRARY_PATH="$P/lib:$P/targets/x86_64-linux/lib:${LD_LIBRARY_PATH:-}"
g++ -std=c++20 -O3 -DOCEANSEEK_BENCH_DIMS=768 upstream_scale_fixture.cpp -o "$WORK/generate"
"$WORK/generate" "$WORK/docs.f32" 6391320 4294967295
```

Run the next block separately for `dims` equal to 768, 1024, 1536, 2048 and 3072 with `rows=1597830` and `neighbors=10`. For the earlier 768D comparison, use `rows=6391320` and set `neighbors` to 1 or 10. Use an absolute path for `WORK` so the systemd worker can locate its inputs.

```bash
dims=768
rows=1597830
neighbors=10
cache_mib=$(( (rows * dims * 4 + 1048575) / 1048576 ))
out="$WORK/${rows}-${dims}d-k${neighbors}"
mkdir -p "$out"
shape=(-DOCEANSEEK_BENCH_DIMS="$dims" -DOCEANSEEK_BENCH_K="$neighbors")
g++ -std=c++20 -O3 "${shape[@]}" upstream_scale_fixture.cpp -o "$out/generate"
"$out/generate" "$out/q.f32" 1000 1804289383
g++ -std=c++17 -O3 -march=native -fopenmp "${shape[@]}" upstream_scale_cpu.cpp \
  -L"$P/lib" -Wl,-rpath,"$P/lib" -l:libopenblas.so.0 -o "$out/cpu_bench"
"$P/bin/nvcc" -std=c++17 -O3 -arch=sm_75 "${shape[@]}" -ccbin /usr/bin/g++ \
  -c upstream_scale_oracle.cu -o "$out/oracle.o"
g++ "$out/oracle.o" -L"$P/targets/x86_64-linux/lib" -lcublas -lcudart -o "$out/oracle"
"$out/oracle" "$WORK/docs.f32" "$out/q.f32" "$out" 2048 "$rows"

# Use a new zero-swap cgroup for each worker. Check after.resident_pages is zero before each run.
worker=(systemd-run --user --wait --collect --pipe -p MemorySwapMax=0)
inputs=(--documents "$WORK/docs.f32" --queries "$out/q.f32" --rows "$rows" --dimensions "$dims" --k "$neighbors")
python3 upstream_scale_file_cache.py "$WORK/docs.f32" --rows "$rows" --dimensions "$dims" --evict
"${worker[@]}" taskset -c 0-7 env OMP_PROC_BIND=true OMP_PLACES=cores OPENBLAS_NUM_THREADS=1 \
  "$out/cpu_bench" "$WORK/docs.f32" "$out/q.f32" "$rows" 1 "$cache_mib" 8 "$out/cpu.json" --require-resident
python3 upstream_scale_file_cache.py "$WORK/docs.f32" --rows "$rows" --dimensions "$dims" --evict
"${worker[@]}" env LD_LIBRARY_PATH="$LD_LIBRARY_PATH" OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
  python3 -B "$PWD/resident_vram_scale.py" "${inputs[@]}" --library "$WORK/libsirius_capacity.so" \
  --runs 1 --measure-cold --chunk-rows 16384 --keep-free-mib 2048 --workspace-mib 768 --output "$out/gpu.json"
python3 upstream_scale_verify.py "${inputs[@]}" --oracle "$out/oracle-$rows.tsv" \
  --cpu-sweeps "$out/cpu.json" --bridge "$out/gpu.json"
```

Repeat with fresh output files, alternating which worker runs first. The checker reports membership and rank agreement with FP64. Pass `--strict-ids` to require every rank to match. For the separate warm trace, replace `--measure-cold` with `--profile-warm` and run the Python command under the Nsight settings below.

### Profiling the first GPU request

Use the dimension sweep inputs and shell variables above. Set a unique `tag` per trace. Check that `after.resident_pages` is zero before starting each cold process. With `--measure-cold --runs 0`, the worker performs one search and returns an empty warm sample list. Capture the whole process so that the first CUDA calls, document uploads and norm calculation are visible.

```bash
tag="$out/cold-1"
python3 upstream_scale_file_cache.py "$WORK/docs.f32" --rows "$rows" --dimensions "$dims" --evict
"${worker[@]}" env LD_LIBRARY_PATH="$LD_LIBRARY_PATH" OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
  nsys profile --sample=none --cpuctxsw=none --trace=cuda --cuda-memory-usage=true \
  --cuda-um-cpu-page-faults=true --cuda-um-gpu-page-faults=true --output "$tag" \
  python3 -B "$PWD/resident_vram_scale.py" "${inputs[@]}" --library "$WORK/libsirius_capacity.so" \
  --runs 0 --measure-cold --chunk-rows 16384 --keep-free-mib 2048 --workspace-mib 768 --output "$tag.json"
nsys export --type sqlite --output "$tag.sqlite" "$tag.nsys-rep"
python3 upstream_cold_profile.py --sqlite "$tag.sqlite" --run "$tag.json"
```

The reader checks that each recorded CUDA launch and memory copy has a matching activity record, verifies the input and result byte counts, and checks that the device intervals are serial on one stream. The last host-to-device copy carries the queries. Kernels before that copy prepare the document snapshot, and those after it prepare the probes and execute the join. The reader supports both the original profiles and traces with GPU validation. It reports validation kernels and status transfers separately within their respective totals. Host CUDA API durations can include staging, waiting for the device and teardown. Adding them to the GPU activity times would count work twice.

For the unprofiled controls, invoke the same Python worker directly with `--measure-cold --runs 0` and a fresh output path. Evict the document prefix for the first control. For the cached-file control, read the prefix in a separate process first and check `upstream_scale_file_cache.py` without `--evict` for full residency before launching the worker.

## Largest tested corpus with the CPU and GPU searches fully in memory

We replayed the exact-search arm of OceanSeek’s `TestVectorIndexFreeze.with_base` loop. We kept its 1,000 query vectors, 18 FP32 coordinates, cosine distance and Top-1 result, then extended its seeded document generator. [Upstream workload](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/mittest/simple_server/vector_index/test_vector_index_freeze.cpp#L890-L947)

- **331,000,000 documents** fit simultaneously in the optimized CPU worker's host-memory budget and the GPU's device-memory budget, with each worker tested separately. We chose this size using available RAM on the 31.19 GiB host, subtracting 4 GiB for the system and 256 MiB for the runner, then rounding down to a million rows. The desktop RTX 8000 has 48 GiB. Host RAM set the common test size.
- **6,391,320 documents** fit one GPU snapshot in the current OceanSeek SQL integration. Its 512 MiB per-session budget charges 84 bytes per row at 18 dimensions. That covers 72 bytes of coordinates and a 4-byte cosine norm in VRAM plus an 8-byte document ID in host memory. At this size the comparison includes the original OceanSeek SQL loop.

### 6,391,320 documents through native OceanSeek SQL

| Exact path for the same 1,000 queries | Cold | Next warm | Fresh cold/warm pairs |
| --- | ---: | ---: | ---: |
| Original OceanSeek CPU, 1,000 sequential SQL statements | 875.500 s | 870.961 s | 1 |
| Optimized eight-core CPU, one batch outside SQL | **0.743 s** | 0.549 s | 3 |
| OceanSeek + Sirius, one batch SQL after snapshot pin | 2.290 s | **0.235 s** | 3 |

Three-pair values are medians. Warm GPU SQL was **2.34×** faster than the optimized CPU batch and **3,705×** faster than the original exact CPU loop. Cold GPU SQL was **382×** faster than the original loop. The standalone CPU batch finished its cold request **3.08×** faster than GPU SQL. The GPU's cold timer includes the native snapshot scan and pin, which took a median **2.006 s**. All exact paths matched all 1,000 FP64 reference document IDs in every sweep.

The original CPU plan used a table full scan and Top-N sort for each query. Both full sweeps examined **6,391,320,000** document rows. The audit captured all 1,000 SQL statements in each sweep. It recorded 26,995 physical reads cold and **zero** warm, with 26,777,000 warm data-block cache hits. SQL workarea counters recorded zero one-pass and multipass executions. The optimized CPU used 457.3 MiB peak RSS, retained every corpus page in RAM and read zero document bytes warm.

Each warm GPU SQL sweep recorded one statement, zero physical or logical table-block reads, zero table rows scanned and zero workarea spills. The observer's measured GPU-process peak was 1.12 GiB. A separate replay using the exact installed shared library confirmed a 72,000-byte query upload, 12,000 bytes downloaded and exclusively device-backed GPU workspace. The snapshot includes 438.86 MiB of FP32 coordinates plus its norms in VRAM. Host staging during the initial pin and the host ID map are included in the implementation.

The SQL CPU and GPU results use independent restarts of the dedicated observer, with database files persisted and the host filesystem cache retained. Each warm request immediately follows the cold one on the same connection. The standalone CPU used a fresh process with the input file evicted and enough host memory for the full normalized matrix. The machine had eight physical CPU cores and 31.19 GiB RAM. The SQL tenant had four CPU units and 5 GiB effective memory during these searches (6 GiB aggregate unit). Swap was disabled for the observer and each worker. Cold reads of the persisted source tables are recorded separately from search spill.

To replay, use the 300,000-row native preparation example below with `--rows 6391320 --exact-only` and the full fixture file. Run the `point-exact` and `gpu` arms after independent observer restarts. For complete SQL audit coverage across the long point-query loop, use `--workarea-stats --audit-poll-seconds 75`. The optional poller reads the audit view on a separate SQL connection. Run the CPU comparator with `6391320 1 439 8 "$WORK/cpu-small.json" --require-resident`. [Raw cold/warm samples, SQL audits and CUDA evidence](upstream-max-no-spill-results.json)

### 331 million documents through the CPU and GPU backends

| Exact search, 1,000 queries | Cold median (range) | Next warm median (range) |
| --- | ---: | ---: |
| Optimized eight-core CPU outside SQL | 37.71 s (37.36–44.28) | 27.95 s (27.68–32.37) |
| OceanSeek integration's Sirius GPU bridge, capacity build | 41.15 s (40.84–41.62) | 12.12 s (12.10–12.22) |

The CPU completed the median cold request **1.09× faster**. The GPU completed the median warm request **2.31× faster**. Each row summarizes three fresh processes. Cold starts with zero source pages in the operating system's file cache and includes loading, preparation and the first search through result return. Warm repeats the same 1,000 queries against the resident corpus. These measurements call the CPU worker and GPU bridge directly. Native OceanSeek SQL timings belong to the smaller, session-limited comparison.

The CPU worker peaked at **22.21 GiB RSS**. All 5,818,360 pages of the normalized 22.20 GiB corpus were resident after each sweep. Every warm sweep had zero logical corpus reads, physical disk reads and major page faults. Linux swap was disabled for each benchmark process and measured peak swap was zero. At least **4.77 GiB** of host memory remained available during the CPU trials.

The GPU held **23.43 GiB** of coordinates and norms in VRAM. Peak process use including workspace and runtime was **24.12 GiB**. The separate 2.47 GiB host ID map translates returned row numbers to document IDs. Warm disk reads and writes were zero. A separate Nsight Systems capture of a complete warm request saw one 72,000-byte query upload and two result downloads totaling 12,000 bytes. All captured temporary GPU allocations used device memory. The independent streamed FP64 reference checked every returned Top-1 ID. [Per-trial timings, residency checks, profiler counters and reference validation](upstream-max-no-spill-results.json)

For reproduction, use the fixture, OpenBLAS worker, capacity bridge and FP64 oracle build commands in the scaling section below. Evict the source prefix with `upstream_scale_file_cache.py --rows 331000000 --evict` and verify that its `after.resident_pages` is zero before each cold process. Pass `331000000 1 22728 8 "$WORK/cpu.json" --require-resident` after the input filenames to the CPU worker. Use `--rows 331000000 --runs 1 --measure-cold --workspace-mib 768 --keep-free-mib 2048` for the GPU driver. We ran the timed processes in separate cgroup v2 units with `MemorySwapMax=0`. For the separate transfer audit, use `nsys profile --trace=cuda --capture-range=cudaProfilerApi --capture-range-end=stop --cuda-memory-usage=true --cuda-um-cpu-page-faults=true --cuda-um-gpu-page-faults=true` and pass `--profile-warm` to the driver.

## Replaying a search loop from upstream OceanSeek

OceanSeek's `TestVectorIndexFreeze.with_base` preloads 1,000 18-dimensional vectors into a heap table, builds a cosine HNSW_SQ index, then issues 1,000 individual Top-1 searches before it starts concurrent writers. Each SQL statement computes the set difference between an exact Top-1 search and an approximate Top-1 search. An empty result means they returned the same ID. Upstream uses this to exercise its index; it does not publish latency or a speedup for this loop. [Table, index and read-only phase](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/mittest/simple_server/vector_index/test_vector_index_freeze.cpp#L890-L947) · [Loop count](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/mittest/simple_server/vector_index/test_vector_index_freeze.cpp#L161) · [Data generator and original SQL](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/mittest/simple_server/vector_index/test_vector_index_utils.cpp#L44-L130)

Our [SQL replay](upstream_freeze_search.py) keeps that static workload. It executes the original comparison statement, then runs its exact and indexed arms independently so that each query returns an ID. The 16-call GPU control presents those same 1,000 queries in 15 batches of 64 and one of 40. The one-call variant submits the entire query matrix at once. It keeps the native CPU table's original INT key and copies the same IDs and FP32 coordinates into a signed BIGINT-keyed table for the prototype's pin API. The CPU SQL texts and the GPU input records are prepared before the timed sweeps. The replay fixes and records the query RNG seed because upstream takes it from process-global `rand()`.

### All 1,000 queries in one GPU join

One `DBMS_VECTOR.SIRIUS_SEARCH_BATCH` SQL call now accepts this entire Top-1 workload. On the same rebuilt observer and pinned corpus, 16 calls took **5.15 ms** median (p95 **7.00 ms**), eight took **2.73 ms** (p95 **5.90 ms**), and one took **1.36 ms** (p95 **2.38 ms**). One call completed the sweep **3.79× faster** than 16 calls. Each sample covers all 1,000 top-1 answers, including SQL request dispatch, fetch and decoding. All paths were checked against the native exact IDs and FP64 cosine distances, using five warm-ups and 48 measured GPU sweeps per configuration with rotating execution order.

The 1,000-query request contains 80,012 bytes. Preparing it took 0.39 ms in a separate observation, and pinning the corpus in this session took 13.78 ms. Both operations were outside the SQL timers. A separate Nsight capture of the bridge on the same fixture recorded one 72,000-byte upload of query coordinates, one matrix multiplication and two result downloads totaling 12,000 bytes. The observer invokes the Sirius join once for the entire batch.

For single-SQL-call controls, direct Sirius took **7.50 ms** median reading one prewritten Parquet query batch, and native OceanSeek exact `LATERAL` took **512.44 ms** median with the queries already in a native table. The CPU execution plan used a nested loop, full scan, and top-N sort. CPU timing comprises five measured sweeps after one warm-up. [Raw timing samples, SQL plans, and GPU trace summary](upstream-call-count-results.json)

To reproduce, use the environment and connection arguments below and replace `--batch 64 --runs 5` with `--sweep-batches 64 128 1000 --runs 48 --cpu-lateral`. Keep `--sirius-extension` for the one-call direct Sirius control.

### First request after a restart, and first request after a document update

For the full 1,000-query workload, median **first-request** latency across three independent observer restarts per path was **672.90 ms** for the 1,000 native exact statements, **247.92 ms** for the 1,000 HNSW_SQ statements, **571.21 ms** for one native exact `LATERAL` statement, and **391.43 ms** for obtaining an SCN, fully pinning the corpus, and running one exact GPU search. The GPU first-request range was **378.83–400.28 ms**. Its immediately following search on the same handle took **1.19 ms** median. The indexed CPU loop was fastest on the first request in this fixture. All four paths matched all 1,000 expected IDs after each restart.

After an update on an already-running server, **GPU full refresh plus search took 3.21 ms** median, versus **523.00 ms** for native exact `LATERAL` over six paired trials. Every commit swapped two document vectors and changed 15 queries' winning IDs. The GPU loaded all 1,000 document vectors on each new pin. This small, already-accessed corpus has 72,000 bytes of FP32 coordinates. [Raw restart, next-request and post-update samples](upstream-cold-results.json)

The [cold-run driver](upstream_cold_search.py) prepares the same upstream documents, queries, native HNSW_SQ index, and BIGINT-keyed GPU source table once. It verifies all three tables against the FP32 fixture before any restarts. Each independent first-use measurement starts after a standard container restart of the dedicated observer (`docker restart --time 10`), with its data and index preserved. The host remains up, its filesystem page cache is retained, and readiness is checked with `SELECT 1`. No benchmark query, plan inspection, or GPU pin is issued before timing that arm. Connection setup, service restart/recovery, input generation and encoding are excluded.

The GPU first-use total starts before fetching the SCN and ends after fetching and decoding all 1,000 results. It includes the full corpus scan, upload, index construction and first search. The exact CPU `LATERAL` arm starts with the query vectors in a native table. For the original CPU point loops, the clock covers 1,000 successive queries on one connection starting from a newly restarted server; later queries in the loop can reuse work from earlier queries. The driver verifies the answers and checks the CPU plans after timing.

Set the same connection variables as for the warm replay, plus a unique lowercase fixture tag and a fresh local manifest path. Run in a disposable database on a dedicated test instance:

```sh
common=(--host "$OB_HOST" --port "$OB_PORT" --user "$OB_USER" --database "$OB_DB")
fixture=(--tag "$FIXTURE_TAG" --manifest "$MANIFEST")
python upstream_cold_search.py prepare "${common[@]}" "${fixture[@]}"
# Restart the test observer, wait until the tenant accepts SELECT 1, then wait two seconds.
# Run just ONE arm per independent restart: gpu, lateral, point-exact, or point-ann.
python upstream_cold_search.py measure "${common[@]}" "${fixture[@]}" --arm gpu --warm-runs 1
# After the restart trials, keep the process running for the post-update experiment.
python upstream_snapshot_refresh.py "${common[@]}" --manifest "$MANIFEST" --runs 6
python upstream_cold_search.py cleanup "${common[@]}" "${fixture[@]}"
```

The [post-update driver](upstream_snapshot_refresh.py) warms both readers, then swaps the vectors of two winning documents at their existing IDs in one transaction across both document tables. It measures a native exact CPU `LATERAL` search against the updated rows and a GPU SCN lookup, full re-pin, and first search. The write and commit are outside both read timers. It checks that the old GPU handle still returns the previous version and that the new handle and the CPU both see the new winners. It restores the original document values before exiting.

### Earlier 16-call replay and indexed CPU controls

On a Quadro RTX 8000 and an i7-10700K host, the integrated SQL path took **5.78 ms** for the **whole 1,000-query sweep**, compared with **630.77 ms** for sequential native exact SQL and **211.80 ms** for sequential indexed HNSW_SQ. With the same 16 SQL requests as the GPU path, native exact `UNION ALL` took **529.63 ms** and native indexed `UNION ALL` took **120.89 ms**. The latter used an index scan for every subquery and returned the same 1,000 nearest neighbors on this dataset. Standalone Sirius SQL took **81.18 ms** through 16 prewritten Parquet query batches; its timer includes reading the files. These are medians of five warm sweeps of the same query stream, with fetch included. Corpus pinning, input formatting and file creation were outside timing. The literal upstream `MINUS` check took **775.38 ms** and returned zero mismatches; it executes both search arms, so its time is not a single-search baseline. [All samples, plans and correctness checks](upstream-loop-results.json)

Run from this benchmark directory with `OB_PASSWORD`, `SIRIUS_CONFIG_FILE` and the CUDA library environment set as in the resident comparison below. Use an existing disposable MySQL-mode database on an observer with the resident package and a C++20 compiler for the fixture generator. The driver creates uniquely named native tables and drops them on exit.

```sh
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 python upstream_freeze_search.py \
  --host "$OB_HOST" --port "$OB_PORT" --user "$OB_USER" --database "$OB_DB" \
  --query-seed 1804289383 --batch 64 --runs 5 --sirius-extension "$SIRIUS_EXTENSION"
```

A second upstream test, `disk_bbq_sstable_10k_512d_cosine_recall_at_10`, checks 100 separate Top-10 queries over 10,000 synthetic 512-dimensional documents. Upstream compares its DiskBBQ index (`nprobe=1`) with a full-scan oracle and requires average recall of at least 0.95. On the RTX 8000 we compiled the original FP32 fixture generator functions, pinned the resulting corpus in OceanSeek, and submitted its 100 queries in two exact GPU calls (64 + 36). All 1,000 GPU output IDs matched the FP64 oracle in order. The original native DiskBBQ GTest also passed locally with recall@10 = 1.00. Its sources were unchanged; the local-only test build supplied a fail-fast stub for a missing object-storage test header. Its 591 ms case duration includes creating the SSTable, building the index, computing ground truth, searching and asserting correctness. Only recall is comparable across these two checks. [Original generator](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/unittest/storage/blocksstable/vector_index/test_disk_bbq_searcher.cpp#L1747-L1832) · [Original recall loop](https://github.com/oceanbase/oceanseek/blob/55843803438a7d4fbf7a77fd038aab21ac2c3b4c/unittest/storage/blocksstable/vector_index/test_disk_bbq_searcher.cpp#L1888-L1955)

## RAM-fit comparison: original OceanSeek CPU, optimized CPU, and integrated GPU

This local scaling of `TestVectorIndexFreeze.with_base` keeps its original 1,000 query vectors and uses the first **300,000** documents from the same generation sequence. The 18-dimensional FP32 corpus occupies **21,600,000 bytes (20.60 MiB)**, larger than the host CPU's 16 MiB last-level cache and small enough to keep in both RAM and VRAM. Every full sweep returns one nearest neighbor per query.

| Path for 1,000 queries | Cold median | Next warm median | Top-1 IDs matching the FP64 oracle |
| --- | ---: | ---: | ---: |
| Native OceanSeek CPU, 1,000 exact SQL statements | 42.44 s | 41.94 s | 1,000 / 1,000 |
| Native OceanSeek CPU, 1,000 indexed HNSW_SQ SQL statements | 659.59 ms | 301.75 ms | 934 / 1,000 |
| Native OceanSeek CPU, one exact `LATERAL` SQL | 50.33 s | 49.71 s | 1,000 / 1,000 |
| Optimized eight-core CPU, one exact batch outside SQL | **38.44 ms** | 29.35 ms | 1,000 / 1,000 |
| OceanSeek + Sirius GPU, one exact batch SQL after pin | 507.21 ms | **15.12 ms** | 1,000 / 1,000 |

Cold GPU latency was **13.19×** the optimized CPU latency. On the warm request the GPU was **1.94× faster** than the optimized CPU. The original native exact SQL loop took **2,773×** as long as the warm GPU. The optimized CPU batches the scoring work across eight cores, while the original CPU submits each probe separately. The native exact loop's three warm samples ranged from 41.47 to 61.81 s.

All 300,000 rows stayed in the optimized CPU's cache: zero logical corpus bytes reread warm, zero Linux storage reads on the warm sweeps, and zero sampled process swap. Native SQL recorded zero one-pass and multipass workarea executions during the measured sweeps. Base-table reads after a restart are expected and distinct from temp spill. In the final native point-query trials, the SQL audit captured all 1,000 statements in each warm sweep and reported zero disk reads for both the exact and indexed paths. [Raw cold/warm samples, plans, spill counters and recall](upstream-ram-fit-results.json)

The **original CPU** arms execute the exact or HNSW_SQ Top-1 branch of the upstream SQL loop separately, on one connection, 1,000 statements per sweep. We also measure a single native exact `LATERAL` SQL statement using a preloaded query table. The **optimized CPU** is the separate eight-core OpenBLAS/AVX2 implementation; it retains every normalized document in host memory. The **GPU** runs through the real OceanSeek `SIRIUS_SEARCH_BATCH` SQL entry point, with a single 1,000-probe request. The native CPU uses the original INT heap table and HNSW_SQ index. The GPU snapshot uses a bit-verified BIGINT-keyed copy of the documents.

For each native CPU/GPU path, prepare once, restart the dedicated observer before each trial, wait for the tenant to accept `SELECT 1`, wait two seconds, then run one cold sweep and its immediate warm repeat. The GPU cold timer includes the SCN lookup, reading and pinning all 300,000 native documents, and the first search through decoding all results. For the original loop only the start of the sweep is cold. In the optimized CPU arm, start a fresh process with the source file in the Linux page cache and enough space for the entire normalized matrix. Its cold timer includes loading and preparing that matrix and scoring the first full sweep. The clock excludes database/service startup, input generation, client-side probe formatting, result validation, and index provisioning. HNSW_SQ is a prebuilt approximate CPU index; report its measured recall separately from exact search.

Use the [fixture generator](upstream_scale_fixture.cpp) and the connection variables from the upstream replay. The preparation phase verifies every FP32 coordinate in the native source, GPU mirror and probe table, and saves an independently computed FP64 Top-1 oracle. Spill counters and plans are gathered outside the timed searches.

```sh
c++ -std=c++20 -O3 upstream_scale_fixture.cpp -o "$WORK/generate"
"$WORK/generate" "$WORK/docs.f32" 300000 4294967295
"$WORK/generate" "$WORK/q.f32" 1000 1804289383
common=(--host "$OB_HOST" --port "$OB_PORT" --user "$OB_USER" --database "$OB_DB")
fixture=(--tag "$FIXTURE_TAG" --manifest "$MANIFEST")
python upstream_cold_search.py prepare "${common[@]}" "${fixture[@]}" \
  --corpus "$WORK/docs.f32" --rows 300000 --load-method local --timeout-s 1200
# Repeat on a new observer process for each arm: point-exact, point-ann, lateral, gpu.
python upstream_cold_search.py measure "${common[@]}" "${fixture[@]}" \
  --arm point-exact --warm-runs 1 --workarea-stats --timeout-s 1200
# Build cpu_bench as in the 608M comparison below; its 128 MiB budget fits the full corpus.
taskset -c 0-7 env OMP_PROC_BIND=true OMP_PLACES=cores OPENBLAS_NUM_THREADS=1 \
  "$WORK/cpu_bench" "$WORK/docs.f32" "$WORK/q.f32" 300000 1 128 8 "$WORK/optimized.json"
python upstream_cold_search.py cleanup "${common[@]}" "${fixture[@]}"
```

## Scaling the upstream corpus to the RTX 8000 memory limit

We extended the upstream document generator and kept the original **1,000 query vectors, 18 FP32 coordinates and cosine Top-1**. The first 1,000 documents and all queries match the original replay byte-for-byte. The generator writes an independent row for each document, with its one-based row number as its ID. This locally scaled workload uses 640 million generated rows on disk; the largest tested prefix contains **608 million documents**.

| Execution path | Documents | Warm time for all 1,000 queries |
| --- | ---: | ---: |
| Native OceanSeek CPU, one exact `LATERAL` SQL | 100,000 | 55.55 s (one warm sweep) |
| OceanSeek + Sirius, one SQL call | 100,000 | 7.48 ms (median of 7) |
| OceanSeek + Sirius, one SQL call | 1,000,000 | 40.29 ms (median of 7) |
| Integration's resident GPU bridge, one call | 1,000,000 | 42.40 ms (median of 3) |
| Integration's resident GPU bridge, one call | 128,000,000 | 4.73 s (median of 3) |
| Integration's resident GPU bridge, one call | 608,000,000 | **22.29 s** (median of 3) |

**At 608 million documents**, the coordinates occupied **40.77 GiB** and cosine norms **2.26 GiB**, for **43.03 GiB of searchable corpus state** on the device. The benchmark process peaked at **43.75 GiB**. Board use peaked at **45.00 GiB** including other processes: **93.74% of the physical 48 GiB**, or **95.24% of usable memory** after the driver's 0.76 GiB reservation. The display was active; measured free memory stayed at or above **2.25 GiB**. The host held a separate 4.53 GiB signed document-ID map. The three warm sweeps took 22.21, 22.44 and 22.29 s, each evaluating 608 billion query–document pairs. All 1,000 returned IDs matched the independent exhaustive FP64 oracle; the largest returned-distance error was 2.86 × 10⁻⁷.

**Measurement boundaries.** Native SQL uses real stored vectors, a pinned snapshot, a pre-encoded query batch, and a full result fetch/decode. At 1 million rows the native local-file ingest took 447.32 s and the pin took 372.26 ms separately. SQL enforces a 512 MiB per-session budget and the installed bridge a 1 GiB process budget. The two largest tests therefore used the same Sirius search implementation directly through the [resident C ABI](sirius_resident.cpp) with a separate, opt-in 64 GiB admission limit. That limit counts host IDs as well as device data. The largest bridge measurement includes the 1,000-probe upload, search and returned results; no OceanSeek table of 608 million rows was loaded, and there is no native SQL latency or CPU speedup measurement at that size. [Raw timings, NVML counters, source hashes and correctness checks](upstream-vram-scale-results.json)

From this benchmark directory, use a fresh output directory on a volume with at least 46.08 GB free for the 640M input file. `SIRIUS_ROOT` denotes the pinned Sirius checkout and `P` its CUDA environment. The full stage requires sufficient free GPU memory and host RAM for its ID map. The scale runner checks current free VRAM before allocating and before each search. Reduce `--rows` on a busier or smaller card.

```sh
mkdir -p "$WORK"
c++ -std=c++20 -O3 upstream_scale_fixture.cpp -o "$WORK/generate"
"$WORK/generate" "$WORK/docs.f32" 640000000 4294967295
"$WORK/generate" "$WORK/q.f32" 1000 1804289383
SIRIUS_BENCH_RESIDENT_GIB=64 ./build_sirius_host_batch.sh "$SIRIUS_ROOT" "$WORK/libsirius_capacity.so"
export LD_LIBRARY_PATH="$P/lib:$P/targets/x86_64-linux/lib:${LD_LIBRARY_PATH:-}"
python resident_vram_scale.py --documents "$WORK/docs.f32" --queries "$WORK/q.f32" \
  --library "$WORK/libsirius_capacity.so" --rows 608000000 --runs 3 --hash-documents \
  --keep-free-mib 2048 --workspace-mib 640 --output "$WORK/bridge-608000000.json"
```

The full reference streams document tiles through an independent FP64 cuBLAS matrix multiplication and Top-1 reduction. It never materializes the entire score matrix. The checker also recomputes the FP64 distance of each actual returned document. For the native SQL control, use the connection options described above, set `OB_PASSWORD`, and run against the normal GPU-enabled observer.

```sh
"$P/bin/nvcc" -std=c++17 -O3 -arch=sm_75 -ccbin "$P/bin/g++" upstream_scale_oracle.cu \
  -L"$P/lib" -lcublas -o "$WORK/oracle"
"$WORK/oracle" "$WORK/docs.f32" "$WORK/q.f32" "$WORK" 1000000 128000000 608000000
python upstream_scale_verify.py --documents "$WORK/docs.f32" --queries "$WORK/q.f32" \
  --rows 608000000 --oracle "$WORK/oracle-608000000.tsv" --bridge "$WORK/bridge-608000000.json"
python upstream_native_scale.py "${common[@]}" --corpus "$WORK/docs.f32" --queries "$WORK/q.f32" \
  --rows 1000000 --load-method local --gpu-runs 7
```

### Cold and warm CPU/GPU comparison at 608 million documents

This capacity test uses the same stored FP32 prefix and original 1,000 queries for both backends. One sweep scores all 608 billion pairs and returns all 1,000 nearest-neighbor IDs and scores. The CPU comparator is a new exhaustive host implementation using blocked OpenBLAS SGEMM and AVX2 Top-1 on all eight physical i7-10700K cores. The GPU comparator uses the integration's resident C ABI with the actual Sirius exact search. Neither full-size timing goes through the OceanSeek SQL planner or its storage engine.

| Full sweep, seconds | Optimized 8-core CPU, median (range) | RTX 8000 GPU bridge, median (range) | Lower median latency |
| --- | ---: | ---: | --- |
| Cold first request | **65.28** (64.64–70.42) | **73.79** (73.78–73.94) | CPU, **1.13×** |
| Immediately following warm request | **56.86** (56.42–57.34) | **22.15** (22.12–22.18) | GPU, **2.57×** |

Both arms read about 40.77 GiB from storage on their cold sweeps. The CPU overlapped reading with scoring. The GPU bridge spent a median 33.30 s reading documents and creating IDs, 16.64 s validating/uploading, and 22.07 s on its first join, plus initialization and index finalization. On the warm sweeps the CPU's median storage read was 22.77 GiB and the GPU's was zero. Filesystem cache residency before each fresh process was at most 12 out of 10,687,500 document pages. All cold and warm sweeps agreed on all 1,000 FP64 reference IDs. [Raw samples, verification and cache counters](upstream-vram-cpu-gpu-results.json)

For each **cold** sample we started a new worker process with query vectors prepared and no document index. We evicted only the tested prefix of the corpus file with Linux `POSIX_FADV_DONTNEED`, then checked its residency with `mincore`. The host, filesystem metadata, system libraries and GPU driver stayed up. Cold GPU wall time includes CUDA/bridge initialization, allocation, reading/validating/uploading the corpus, building the cosine norms, and the first search through result return. The CPU reads and normalizes documents as it searches, overlapping I/O and arithmetic. The **warm** sample is the very next full sweep in the same process, with ordinary file-cache behavior. Input generation, independent validation, hashing and output-file serialization are outside these timers.

The CPU retains 18 GiB of normalized document vectors (268,435,456 rows) in 31 GiB host RAM. It streams and normalizes the remaining 22.77 GiB during each warm request. The GPU retains all 43.03 GiB of coordinates and norms in VRAM. CPU background read time overlaps its scoring time; adding those phase times would overstate wall time.

To reproduce, generate the fixture, build the capacity bridge and FP64 oracle as above. Build the host comparator against the same LP64 OpenBLAS installation. The arguments after the query file are document count, number of additional warm sweeps, host cache size in MiB, number of worker threads and output file. Use eight distinct physical cores; CPU IDs 0–7 were the physical cores on this machine.

```sh
g++ -std=c++17 -O3 -march=native -fopenmp upstream_scale_cpu.cpp \
  -L"$P/lib" -Wl,-rpath,"$P/lib" -l:libopenblas.so.0 -o "$WORK/cpu_bench"

# Repeat with a new output file per process, alternating which backend goes first.
python upstream_scale_file_cache.py "$WORK/docs.f32" --rows 608000000 --evict
taskset -c 0-7 env OMP_PROC_BIND=true OMP_PLACES=cores OPENBLAS_NUM_THREADS=1 \
  "$WORK/cpu_bench" "$WORK/docs.f32" "$WORK/q.f32" 608000000 1 18432 8 "$WORK/cpu-trial.json"
python upstream_scale_file_cache.py "$WORK/docs.f32" --rows 608000000 --evict
python resident_vram_scale.py --documents "$WORK/docs.f32" --queries "$WORK/q.f32" \
  --library "$WORK/libsirius_capacity.so" --rows 608000000 --runs 1 --measure-cold \
  --keep-free-mib 2048 --workspace-mib 640 --output "$WORK/gpu-trial.json"
```

After timing, run `upstream_scale_verify.py` against the FP64 oracle TSV using `--strict-ids` and either `--cpu-sweeps "$WORK/cpu-trial.json"` or `--bridge "$WORK/gpu-trial.json"`. The workload fits in GPU memory on this host. The timings do not establish a 608M-row native SQL or indexed-CPU speedup; the native OceanSeek SQL controls above were measured at smaller document counts.

## Measured OceanSeek and direct Sirius SQL latency

On one Quadro RTX 8000, OceanSeek returned all 640 neighbors for a newly arrived 64-probe batch in **2.13 ms median** on the primary fixture and **2.18 ms** on the held-out fixture. These times include packing the new FP32 vectors, sending the SQL request, exact cosine search of 32,768 × 768 vectors, fetching the result and decoding it. Both medians beat the historical **2.27 ms** direct Sirius SQL median with probes already in VRAM and the **2.73 ms** acceptance ceiling. Fresh-client p95 was **2.96 ms** and **3.92 ms**, respectively.

The primary run used a native memtable. The held-out run used a compacted SSTable and a different seed for new queries. The matched warm measurements below give primary and held-out medians, in that order.

- **Queries already in VRAM, 30 distinct batches per run.** OceanSeek took **1.76 / 1.65 ms**. Direct `sirius_knn_join` took **3.33 / 3.25 ms**.
- **New queries arriving from the client, 30 batches per run.** OceanSeek took **2.13 / 2.18 ms**. Direct `sirius_knn_join_rel` with fresh Parquet input took **9.45 / 9.03 ms**, including encoding the probe file. The two client APIs ingest data differently.
- **New queries already in a SQL table, 10 batches per run.** OceanSeek’s one-call `SIRIUS_SEARCH_TABLE` took **3.73 / 3.67 ms**. Direct Sirius took **4.62 / 4.08 ms** scanning the probe table, or **4.14 / 4.31 ms** pinning it and then joining.
- **Original OceanSeek CPU query, five matched fresh batches per run.** Four persistent clients issued 64 native `ORDER BY COSINE_DISTANCE(...) LIMIT 10` searches, with a full scan and top-N sort verified by EXPLAIN. CPU time for the batch was **692.38 / 367.65 ms**. Warm resident GPU SQL was **325× / 169×** faster on these fixtures.

The first 96 MiB corpus pin on a newly started observer took **604.61 ms**. The first fresh search added **45.23 ms**, for **649.84 ms** combined. With the runtime initialized, the two benchmark sessions pinned their native corpora in **94.09 / 238.22 ms**. A four-call bridge trace showed one 192 KiB probe upload and 7.5 KiB of result downloads per fresh call. Keeping the corpus resident removes the recurring native corpus scan and upload. In both runs, every timed result matched an independent FP64 reference, with maximum absolute distance error below 3.7 × 10⁻⁷. These results cover the opt-in whole-table, exact-cosine snapshot APIs on one GPU. [Raw timings, pin costs and correctness checks](resident-results.json)

## GPU-resident snapshot search

Use this path when a session can reuse a device copy of an immutable native snapshot. OceanSeek remains authoritative. Pinning scans the native table at the supplied SCN and uploads the FP32 vectors once, in signed primary-key order. The bridge builds a reusable exact cosine index with the pinned Sirius revision. Warm searches reuse that index. The result is a JSON list of `[probe_id, document_id, distance]` triples.

```sql
SET @s = CURRENT_SCN();
SET @c = DBMS_VECTOR.SIRIUS_PIN('corpus', 'id', 'v', @s);
SET @p = DBMS_VECTOR.SIRIUS_PIN('probes', 'id', 'v', @s);
SELECT DBMS_VECTOR.SIRIUS_SEARCH(@p, @c, 0, 64, 10);
SELECT DBMS_VECTOR.SIRIUS_SEARCH(@p, @c, 64, 64, 10);
SELECT DBMS_VECTOR.SIRIUS_UNPIN(@p), DBMS_VECTOR.SIRIUS_UNPIN(@c);
```

For a new native probe table, keep the corpus handle and call `DBMS_VECTOR.SIRIUS_SEARCH_TABLE(@c, 'probes', 'id', 'v', @s, 64, 10)`. The function reads the first 64 probe rows in signed key order and sends them to the resident index in one SQL call. Passing a final `1` permits an explicitly newer probe SCN against the pinned corpus. Repeated windows from the same probe table can use a probe handle and offsets.

The offset selects a range of rows ordered by probe ID. A new pin at a later SCN sees committed updates; existing handles keep their original contents. Searches normally require both relations to share an SCN. Passing `1` as the sixth search argument explicitly permits a newer probe snapshot against the pinned corpus. Handles belong to the authenticated connection and effective user. Searches recheck SELECT privileges and the source table's identity, schema version and eligibility. Tables with row security policies are excluded. Unpin once per successful pin. Connection reset, reauthentication and disconnect release the session's remaining handles. The prototype limits each session to four relations and 512 MiB of charged index data; the bridge enforces a 1 GiB process-wide limit and 64 relations. CUDA runtime and temporary workspace are additional.

For query vectors arriving after the corpus was pinned, call `DBMS_VECTOR.SIRIUS_SEARCH_BATCH(@c, CAST(? AS BINARY), 10)` with a prepared binary parameter. The cast lets OceanSeek resolve the LONGBLOB argument with the MariaDB C driver. The `SVQ1` request starts with those four ASCII bytes, a little-endian uint32 dimension and a uint32 row count. Each row contains a signed little-endian int64 probe ID followed by its FP32 coordinates. A 64 × 768 batch uploads 192 KiB of coordinates to the GPU. The 96 MiB corpus stays in VRAM. The client may supply unique signed IDs in any order. Coordinates must be finite and each vector must be nonzero. The fresh-batch API accepts up to 1 MiB per request, 1,024 probes, k up to 64, and at most 1,024 requested probe–neighbor pairs (probe count × k). At Top-1, the upstream workload fits in one 80,012-byte request. The separate `SIRIUS_SEARCH` and `SIRIUS_SEARCH_TABLE` interfaces accept up to 128 requested probes and 960 pairs. [Request and verification implementation](resident_compare.py)

Results follow probe order. Within each probe, the returned neighbors are sorted by distance and then signed document ID. When several documents tie for the last place, Sirius may return any of them. Each session owns its own snapshot, so multiple sessions pinning the same corpus incur separate memory and setup costs. Row-level policies, label security, and active sensitive-data rules on the selected columns make a table ineligible for this path.

## Executing against one authoritative corpus

### In-observer GPU prototype for native tables

The fork adds an opt-in `DBMS_VECTOR.SIRIUS_TOPK` function. It reads two native tables at one SCN under the caller's privileges and returns probe IDs, winning document IDs and cosine distances. For a local vectorized cursor it borrows the FP32 addresses in the **current executor batch**. The internal corpus SELECT requests up to 1,024 rows, capped at 4 MiB of projected vector values. The executor can return fewer. The skip bitmap identifies which rows are visible. The GPU call completes before the fetch that can recycle the batch. Discontiguous and unaligned inline payloads are supported. The packed probe matrix and an array of document pointers go to the GPU. GPU threads read document coordinates from mapped host pages over PCIe; there is no corpus export, DuckDB staging table, host corpus pack or explicit corpus upload in strict mode. Native storage may fetch/decode database blocks before exposing those rows.

```sql
SELECT DBMS_VECTOR.SIRIUS_TOPK(
    'probes', 'id', 'v', 'corpus', 'id', 'v', 64, 10);
```

The integration keeps CUDA page registrations between batches only when the executor proves that the current row bytes are in the open cursor's own result slots. Each search reads the current coordinates. Retention is capped at 16 MiB per cursor, and all retained registrations are released before cursor teardown, including on query error. Other eligible rows stay mapped for a single batch. Gaps between unrelated ranges are left unregistered.

The arguments name two tables in the current database. Each needs a signed BIGINT primary key and a finite, nonzero dense FP32 VECTOR of the same dimension. The probe limit selects rows in key order. The function checks read privileges on both tables, bounds its result, and returns JSON triples. Strict mode requires a local vectorized cursor with visible inline corpus payloads that can be registered for GPU reads. Unsupported scan shapes and out-of-row or unmappable payloads return an error. For workloads that permit one bounded host copy, an optional positive ninth argument, `pack_tile_rows`, opts into batching (1–4,096 rows, additionally capped at **4 MiB**). The native cursor then fills a reusable host tile and Sirius searches all its rows together. Neither mode keeps a replica across requests. This experimental entry point operates on whole base tables; per-request filters and hybrid scoring require further integration.

To enable it in a source build, build the bridge with `build_sirius_host_batch.sh` and pass the resulting absolute path as `-DOB_SIRIUS_HOST_BATCH_LIBRARY=/path/to/libsirius_host_batch.so` at configure time. The GPU and its compatible runtime libraries must be available to the resulting observer process. Default builds do not link GPU libraries. `check_observer_topk.py` exercises the SQL entry on an enabled server, compares its returned IDs and distances with native SQL, and can verify denial of access for a restricted user.

#### Building with local storage and local PALF

For a single-machine SQL integration test, the fork can use its in-tree PALF implementation for logging and local SSTables for the data. The build keeps the public storage declarations enabled and omits the optional external LogService transport. In this configuration the observer rejects shared-storage startup and `enable_logservice=true`. The normal shared-storage build retains its existing external SDK requirement.

Start in a dedicated checkout with the platform's C++ build prerequisites, `wget`, `rpm2cpio`, `cpio`, `m4`, and a working `python` command for the package generator. From the repository root:

```sh
bash script/benchmarks/sirius_vector_join/bootstrap_local_palf.sh
bash build.sh release -DOB_BUILD_SHARED_STORAGE=ON -DOB_BUILD_SHARED_LOG_SERVICE=OFF \
  -DOB_SIRIUS_HOST_BATCH_LIBRARY=/absolute/path/to/libsirius_host_batch.so
cmake --build build_release --target observer --parallel 6
```

The bootstrap helper derives a separate dependency profile and cache key. It omits the external PALF SDK and the separately loaded Paimon plug-in. Use the `release` build type and start the observer in `normal` mode with `enable_logservice=false`. The `rpm` build type disables shared-nothing mode. An EL9 x86-64 dependency check found public downloads for all 54 retained pins. This configuration targets a one-node SQL validation run. Testing distributed shared storage still requires the SDK.

**Why batch lifetime matters.** Using exactly the same mixed-alignment, permuted row addresses and signed document IDs on the RTX 8000, the native GPU bridge and C++ merge took **92.91 ms** warm for a 64-probe batch over 32,768 × 768 FP32 vectors. Submitting the same corpus one row at a time took **7,385.72 ms**. Each method returned all 640 expected neighbors in rank order. This is a GPU bridge and merge control using synthetic executor memory layout. It excludes all OceanSeek SQL and storage execution.

The strict backend adds a CUDA cosine kernel that reads an array of row addresses and uses cuVS for top-k selection. The opt-in packed backend uses the Sirius branch's existing `brute_force_knn` primitive on a dense matrix. At a 1,000-row submission limit the final strict submission contained 768 rows. A separate Nsight trace counted 33 batch scoring launches, 66 cuVS selection kernels and 34 explicit stream synchronizations including probe setup. The control uploaded 196,608 bytes of probes and 262,144 bytes of row pointers. The GPU read the 96 MiB corpus through mapped host pages. It downloaded 253,440 bytes of tile-local IDs and distances. Physical PCIe traffic was not measured. Concurrency, malformed vectors, short tails and overlapping registrations are covered by the GPU checks. [Control timings and copy counters](native-data-path-results.json)

#### Live native-table SQL on the custom observer

The 4.6.3.1 local-PALF observer linked without the external SDK, bootstrapped and ran the package on an RTX 8000. Both native executor regressions passed against the linked server libraries. SQL acceptance covered strict and packed modes, short/empty inputs, NULL/zero rejection, recovery from a late scan error, caller transaction handling and SELECT denial. Two simultaneous GPU SQL sessions returned the expected results. To measure matched exact SQL paths, run `oceanseek_cpu.py` with `--sirius --clients 4 --parallel-degree 4 --ef-search`. The empty ef-search list skips index construction.

**Results depend on native storage layout.** For 32,768 × 768 FP32 vectors, 64 probes, and cosine top-10, the times below are medians of five warm calls including SQL execution, fetch and result decoding. Every exact run matched all 640 expected neighbors.

| Native storage | Strict GPU SQL | CPU, four clients | CPU, one LATERAL statement | GPU submissions |
| --- | ---: | ---: | ---: | ---: |
| Active memtable | 176.98 ms | 658.67 ms | 2,378.17 ms | 32 |
| Compacted SSTable | 528.46 ms | 335.64 ms | 1,153.74 ms | 2,185 |

On the memtable GPU SQL was **3.72× faster** than the fastest measured exact native CPU path. The scan reused 1,024 cursor-owned result slots for 32,768 rows. Per-query page retention reduced registrations from 32,768 to 1,024 with 31,744 reuses. Peak retained host memory was 4 MiB, and all pages were released before cursor teardown. Without this reuse, registration took about 1.52 s and unregistration 1.00 s for a traced request. GPU compute through result synchronization took about 51 ms.

The compacted SSTable exposed at most 16 visible rows at a time and its row payloads were outside the cursor-owned slots. The GPU borrowed them for their current batch only. Four-client CPU search was faster on this layout. The custom build used four CPU units, 4 GiB of user-tenant memory and `-O1 -g0`. Its CPU measurements are distinct from the published 4.6.3.0 results below. A separate request traced the ownership and page counts. Use `SET SESSION ob_log_level='ALL.*:WDIAG;PL.*:TRACE'` for these diagnostics. [Live SQL times, plans, traces and correctness](observer-local-palf-results.json)

To reproduce the matched controls separately from SQL, run these commands from the repository root after building the bridge. The check verifies the returned IDs and distances against a separate FP64 reference and exercises error and concurrency cases.

```sh
g++ -std=c++17 -O2 -I src script/benchmarks/sirius_vector_join/observer_reducer_control.cpp \
  -L/tmp -Wl,-rpath,/tmp -Wl,-rpath-link,"$P/lib" -lsirius_host_batch -o /tmp/check-reducer
export LD_LIBRARY_PATH="/tmp:$P/lib:$P/targets/x86_64-linux/lib"
python script/benchmarks/sirius_vector_join/check_scatter_batch.py /tmp/libsirius_host_batch.so \
  --control /tmp/check-reducer --fixture /tmp/sirius-vectors --batch-rows 1000 --mode scatter
# Repeat with --mode scatter-row for one synchronous GPU submission per native row.
```

### Measured on the published 4.6.3.0 release

**Native OceanSeek tables.** `native_in_place.py` runs exact SQL on the observer and sends only probe keys, winning document keys and distances over MySQL. Four connections read both tables at the same explicit SCN. With 64 probes already in a table, the median of three warm requests was **614 ms**, including discovering the probe IDs and fetching all 640 hits. This CPU path is available in the stock 4.6.3.0 server. It needs signed, unique document and probe keys and requires permission to read the tables at the chosen snapshot. [Measurement](native-data-path-results.json)

```sh
python native_in_place.py --host 127.0.0.1 --port 32891 --user 'root@cpu_bench' \
  --database bench --corpus-table corpus --probe-table probes --workers 4 --k 10
```

**Corpus already in immutable Parquet.** OceanSeek can expose a Parquet dataset as an external table while Sirius directly scans the same file on the GPU. The comparison used read-only bind mounts, verified by matching device, inode, file size and SHA-256. Both engines returned the expected 640 pairs for each of eight batches. Sirius took **96.78 ms** warm, including scanning, decoding, computing and fetching; the measured native external-table SQL plan took **3,046.62 ms** at degree one. The GPU query uses an in-memory catalog view, a relational probe scan and `build_source => 'scan'`. It creates no second persistent corpus and has no corpus pin or checkpoint. Sirius still reads the file and materializes execution batches in its memory manager. The input file must already represent the complete eligible corpus for this request. An ordinary native table has a different storage format. [DDL, SQL, timings and source identity](shared_source_results.json)

Apply `sirius-parquet-vectors.diff` to the pinned Sirius checkout before building the extension. The branch's original cast from Parquet `FLOAT[]` to `FLOAT[D]` failed on the GPU. The patch checks the minimum and maximum row lengths on device, then forwards the existing FP32 list column. A ragged 767/769-dimensional test was rejected for target width 768. The benchmark expects finite, nonzero, non-null fixed-width vectors, and stable unique signed integer IDs in columns `v` and `id`. Run with the same Sirius environment as below:

```sh
python shared_parquet.py --extension /path/to/sirius.duckdb_extension \
  --corpus /data/corpus.parquet --probes /data/requests.parquet --dims 768 --k 10
```

**Diagnostic for native-table GPU offload over MySQL.** `native_stream.py` uses prepared binary SQL, packs bounded FP32 tiles, and maps those host pages for the actual Sirius brute-force cosine primitive. It never builds a corpus table in DuckDB. On the stock server, a 2,048-row tile used **6 MiB** of packed host vectors and the 64-probe run took **2.43 s** warm with all expected IDs. The client still received the full **96 MiB** of coordinates on each scan, plus protocol framing. Native CPU was faster here. A separate CUDA trace of the same bridge showed the probe matrix upload, mapped reads of the corpus and downloads of tile-local top-k results. Mapping pages avoids an explicit corpus upload to device memory; the GPU still reads the host data over PCIe. [Measured native streaming and transfer control](native-data-path-results.json)

```sh
./build_sirius_host_batch.sh "$SIRIUS_SOURCE_DIR" /tmp/libsirius_host_batch.so
# Use NumPy and mysql-connector-python==26.10.0 (the binary row decoder is version-specific).
LD_LIBRARY_PATH="$P/lib:$P/targets/x86_64-linux/lib" python native_stream.py \
  --library /tmp/libsirius_host_batch.so --user 'root@cpu_bench' --database bench \
  --host 127.0.0.1 --port 32891 --dims 768 --probes 64 --tile-rows 2048
```

The mapped bridge consumes a contiguous FP32 tile until its CUDA stream synchronizes. The caller can then reuse the host storage. The GPU returns up to k neighbors per probe per tile; the host merges those small lists. At the kth boundary, either equidistant document is a valid neighbor. The RTX 8000 requires writable-backed pages for registration even though the kernel only reads them. Registration failure is returned to the caller.

## Result on the RTX 8000

**One 64-probe Sirius SQL join took 2.27 ms warm. The same 64 probes submitted individually to the same join operator took 133.69 ms, a 59× difference.** Both searched 32,768 resident 768-dimensional FP32 vectors using exact cosine top-10. All 640 neighbor IDs matched DuckDB's exact CPU SQL reference. The largest absolute distance error across those two SQL variants was 2.4e-7. Timings include fetching every result and use the median of five alternating warm runs. An independent run of the paired control measured 2.54 ms versus 136.75 ms.

The first 64-probe join took 58.57 ms after pinning. Reading the binary fixture, creating DuckDB tables and checkpointing took 1.59 s. Loading the extension took 407 ms, pinning the corpus took 59.31 ms and pinning the 64-probe table took 2.49 ms. This favors a long-lived worker that reuses an eligible corpus across batches. A separate test of 64 parameterized `sirius_knn_search` calls took 3.90 s and includes a different executor path and Python binding of each 768-component vector. [Recorded SQL output](rtx8000-sql.json)

**Native OceanSeek 4.6.3.0 CPU baseline:** the same 64 exact cosine queries took **365.33 ms** on four concurrent connections, **1,520.34 ms** in one correlated SQL statement, and **1,566.28 ms** sequentially on one connection. Every exact run matched all 640 expected neighbors. The single-statement plan performed a nested-loop join with a top-k full scan per probe. These are client-observed wall times with results fetched, measured as medians of five warm batches. [Native CPU timings and plans](oceanseek-4.6.3.0-cpu.json)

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

### Native OceanSeek CPU benchmark

`oceanseek_cpu.py` loads the same binary fixture as the Sirius SQL benchmark into a fresh OceanSeek database. It uses the first 64 probes, validates neighbors and distances against an independent exact cosine reference, and records the server version, execution plans, initial runs, warm medians, and HNSW recall@10. Each point-query timing includes sending the SQL and fetching its results. The batch timing covers all 64 probes. Fixture creation, HNSW construction and correctness checks are outside the timed searches.

Run from this benchmark directory with NumPy and PyMySQL, using a MySQL-mode user permitted to create a database. The fixture must have been created with `cuvs_batch --write-fixture`. Supply the password through `OB_PASSWORD`.

```sh
OPENBLAS_NUM_THREADS=4 OMP_NUM_THREADS=4 python oceanseek_cpu.py \
  --fixture /tmp/sirius-vectors --host 127.0.0.1 --port 32891 --user 'root@cpu_bench' \
  --probes 64 --runs 5 --clients 4 --parallel-degree 4 \
  --ef-search 64 256 1024 16384 --ann-batch-ef 256
```

The server for the release run was the official x86-64 OceanSeek 4.6.3.0 image, build `482026112114-1f4bc9a0`, on an Intel Core i7-10700K. The single observer used six CPU units and a 9 GiB memory limit. The isolated resource unit received four CPU units and 5 GiB, including 1 GiB for its metadata tenant. The deployment used three LogServices and MinIO. It ran the `observer-bootstrap` target of the [official Compose file](https://mirrors.aliyun.com/oceanbase/docker/oceanseek/compose.yaml), with monitoring registration disabled. The observer's local cache was increased to 24 GiB for the additional tenant. The fork at `55843803` identifies itself as 4.6.3.1. The release measurement identifies the binary actually served by OceanSeek.

The HNSW index used cosine distance, M=16 and ef_construction=200. EXPLAIN showed a vector index scan for every approximate case. Recall is the proportion of the 640 exact neighbor IDs recovered. Synthetic normalized random vectors make this quality measurement specific to the fixture.

| Native CPU retrieval for 64 probes | One connection | Four connections | Recall@10 |
| --- | ---: | ---: | ---: |
| Exact point queries | 1,566.28 ms | 365.33 ms | 100% |
| HNSW, ef_search=64 | 81.39 ms | 48.26 ms | 11.875% |
| HNSW, ef_search=256 | 219.08 ms | 144.30 ms | 33.906% |
| HNSW, ef_search=1024 | 598.61 ms | 355.66 ms | 77.5% |

At ef_search=256, combining the 64 approximate searches into one `UNION ALL` statement took 190.22 ms with the same 33.906% recall. Increasing the requested ef_search up to 16,384 still yielded 77.5% recall on this fixture. At 1,000 and 16,384 the index returned identical IDs for every probe.

An explicit `PARALLEL(4)` hint on the exact `LATERAL` query produced a PX coordinator and a degree-four plan. It took 1,432.89 ms, with all 640 neighbors correct. Four independent clients provided the fastest measured exact native result. Loading the fixture took 75.41 s and creating the native HNSW index took 134.65 s. Both costs are outside the warm retrieval measurements. [Full results and physical plans](oceanseek-4.6.3.0-cpu.json)

### OceanSeek-to-Sirius snapshot comparison

On the live 4.6.3.0 tenant, exporting and staging the same 32,768 corpus rows took **32.45 s**, staging the 64 probes took **101.20 ms**, and the DuckDB checkpoint took **1.72 s**. Including pinning and the first join, the measured stages totaled **34.55 s** for the first batch. After both tables were pinned, the median of four repeat joins was **4.24 ms**. Each run matched the 640 document IDs and distances from exact OceanSeek SQL on the same read snapshot. The warm joins reused the **same pinned probes** as well as the corpus. The 34.55 s sum excludes connection and extension startup. A new batch would also pay for staging its probes. [Measured live snapshot run](oceanseek-to-sirius.json)

The native four-client exact baseline finished the full batch in 365 ms. For this corpus, exporting a fresh SQL snapshot for each batch costs far more than the retrieval time saved. A long-lived device copy, a cheaper export path, and a measured cost for fresh probe batches matter before extrapolating to a service. All of these experiments measure the vector arm. Text search, score fusion, and request queueing still need an application-level workload.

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

The output separates export/staging/checkpoint, pinning, first-batch cost and each query time. The runner sets the per-statement OceanSeek timeout to 600 s by default because the fixture export exceeded the release's 10 s session default. Adjust it with `--query-timeout-seconds`. Native timings include sequential client round trips. Repeat with the application's actual concurrency, shared-filter selectivity, index settings, query distribution and batch arrival rate before choosing a routing threshold. Compare latency at the required recall. Record queueing, result lookup, and fusion when evaluating the full hybrid request.

## Reproducing the resident-corpus comparison

Use the database created by `oceanseek_cpu.py` and the same binary fixture. Run a Sirius-enabled observer with the resident SQL package, and use the DuckDB 1.5.6 client with the Sirius extension and Parquet vector patch described above. The driver uses `mariadb[binary]==2.0.0rc2` for timed native SQL, orjson 3.11.9 to decode the returned triples, mysql-connector-python 26.10.0 for the snapshot-byte check, and NumPy, PyArrow and PyMySQL for the existing fixture helpers. Set `OB_PASSWORD` for the MySQL-mode tenant and run both engines on the same GPU.

On an existing test cluster, restart with the newly built observer and refresh the embedded package from the MySQL-mode system tenant with `CALL __DBMS_UPGRADE.UPGRADE('DBMS_VECTOR', FALSE)`. The benchmark's warm searches use a persistent tenant connection.

```sh
export SIRIUS_CONFIG_FILE="$PWD/sirius.yaml"
OPENBLAS_NUM_THREADS=4 OMP_NUM_THREADS=4 python resident_compare.py \
  --fixture /path/to/sirius-vectors --extension /path/to/sirius.duckdb_extension \
  --host 127.0.0.1 --port 2881 --user 'bench@tenant' --database EXISTING_FIXTURE_DB \
  --engine both --warmups 5 --runs 30 --fresh-runs 10 --client-runs 30 --cpu-windows 5
```

The primary run used the default seed, `742891`. To reproduce the held-out run, use the compacted native database built from the same corpus and add `--seed 948113`.

The driver checks native corpus and probe coordinates byte-for-byte at the pin SCN. This read can warm the database storage cache before timing the initial GPU pin. It keeps the original 256 probes, extends the stream deterministically, and checks every returned ID and distance against exact FP64 cosine. The paired measurements alternate the engine that runs first. Each sample includes client-side fetch and decoding of all 640 triples.

The driver checks OceanSeek's probe order and each group's ordering by ascending distance and then signed document ID. On inputs with ties crossing the kth position, cuVS may choose any tied candidate at that boundary.

- `distinct` searches disjoint, already pinned 64-probe batches. `original_repeat` repeats the original 64 probes for comparison with the historical 2.271 ms result.
- `new_from_sql_table` starts with 64 rows present in each database at the original snapshot and never pinned. Sirius scans the probe table with a pinned corpus. OceanSeek uses one `SIRIUS_SEARCH_TABLE` SQL call to scan the new batch and search its resident corpus. The additional direct `new_sql_table_pin_join` control pins an untouched copy of each new SQL table and executes the ordinary resident join, with unpin timed separately. The report gives OceanSeek's median divided by the faster direct median for this workload.
- `new_from_client` starts with fresh FP32 coordinates in client memory. OceanSeek packages signed IDs and coordinates into one binary prepared SQL request. Direct Sirius writes one uncompressed probe Parquet file and reads it through `sirius_knn_join_rel` against the pinned corpus. These samples include input serialization and transfer. Each batch is first presented to the engine during its timed call.

JSON output records raw samples, median, p95, pin/setup costs, the same-run OceanSeek/Sirius ratios, and the OceanSeek median relative to the historical direct resident control. `--engine oracle` generates the workload and computes the FP64 reference locally. Add `--cpu-windows 5` to the paired run to measure the same first five fresh-client batches using four persistent native OceanSeek exact SQL clients at the pin SCN. For a separate native CPU run, use `--engine native-cpu --cpu-scn SCN` with the same fixture, seed and batch options.

For a prepared direct SQL control, add `--prepare-direct`. The driver prepares the explicit `gpu_execution` wrapper for each pinned probe table and times `EXECUTE` through fetching all triples. A CUDA capture of four such executions showed four matrix multiplies and eight cuVS top-k kernels. The default direct path uses the historical `sirius_knn_join` SELECT form.
