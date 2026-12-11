#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 ]]; then
  echo "Usage: $0 SIRIUS_SOURCE_DIR OUTPUT_LIBRARY" >&2
  exit 2
fi
source_dir=$(realpath "$1")
bench_dir=$(dirname "$(realpath "$0")")
prefix=${SIRIUS_ENV:-$source_dir/.pixi/envs/cuda12}
build_dir=${SIRIUS_BUILD_DIR:-$source_dir/build/release}
object_dir=$build_dir/extension/sirius/CMakeFiles/sirius_objects.dir/src/cuda/vss
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

# Reuse the exact relocatable CUDA object built by Sirius. Device-link only
# that object so loading the bridge does not require a DuckDB runtime.
arch=${SIRIUS_CUDA_ARCH:-$(sed -n 's/^CMAKE_CUDA_ARCHITECTURES:STRING=//p' "$build_dir/CMakeCache.txt")}
if [[ ! $arch =~ ^[0-9]+$ ]]; then
  echo "Set SIRIUS_CUDA_ARCH to one SM architecture compiled into the Sirius object" >&2
  exit 2
fi
search_obj=$object_dir/brute_force_search.cu.o
# A separately built capacity-test library may admit larger resident relations.
# Default builds and the independent SQL per-session quota keep their normal limits.
budget_gib=${SIRIUS_BENCH_RESIDENT_GIB:-1}
if [[ ! $budget_gib =~ ^([1-9]|[1-5][0-9]|6[0-4])$ ]]; then
  echo "SIRIUS_BENCH_RESIDENT_GIB must be a whole number from 1 through 64" >&2
  exit 2
fi
"$prefix/bin/nvcc" --device-link "-arch=sm_$arch" -Xcompiler=-fPIC \
  "$search_obj" -o "$scratch/device_link.o"
"$prefix/bin/nvcc" -ccbin "${NVCC_CCBIN:-$(command -v g++)}" -O2 "-arch=sm_$arch" -Xcompiler=-fPIC -c \
  "$bench_dir/sirius_row_cosine.cu" -o "$scratch/row_cosine.o"
"$prefix/bin/g++" -std=c++20 -O2 -fPIC -shared -Wl,-z,defs "-DSIRIUS_BENCH_RESIDENT_GIB=$budget_gib" \
  -I"$source_dir/src" -I"$bench_dir/../../../src" \
  -I"$prefix/include/rapids" -I"$prefix/targets/x86_64-linux/include" \
  "$bench_dir/sirius_host_batch.cpp" "$bench_dir/sirius_resident.cpp" "$search_obj" "$scratch/device_link.o" "$scratch/row_cosine.o" \
  -L"$prefix/lib" -Wl,-rpath,"$prefix/lib" -Wl,-rpath-link,"$prefix/lib" \
  -lcuvs -lcudf -lrmm -lcudart -lcublas -lcusolver -lcusparse -lrapids_logger -ldl -pthread -o "$2"
