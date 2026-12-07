#pragma once

#include <cuda_runtime_api.h>
#include <stdint.h>

cudaError_t launch_unaligned_row_cosine(unsigned char const* row, float const* probes,
                                        int64_t nq, int64_t dims, float* distances,
                                        cudaStream_t stream);
