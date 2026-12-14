#pragma once

#include <cuda_runtime_api.h>
#include <stdint.h>

cudaError_t launch_prepare_cosine_rows(float* vectors, int64_t rows, int dims, int* invalid,
                                       cudaStream_t stream);

cudaError_t launch_unaligned_row_cosine(unsigned char const* row, float const* probes,
                                        int64_t nq, int64_t dims, float* distances,
                                        cudaStream_t stream);

cudaError_t launch_probe_norms(float const* probes, int nq, int dims, double* norms,
                               cudaStream_t stream);
cudaError_t launch_scatter_cosine(unsigned char const* const* rows, int nrows, float const* probes,
                                  double const* norms, int nq, int dims, float* distances,
                                  cudaStream_t stream);
