/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#define USING_LOG_PREFIX PL
#include "pl/sys_package/ob_dbms_vector_mysql.h"

#ifdef OB_SIRIUS_HOST_BATCH
#include <algorithm>
#include <cmath>
#include <memory>
#include <unistd.h>
#include "observer/ob_inner_sql_connection_pool.h"
#include "observer/ob_inner_sql_result.h"
#include "pl/sys_package/ob_sirius_topk_merge.h"
#include "pl/sys_package/ob_sirius_cursor_slots.h"
#include "share/vector_index/ob_plugin_vector_index_utils.h"
#include "share/vector_type/ob_sirius_host_batch.h"
#include "sql/engine/expr/ob_expr_lob_utils.h"
#endif

namespace oceanbase
{
namespace pl
{
using namespace common;
using namespace sql;

#ifdef OB_SIRIUS_HOST_BATCH
namespace
{
constexpr int64_t MAX_PROBES = 128;
constexpr int64_t MAX_K = 64;
constexpr int64_t MAX_PAIRS = 960; // signed BIGINTs and a round-trip FP32 fit in VARCHAR(65535)
constexpr int64_t TILE_BYTES = 4 * 1024 * 1024;
constexpr int64_t MAX_BORROWED_ROWS = 4096;

int invalid_argument(const char *message)
{
  LOG_USER_ERROR(OB_INVALID_ARGUMENT, message);
  return OB_INVALID_ARGUMENT;
}

int gpu_error(const char *message)
{
  const int ret = OB_ERR_UNEXPECTED;
  LOG_WARN("Sirius host batch failed", K(ret), "detail", sirius_host_error());
  LOG_USER_ERROR(OB_ERR_UNEXPECTED, message);
  return ret;
}

// Unregister cursor-owned pages while the ObInnerSQLReadContext still owns
// its execution frames. This guard is scoped inside MySQLResult's lifetime.
struct CursorPageGuard
{
  void *gpu_;
  int &ret_;
  ~CursorPageGuard()
  {
    if (gpu_ && sirius_host_release_pages(gpu_) != 0) {
      const int cleanup = gpu_error("SIRIUS_TOPK could not release cursor-owned pages");
      if (ret_ == OB_SUCCESS) { ret_ = cleanup; }
    }
  }
};

// Only whole identifiers enter the fixed SELECT template. Doubling the delimiter
// also permits spaces and quoted names without interpreting names as SQL.
int append_identifier(ObSqlString &str, const ObString &name)
{
  int ret = OB_SUCCESS;
  if (name.empty() || name.length() > OB_MAX_TABLE_NAME_LENGTH
      || nullptr != memchr(name.ptr(), '\0', name.length())) {
    ret = invalid_argument("SIRIUS_TOPK requires a nonempty SQL identifier");
  } else {
    OZ(str.append("`"));
    for (int32_t i = 0; OB_SUCC(ret) && i < name.length(); ++i) {
      if (name.ptr()[i] == '`') {
        OZ(str.append("``"));
      } else {
        OZ(str.append(name.ptr() + i, 1));
      }
    }
    OZ(str.append("`"));
  }
  return ret;
}

struct ScanColumns
{
  ObString table_;
  ObString id_;
  ObString vector_;

  int check_type(share::schema::ObSchemaGetterGuard &guard, uint64_t tenant,
                 const ObString &db, int64_t &dims) const
  {
    int ret = OB_SUCCESS;
    const share::schema::ObTableSchema *table = nullptr;
    const share::schema::ObColumnSchemaV2 *id = nullptr;
    const share::schema::ObColumnSchemaV2 *vec = nullptr;
    if (OB_FAIL(guard.get_table_schema(tenant, db, table_, false, table))) {
      LOG_WARN("failed to resolve Sirius table", K(ret));
    } else if (nullptr == table || !table->is_user_table()
               || nullptr == (id = table->get_column_schema(id_))
               || nullptr == (vec = table->get_column_schema(vector_))
               || id->get_data_type() != ObIntType || table->get_rowkey_column_num() != 1
               || id->get_rowkey_position() != 1 || !vec->is_collection()
               || vec->get_extended_type_info().count() != 1
               || !vec->get_extended_type_info().at(0).prefix_match("VECTOR(")) {
      ret = invalid_argument("SIRIUS_TOPK requires a native table, signed BIGINT primary key and dense VECTOR");
    } else if (OB_FAIL(share::ObVectorIndexUtil::get_vector_dim_from_extend_type_info(
                           vec->get_extended_type_info(), dims))) {
      LOG_WARN("failed to read dense vector dimension", K(ret));
    } else if (dims <= 0 || dims > 16384) {
      ret = invalid_argument("SIRIUS_TOPK supports VECTOR dimensions 1 through 16384");
    }
    return ret;
  }

  template <typename Visit>
  int scan(observer::ObInnerSQLConnection &conn, ObExecContext &exec, const ObString &db,
           const share::SCN &scn, int64_t dims, int64_t limit, void *borrow_gpu, Visit visit) const
  {
    int ret = OB_SUCCESS;
    const bool borrow_only = borrow_gpu != nullptr;
    ObSqlString query;
    if (borrow_only) {
      // The general-purpose LOB estimate can produce tiny batches even for a
      // known fixed-width inline VECTOR. Only this two-column scan is tuned.
      const int64_t batch_rows = std::min<int64_t>(1024, TILE_BYTES / (dims * sizeof(float)));
      OZ(query.append_fmt("SELECT /*+ OPT_PARAM('ROWSETS_MAX_ROWS', %ld) */ ", batch_rows));
    } else {
      OZ(query.append("SELECT "));
    }
    OZ(append_identifier(query, id_));
    OZ(query.append(","));
    OZ(append_identifier(query, vector_));
    OZ(query.append(" FROM "));
    OZ(append_identifier(query, db));
    OZ(query.append("."));
    OZ(append_identifier(query, table_));
    OZ(query.append_fmt(" AS OF SNAPSHOT %ld", scn.get_val_for_sql()));
    if (OB_SUCC(ret) && limit > 0) {
      OZ(query.append(" ORDER BY "));
      OZ(append_identifier(query, id_));
      OZ(query.append_fmt(" LIMIT %ld", limit));
    }
    SMART_VAR(ObMySQLProxy::MySQLResult, result) {
      // execute_read on this SPI connection installs an ObInnerSQLReadContext.
      observer::ObInnerSQLResult *rows = nullptr;
      if (OB_FAIL(ret)) {
      } else if (OB_FAIL(conn.execute_read(exec.get_my_session()->get_effective_tenant_id(), query.ptr(), result))) {
        LOG_WARN("Sirius scan failed", K(ret));
      } else if (OB_ISNULL(rows = static_cast<observer::ObInnerSQLResult *>(result.get_result()))) {
        ret = OB_ERR_UNEXPECTED;
      } else {
        CursorPageGuard page_guard{borrow_gpu, ret};
        ObArenaAllocator row_mem("SiriusVecRow", OB_MALLOC_NORMAL_BLOCK_SIZE, MTL_ID());
        ObSiriusCursorSlots slots;
        int64_t borrowed_rows_left = 0;
        while (OB_SUCC(ret) && OB_SUCC(rows->next())) {
          ObObj id, vec;
          ObString bytes;
          row_mem.reuse();
          if (borrow_only && borrowed_rows_left == 0) {
            // next() also delivers the row prefetched by SPI open(). Count it
            // in this batch. Each later fetch inside the count just selects a
            // projected datum and overwrites the two ObObj wrappers.
            ObResultSet *set = rows->get_result_set();
            borrowed_rows_left = set == nullptr ? 0 : set->rows_in_current_batch(MAX_BORROWED_ROWS);
            if (borrowed_rows_left == 0) {
              ret = OB_NOT_SUPPORTED;
              LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_TOPK strict borrowing requires a local vectorized cursor");
            } else {
              slots.begin(set->get_exec_context().get_task_exec_ctx().get_execute_result().get_static_engine_root());
            }
          }
          if (OB_FAIL(ret)) {
          } else if (OB_FAIL(rows->get_obj(0L, id)) || OB_FAIL(rows->get_obj(1L, vec))) {
            LOG_WARN("failed to read native Sirius row", K(ret));
          } else if (id.get_type() != ObIntType || !vec.is_collection_sql_type()) {
            ret = invalid_argument("SIRIUS_TOPK requires non-NULL BIGINT and VECTOR values");
          } else {
            bytes = vec.get_string();
            if (borrow_only) {
              ObLobLocatorV2 locator(bytes);
              if (bytes.empty() || !locator.is_valid(false) || !locator.is_inrow()) {
                ret = OB_NOT_SUPPORTED;
                LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_TOPK strict borrowing requires an inline corpus VECTOR");
              } else {
                ret = locator.get_inrow_data(bytes); // points directly inside the locator
              }
            } else {
              ret = ObTextStringHelper::read_real_string_data(&row_mem, ObLongTextType, CS_TYPE_BINARY, bytes, &exec);
            }
            if (OB_FAIL(ret)) {
              LOG_WARN("failed to read VECTOR payload", K(ret));
            } else if (bytes.length() != dims * sizeof(float)) {
              ret = invalid_argument("unexpected SIRIUS_TOPK vector dimension");
            } else {
              const bool last_borrowed_row = borrow_only && --borrowed_rows_left == 0;
              const bool cursor_owned = borrow_only && slots.owns(id.get_int(), vec.get_string(), bytes);
              ret = visit(id.get_int(), bytes, last_borrowed_row, cursor_owned);
            }
          }
        }
        if (OB_ITER_END == ret) { ret = OB_SUCCESS; }
        if (borrow_only) {
          LOG_TRACE("SIRIUS_TOPK cursor slot backing",
                    "frame_rows", slots.frame_rows(), "dynamic_rows", slots.dynamic_rows());
        }
      }
    }
    return ret;
  }
};

int validate_vector(const void *values, int64_t dims)
{
  bool nonzero = false;
  for (int64_t i = 0; i < dims; ++i) {
    // The dense array may immediately follow a one-byte inline LOB header.
    float coordinate;
    MEMCPY(&coordinate, static_cast<const char *>(values) + i * sizeof(float), sizeof(float));
    if (!std::isfinite(coordinate)) { return invalid_argument("SIRIUS_TOPK requires finite vectors"); }
    nonzero |= coordinate != 0.0f;
  }
  return nonzero ? OB_SUCCESS : invalid_argument("SIRIUS_TOPK cosine distance requires nonzero vectors");
}

int pack_vector(const ObString &bytes, int64_t dims, float *target)
{
  MEMCPY(target, bytes.ptr(), bytes.length());
  return validate_vector(target, dims);
}

int get_scan_snapshot(ObExecContext &exec, share::SCN &scn)
{
  int ret = OB_SUCCESS;
  auto &session = *exec.get_my_session();
  auto *tx = session.get_tx_desc();
  const auto &snapshot = exec.get_das_ctx().get_snapshot();
  // MySQL PL temporarily switches autocommit off while running a function.
  // Consult its saved state when the outer scalar SELECT has no read snapshot.
  const auto *pl = exec.get_pl_stack_ctx();
  const bool caller_autocommit = session.get_local_autocommit() ||
      (pl != nullptr && pl->get_reset_autocommit());
  if (tx != nullptr && tx->is_in_tx() && !tx->is_all_parts_clean()) {
    ret = OB_NOT_SUPPORTED;
    LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_TOPK flashback reads in a transaction with uncommitted writes");
  } else if (snapshot.is_valid() && !snapshot.is_none_read()) {
    if (snapshot.is_ls_snapshot() || !snapshot.version().is_valid_and_not_min() || snapshot.version().is_max()) {
      ret = OB_NOT_SUPPORTED;
      LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_TOPK requires a tenant-wide statement snapshot");
    } else {
      scn = snapshot.version();
    }
  } else if (!caller_autocommit || session.has_explicit_start_trans()) {
    ret = OB_NOT_SUPPORTED;
    LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_TOPK requires an established snapshot in a caller-managed transaction");
  } else {
    // A standalone scalar SELECT may need no snapshot of its own.
    ret = share::ObPluginVectorIndexUtils::get_current_read_scn(scn);
  }
  return ret;
}

int search_tables(observer::ObInnerSQLConnection &conn, ObPLExecCtx &ctx, const ObString &db,
                  const ScanColumns &probes, const ScanColumns &corpus,
                  int64_t dims, int64_t limit, int64_t k, int64_t pack_rows, ObObj &result)
{
  int ret = OB_SUCCESS;
  ObArenaAllocator mem("SiriusTopK", OB_MALLOC_NORMAL_BLOCK_SIZE, MTL_ID());
  const int64_t capacity = std::min<int64_t>(pack_rows, TILE_BYTES / (dims * sizeof(float)));
  float *probe_values = static_cast<float *>(mem.alloc(limit * dims * sizeof(float)));
  int64_t *probe_ids = static_cast<int64_t *>(mem.alloc(limit * sizeof(int64_t)));
  // Register pages belonging solely to the tile. Other concurrent queries may
  // pin their own tiles, independent of the SQL cursor and its row buffer.
  const int64_t page = getpagesize();
  const int64_t tile_bytes = capacity * dims * sizeof(float);
  const int64_t rounded = (tile_bytes + page - 1) / page * page;
  size_t tile_space = rounded + page - 1;
  void *tile_storage = capacity == 0 ? nullptr : mem.alloc(tile_space);
  float *tile = tile_storage == nullptr ? nullptr :
      static_cast<float *>(std::align(page, rounded, tile_storage, tile_space));
  const void **borrowed = capacity == 0
      ? static_cast<const void **>(mem.alloc(MAX_BORROWED_ROWS * sizeof(*borrowed))) : nullptr;
  uint8_t *retainable = capacity == 0 ? static_cast<uint8_t *>(mem.alloc(MAX_BORROWED_ROWS)) : nullptr;
  const int64_t id_capacity = capacity == 0 ? MAX_BORROWED_ROWS : capacity;
  int64_t *ids = static_cast<int64_t *>(mem.alloc(id_capacity * sizeof(int64_t)));
  int64_t *indices = static_cast<int64_t *>(mem.alloc(limit * k * sizeof(int64_t)));
  float *distances = static_cast<float *>(mem.alloc(limit * k * sizeof(float)));
  ObSiriusNeighbor *best = static_cast<ObSiriusNeighbor *>(mem.alloc(limit * 2 * k * sizeof(ObSiriusNeighbor)));
  share::SCN scn;
  void *gpu = nullptr;
  int64_t nq = 0, used = 0, kept = 0;
  int64_t corpus_rows = 0, cursor_owned_rows = 0, gpu_submissions = 0, max_rows_per_submission = 0;
  if (!probe_values || !probe_ids || !ids || (capacity == 0 ? !borrowed || !retainable : !tile)
      || !indices || !distances || !best) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(get_scan_snapshot(*ctx.exec_ctx_, scn))) {
    LOG_WARN("failed to acquire Sirius read snapshot", K(ret));
  } else {
    ret = probes.scan(conn, *ctx.exec_ctx_, db, scn, dims, limit, nullptr, [&](int64_t id, const ObString &bytes, bool, bool) {
      if (nq >= limit) { return OB_ERR_UNEXPECTED; }
      probe_ids[nq] = id;
      return pack_vector(bytes, dims, probe_values + nq++ * dims);
    });
  }
  auto reduce_tile = [&](int64_t rows) -> int {
    if (rows == 0) { return OB_SUCCESS; }
    int status = ctx.exec_ctx_->check_status();
    if (OB_SUCCESS != status) { return status; }
    ++gpu_submissions;
    max_rows_per_submission = std::max(max_rows_per_submission, rows);
    const int gpu_status = capacity == 0
        ? sirius_host_search_leased_rows(gpu, borrowed, ids, retainable, rows, indices, distances)
        : sirius_host_search(gpu, tile, rows, indices, distances);
    if (gpu_status == SIRIUS_HOST_INVALID_VECTOR) {
      return invalid_argument("SIRIUS_TOPK cosine distance requires finite nonzero vectors");
    }
    if (gpu_status != 0) {
      return gpu_error(capacity == 0 ? "SIRIUS_TOPK could not map or search the borrowed native VECTOR batch" :
                                       "SIRIUS_TOPK could not map or search the packed corpus tile");
    }
    if (!merge_sirius_topk_tile(nq, k, rows, ids, indices, distances, best, kept)) {
      return invalid_argument("SIRIUS_TOPK received an invalid cosine result");
    }
    return OB_SUCCESS;
  };
  if (OB_SUCC(ret) && nq > 0) {
    if (sirius_host_create(probe_values, nq, dims, k, &gpu) != 0) {
      ret = gpu_error("SIRIUS_TOPK could not initialize the Sirius GPU search");
    } else {
      ret = corpus.scan(conn, *ctx.exec_ctx_, db, scn, dims, 0, capacity == 0 ? gpu : nullptr,
          [&](int64_t id, const ObString &bytes, bool last_borrowed_row, bool cursor_owned) -> int {
        int status = OB_SUCCESS;
        ++corpus_rows;
        if (capacity == 0) {
          borrowed[used] = bytes.ptr();
          retainable[used] = cursor_owned;
          cursor_owned_rows += cursor_owned;
        } else {
          status = pack_vector(bytes, dims, tile + used * dims);
        }
        if (status == OB_SUCCESS) {
          ids[used++] = id;
          if (last_borrowed_row || used == capacity) {
            // All GPU reads of these datums finish before the next batch fetch.
            status = reduce_tile(used);
            used = 0;
          }
        }
        return status;
      });
      if (capacity > 0 && used > 0) { OZ(reduce_tile(used)); }
    }
  }
  if (gpu != nullptr) {
    SiriusHostBatchStats counters{};
    SiriusHostLeaseStats leases{};
    if (capacity == 0 && sirius_host_lease_stats(gpu, &leases) == 0) {
      LOG_TRACE("SIRIUS_TOPK cursor page leases", K(leases.retained_new), K(leases.reused_ranges),
                K(leases.evicted), K(leases.released), K(leases.active_bytes), K(leases.peak_bytes),
                K(leases.release_ns));
    }
    if (capacity == 0 && sirius_host_batch_stats(gpu, &counters) == 0) {
      LOG_TRACE("SIRIUS_TOPK mapped batch totals", K(counters.batches), K(counters.registrations),
                K(counters.registered_bytes), K(counters.lock_wait_ns), K(counters.map_ns),
                K(counters.compute_sync_ns), K(counters.unmap_ns), K(counters.gap_1_page),
                K(counters.gap_2_pages), K(counters.gap_3_4_pages), K(counters.gap_5_plus_pages));
    }
    sirius_host_destroy(gpu);
  }
  LOG_TRACE("SIRIUS_TOPK corpus scan", K(ret), K(pack_rows), K(corpus_rows), K(cursor_owned_rows),
            K(gpu_submissions), K(max_rows_per_submission));
  if (OB_SUCC(ret)) {
    ObSqlString json;
    ObString output;
    OZ(json.append("["));
    for (int64_t q = 0; OB_SUCC(ret) && q < nq; ++q) {
      for (int64_t j = 0; OB_SUCC(ret) && j < kept; ++j) {
        const ObSiriusNeighbor &n = best[q * 2 * k + j];
        OZ(json.append_fmt("%s[%ld,%ld,%.9g]", (q || j) ? "," : "",
                           probe_ids[q], n.id_, static_cast<double>(n.distance_)));
      }
    }
    OZ(json.append("]"));
    OZ(ob_write_string(*ctx.allocator_, json.string(), output));
    if (OB_SUCC(ret)) {
      result.set_varchar(output);
      result.set_collation_type(ObCharset::get_default_collation(ObCharset::get_default_charset()));
    }
  }
  return ret;
}
} // namespace
#endif

int ObDBMSVectorMySql::sirius_topk(ObPLExecCtx &ctx, ParamStore &params, ObObj &result)
{
#ifndef OB_SIRIUS_HOST_BATCH
  UNUSED(ctx);
  UNUSED(params);
  UNUSED(result);
  LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_TOPK requires an observer linked with the Sirius host batch library");
  return OB_NOT_SUPPORTED;
#else
  int ret = OB_SUCCESS;
  if (nullptr == ctx.exec_ctx_ || nullptr == ctx.allocator_ || nullptr == ctx.exec_ctx_->get_my_session()) {
    return OB_ERR_UNEXPECTED;
  }
  if (params.count() != 9 || !params.at(6).is_int32() || !params.at(7).is_int32() || !params.at(8).is_int32()) {
    return invalid_argument("expected six names and integer probe_limit, top_k and pack_tile_rows");
  }
  for (int64_t i = 0; i < 6; ++i) {
    if (!params.at(i).is_varchar() || params.at(i).get_varchar().empty()) {
      return invalid_argument("expected nonempty table and column names");
    }
  }
  const int64_t limit = params.at(6).get_int32();
  const int64_t k = params.at(7).get_int32();
  const int64_t pack_rows = params.at(8).get_int32();
  if (pack_rows < 0 || pack_rows > 4096) {
    return invalid_argument("SIRIUS_TOPK pack_tile_rows must be 0 (strict borrowing) or 1..4096");
  }
  if (limit < 1 || limit > MAX_PROBES || k < 1 || k > MAX_K || limit * k > MAX_PAIRS) {
    return invalid_argument("SIRIUS_TOPK supports 1..128 probes, k 1..64 and at most 960 result pairs");
  }
  const ScanColumns probes{params.at(0).get_varchar(), params.at(1).get_varchar(), params.at(2).get_varchar()};
  const ScanColumns corpus{params.at(3).get_varchar(), params.at(4).get_varchar(), params.at(5).get_varchar()};
  ObSQLSessionInfo &session = *ctx.exec_ctx_->get_my_session();
  const ObString db = session.get_database_name();
  const uint64_t tenant = session.get_effective_tenant_id();
  auto *guard = ctx.exec_ctx_->get_virtual_table_ctx().schema_guard_;
  auto *proxy = ctx.exec_ctx_->get_sql_proxy();
  observer::ObInnerSQLConnection *conn = nullptr;
  int64_t probe_dims = 0, corpus_dims = 0;
  if (nullptr == guard || nullptr == proxy || nullptr == proxy->get_pool()
      || proxy->get_pool()->get_type() != sqlclient::INNER_POOL) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_FAIL(check_table_select_privilege(&session, *guard, db, probes.table_))
             || OB_FAIL(check_table_select_privilege(&session, *guard, db, corpus.table_))) {
    LOG_WARN("Sirius table privilege check failed", K(ret));
  } else if (OB_FAIL(probes.check_type(*guard, tenant, db, probe_dims))
             || OB_FAIL(corpus.check_type(*guard, tenant, db, corpus_dims))) {
    LOG_WARN("Sirius input schema check failed", K(ret));
  } else if (probe_dims != corpus_dims) {
    ret = invalid_argument("SIRIUS_TOPK probe and corpus dimensions must match");
  } else {
    auto *pool = static_cast<observer::ObInnerSQLConnectionPool *>(proxy->get_pool());
    const int64_t start = session.get_query_start_time();
    if (OB_FAIL(pool->acquire_spi_conn(&session, conn))) {
      LOG_WARN("failed to acquire Sirius caller SPI connection", K(ret));
    } else if (nullptr == conn) {
      ret = OB_ERR_UNEXPECTED;
    } else {
      const bool saved_check_priv = conn->is_check_priv();
      conn->set_check_priv(true);
      ret = search_tables(*conn, ctx, db, probes, corpus, probe_dims, limit, k, pack_rows, result);
      conn->set_check_priv(saved_check_priv);
    }
    if (nullptr != conn) {
      const int close_ret = proxy->close(conn, ret);
      if (ret == OB_SUCCESS) { ret = close_ret; }
    }
    session.set_query_start_time(start);
  }
  return ret;
#endif
}
} // namespace pl
} // namespace oceanbase
