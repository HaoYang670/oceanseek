/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#define USING_LOG_PREFIX PL
#include "pl/sys_package/ob_dbms_vector_mysql.h"

#ifdef OB_SIRIUS_HOST_BATCH
#include <algorithm>
#include <atomic>
#include <cmath>
#include <endian.h>
#include <memory>
#include <mutex>
#include <unistd.h>
#include "observer/ob_inner_sql_connection_pool.h"
#include "observer/ob_inner_sql_result.h"
#include "pl/sys_package/ob_sirius_topk_merge.h"
#include "pl/sys_package/ob_sirius_cursor_slots.h"
#include "share/vector_index/ob_plugin_vector_index_utils.h"
#include "share/vector_type/ob_sirius_host_batch.h"
#include "sql/engine/expr/ob_expr_lob_utils.h"
#include "sql/session/ob_sirius_session_state.h"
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
constexpr int64_t MAX_CLIENT_PAIRS = 1024;
constexpr int64_t MAX_RESULT_BYTES = 65535; // SQL package return type
// Two signed BIGINTs (20 characters each), one finite FP32 printed with %.9g
// (at most 15 characters), and five characters for brackets and commas.
constexpr int64_t MAX_JSON_PAIR_BYTES = 2 * 20 + 15 + 5;
static_assert(2 + MAX_CLIENT_PAIRS * MAX_JSON_PAIR_BYTES <= MAX_RESULT_BYTES);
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
                 const ObString &db, int64_t &dims,
                 const share::schema::ObTableSchema **resolved = nullptr) const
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
    } else if (resolved != nullptr) {
      if (vec->is_generated_column() || id->is_generated_column()
          || vec->is_hidden() || id->is_hidden()) {
        ret = invalid_argument("SIRIUS_PIN requires stored, user-visible source columns");
      } else {
        *resolved = table;
      }
    }
    return ret;
  }

  int append_source(ObSqlString &query, const ObString &db, const share::SCN &scn) const
  {
    int ret = OB_SUCCESS;
    OZ(query.append(" FROM "));
    OZ(append_identifier(query, db));
    OZ(query.append("."));
    OZ(append_identifier(query, table_));
    OZ(query.append_fmt(" AS OF SNAPSHOT %lu", scn.get_val_for_sql()));
    return ret;
  }

  template <typename Visit>
  int scan(observer::ObInnerSQLConnection &conn, ObExecContext &exec, const ObString &db,
           const share::SCN &scn, int64_t dims, int64_t limit, void *borrow_gpu, Visit visit,
           bool order_by_pk = false) const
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
    OZ(append_source(query, db, scn));
    if (OB_SUCC(ret) && (limit > 0 || order_by_pk)) {
      OZ(query.append(" ORDER BY "));
      OZ(append_identifier(query, id_));
      if (limit > 0) { OZ(query.append_fmt(" LIMIT %ld", limit)); }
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

constexpr int64_t MAX_PINNED_BYTES = 512L * 1024 * 1024;
constexpr int64_t MAX_PINNED_RELATIONS = 4;

struct ResidentRelation
{
  void *gpu_ = nullptr;
  int64_t token_ = 0;
  uint64_t tenant_ = 0;
  uint64_t user_ = 0;
  uint64_t priv_user_ = 0;
  uint64_t table_id_ = 0;
  uint64_t id_column_ = 0;
  uint64_t vector_column_ = 0;
  int64_t schema_version_ = 0;
  int64_t refs_ = 0;
  share::SCN scn_;
  int64_t rows_ = 0;
  int64_t dims_ = 0;
  int64_t bytes_ = 0;
  char db_[OB_MAX_TABLE_NAME_LENGTH + 1] = {};
  char table_[OB_MAX_TABLE_NAME_LENGTH + 1] = {};

  bool owned_by(const ObSQLSessionInfo &session) const
  {
    return tenant_ == session.get_effective_tenant_id() && user_ == session.get_user_id()
        && priv_user_ == session.get_priv_user_id();
  }
};

struct ResidentRelations
{
  std::mutex mutex_;
  ResidentRelation slots_[MAX_PINNED_RELATIONS];

  ~ResidentRelations()
  {
    for (auto &slot : slots_) {
      if (slot.gpu_ != nullptr) { sirius_resident_destroy(slot.gpu_); }
    }
  }

  bool empty() const
  {
    for (const auto &slot : slots_) {
      if (slot.gpu_ != nullptr) { return false; }
    }
    return true;
  }

  ResidentRelation *find(const ObSQLSessionInfo &session, int64_t token)
  {
    for (auto &slot : slots_) {
      if (slot.gpu_ != nullptr && slot.token_ == token && slot.owned_by(session)) { return &slot; }
    }
    return nullptr;
  }
};

int get_or_attach_relations(const ObSQLSessionInfo &session, std::shared_ptr<ResidentRelations> &relations)
{
  int ret = OB_SUCCESS;
  std::shared_ptr<void> state = ObSiriusSessionState::get(session);
  if (!state) {
    try {
      std::shared_ptr<void> candidate = std::make_shared<ResidentRelations>();
      OZ(ObSiriusSessionState::attach(session, candidate, state));
    } catch (const std::bad_alloc &) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
    }
  }
  if (OB_SUCC(ret)) { relations = std::static_pointer_cast<ResidentRelations>(state); }
  return ret;
}

// SQL privileges are checked at pin and again on each search. A row policy,
// including one whose predicates depend on session context, cannot be replayed
// from the resident representation.
bool resident_table_eligible(const share::schema::ObTableSchema &table)
{
  return table.is_user_table() && !table.is_in_recyclebin()
      && !table.has_label_se_column() && !table.has_row_level_security()
      && !table.has_force_row_level_security() && table.get_rls_policy_ids().empty()
      && table.get_rls_group_ids().empty() && table.get_rls_context_ids().empty();
}

int check_resident_columns(share::schema::ObSchemaGetterGuard &guard,
                           const share::schema::ObTableSchema &table,
                           uint64_t id_column, uint64_t vector_column)
{
  int ret = OB_SUCCESS;
#ifdef OB_BUILD_TDE_SECURITY
  // Plaintext authorization for these columns can change independently of
  // table SELECT and the table's schema version.
  const uint64_t columns[] = {id_column, vector_column};
  for (const uint64_t column : columns) {
    const share::schema::ObSensitiveRuleSchema *rule = nullptr;
    OZ(guard.get_sensitive_rule_schema_by_column(table.get_tenant_id(), table.get_table_id(), column, rule));
    if (OB_SUCC(ret) && rule != nullptr && rule->get_enabled()) {
      return invalid_argument("Sirius device snapshots require columns without an active sensitive-data rule");
    }
  }
#else
  UNUSED(guard); UNUSED(table); UNUSED(id_column); UNUSED(vector_column);
#endif
  return ret;
}

// Pin and one-shot native probes share the same source and flashback eligibility.
template <typename CheckPrivilege>
int resolve_snapshot_source(ObExecContext &exec, const ParamStore &params, int64_t first,
                            CheckPrivilege check, ScanColumns &columns, ResidentRelation &source,
                            const share::schema::ObTableSchema *&table)
{
  int ret = OB_SUCCESS;
  for (int64_t i = first; i < first + 3; ++i) {
    if (!params.at(i).is_varchar() || params.at(i).get_varchar().empty()
        || params.at(i).get_varchar().length() > OB_MAX_TABLE_NAME_LENGTH) {
      return invalid_argument("Sirius requires valid table and column names");
    }
  }
  const ObObj &snapshot = params.at(first + 3);
  if (!snapshot.is_int() || snapshot.get_int() <= 0) {
    return invalid_argument("Sirius requires a positive BIGINT snapshot SCN");
  }
  columns = {params.at(first).get_varchar(), params.at(first + 1).get_varchar(), params.at(first + 2).get_varchar()};
  auto &session = *exec.get_my_session();
  const ObString db = session.get_database_name();
  auto *guard = exec.get_virtual_table_ctx().schema_guard_;
  share::SCN latest;
  if (!guard) {
    ret = OB_ERR_UNEXPECTED;
  } else if (db.empty() || db.length() > OB_MAX_TABLE_NAME_LENGTH) {
    ret = invalid_argument("Sirius requires a current database");
  } else if (OB_FAIL(check(&session, *guard, db, columns.table_))
             || OB_FAIL(columns.check_type(*guard, session.get_effective_tenant_id(), db, source.dims_, &table))) {
    LOG_WARN("Sirius snapshot source check failed", K(ret));
  } else if (!table || !resident_table_eligible(*table)) {
    ret = invalid_argument("Sirius requires a base table without row security policies");
  } else if (OB_FAIL(source.scn_.convert_for_sql(snapshot.get_int())) || OB_FAIL(get_scan_snapshot(exec, latest))) {
    LOG_WARN("unable to acquire Sirius source snapshot", K(ret));
  } else if (!source.scn_.is_valid_and_not_min() || source.scn_.is_max() || source.scn_ > latest) {
    ret = invalid_argument("Sirius requires a valid visible snapshot SCN");
  } else {
    source.id_column_ = table->get_column_schema(columns.id_)->get_column_id();
    source.vector_column_ = table->get_column_schema(columns.vector_)->get_column_id();
    OZ(check_resident_columns(*guard, *table, source.id_column_, source.vector_column_));
  }
  return ret;
}

template <typename Read>
int with_snapshot_connection(ObExecContext &exec, Read read)
{
  auto *proxy = exec.get_sql_proxy();
  if (!proxy || !proxy->get_pool() || proxy->get_pool()->get_type() != sqlclient::INNER_POOL) {
    return OB_ERR_UNEXPECTED;
  }
  int ret = OB_SUCCESS;
  auto &session = *exec.get_my_session();
  const int64_t start = session.get_query_start_time();
  auto *pool = static_cast<observer::ObInnerSQLConnectionPool *>(proxy->get_pool());
  observer::ObInnerSQLConnection *conn = nullptr;
  if (OB_FAIL(pool->acquire_spi_conn(&session, conn))) {
    LOG_WARN("failed to acquire Sirius snapshot scan connection", K(ret));
  } else if (!conn) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    const bool saved = conn->is_check_priv();
    conn->set_check_priv(true);
    ret = read(*conn);
    conn->set_check_priv(saved);
  }
  if (conn != nullptr) {
    const int close_ret = proxy->close(conn, ret);
    if (ret == OB_SUCCESS) { ret = close_ret; }
  }
  session.set_query_start_time(start);
  return ret;
}

template <typename CheckPrivilege>
int authorize_resident(ObExecContext &exec, const ResidentRelation &r, CheckPrivilege check)
{
  int ret = OB_SUCCESS;
  auto *guard = exec.get_virtual_table_ctx().schema_guard_;
  const share::schema::ObTableSchema *table = nullptr;
  const ObString db = ObString::make_string(r.db_);
  const ObString name = ObString::make_string(r.table_);
  if (guard == nullptr) { return OB_ERR_UNEXPECTED; }
  auto *tx = exec.get_my_session()->get_tx_desc();
  if (tx != nullptr && tx->is_in_tx() && !tx->is_all_parts_clean()) {
    return invalid_argument("Sirius cannot read a device snapshot in a transaction with uncommitted writes");
  }
  OZ(check(exec.get_my_session(), *guard, db, name));
  OZ(guard->get_table_schema(r.tenant_, db, name, false, table));
  if (OB_SUCC(ret) && (!table || table->get_table_id() != r.table_id_
      || table->get_schema_version() != r.schema_version_ || !resident_table_eligible(*table))) {
    ret = invalid_argument("Sirius device snapshot source schema has changed");
  }
  OZ(check_resident_columns(*guard, *table, r.id_column_, r.vector_column_));
  return ret;
}

int resident_error()
{
  const int ret = OB_ERR_UNEXPECTED;
  LOG_WARN("Sirius device snapshot operation failed", K(ret), "detail", sirius_resident_error());
  LOG_USER_ERROR(OB_ERR_UNEXPECTED, "Sirius device snapshot operation failed");
  return ret;
}

template <typename Search>
int execute_resident_join(ObPLExecCtx &ctx, int64_t nq, int64_t hits, Search search, ObObj &result)
{
  int ret = OB_SUCCESS;
  ObArenaAllocator mem("SiriusHits", OB_MALLOC_NORMAL_BLOCK_SIZE, MTL_ID());
  const int64_t n = nq * hits;
  auto *probe_ids = n == 0 ? nullptr : static_cast<int64_t *>(mem.alloc(nq * sizeof(int64_t)));
  auto *ids = n == 0 ? nullptr : static_cast<int64_t *>(mem.alloc(n * sizeof(int64_t)));
  auto *distances = n == 0 ? nullptr : static_cast<float *>(mem.alloc(n * sizeof(float)));
  if (n != 0 && (!probe_ids || !ids || !distances)) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(ctx.exec_ctx_->check_status())) {
  } else {
    const int rc = search(probe_ids, ids, distances);
    if (rc == SIRIUS_HOST_INVALID_VECTOR) {
      ret = invalid_argument("Sirius requires unique probe IDs and finite nonzero vectors");
    } else if (rc != 0) {
      ret = resident_error();
    }
  }
  ObSqlString json;
  OZ(json.reserve(n * MAX_JSON_PAIR_BYTES + 2));
  OZ(json.append("["));
  for (int64_t q = 0; OB_SUCC(ret) && q < nq; ++q) {
    for (int64_t j = 0; OB_SUCC(ret) && j < hits; ++j) {
      const int64_t i = q * hits + j;
      OZ(json.append_fmt("%s[%ld,%ld,%.9g]", i ? "," : "", probe_ids[q], ids[i], static_cast<double>(distances[i])));
    }
  }
  OZ(json.append("]"));
  if (OB_SUCC(ret) && json.length() > MAX_RESULT_BYTES) { ret = OB_SIZE_OVERFLOW; }
  ObString output;
  OZ(ob_write_string(*ctx.allocator_, json.string(), output));
  if (OB_SUCC(ret)) {
    result.set_varchar(output);
    result.set_collation_type(ObCharset::get_default_collation(ObCharset::get_default_charset()));
  }
  return ret;
}

uint32_t read_little_u32(const char *bytes)
{
  uint32_t value;
  MEMCPY(&value, bytes, sizeof(value));
  return le32toh(value);
}

int join_host_probes(ObPLExecCtx &ctx, const ResidentRelation &corpus, const int64_t *probe_ids,
                     const float *vectors, int64_t nq, int64_t k, ObObj &result)
{
  return execute_resident_join(ctx, nq, std::min(k, corpus.rows_),
      [&](int64_t *out_qids, int64_t *ids, float *distances) {
    return sirius_resident_join_host(corpus.gpu_, probe_ids, vectors, nq, k, out_qids, ids, distances);
  }, result);
}

template <typename CheckPrivilege>
int join_table_probes(ObPLExecCtx &ctx, const ParamStore &params, const ResidentRelation &corpus,
                      int64_t k, CheckPrivilege check, ObObj &result)
{
  if (!params.at(5).is_int32() || !params.at(7).is_int32()) {
    return invalid_argument("SIRIUS_SEARCH_TABLE expects an integer probe_count and allow_newer_probes");
  }
  const int64_t limit = params.at(5).get_int32();
  const int32_t newer = params.at(7).get_int32();
  if (limit < 1 || limit > MAX_PROBES || limit * k > MAX_PAIRS || (newer != 0 && newer != 1)) {
    return invalid_argument("SIRIUS_SEARCH_TABLE requires 1..128 probes, up to 960 pairs and allow_newer_probes 0 or 1");
  }
  auto &exec = *ctx.exec_ctx_;
  ResidentRelation source;
  ScanColumns columns;
  const share::schema::ObTableSchema *table = nullptr;
  int ret = resolve_snapshot_source(exec, params, 1, check, columns, source, table);
  if (ret != OB_SUCCESS) { return ret; }
  if (source.dims_ != corpus.dims_) {
    return invalid_argument("SIRIUS_SEARCH_TABLE requires matching vector dimensions");
  } else if (source.scn_ < corpus.scn_ || (!newer && source.scn_ != corpus.scn_)) {
    return invalid_argument("SIRIUS_SEARCH_TABLE requires matching SCNs unless newer probes are explicitly allowed");
  } else {
    ObArenaAllocator mem("SiriusProbes", OB_MALLOC_NORMAL_BLOCK_SIZE, MTL_ID());
    auto *ids = static_cast<int64_t *>(mem.alloc(limit * sizeof(int64_t)));
    auto *vectors = static_cast<float *>(mem.alloc(limit * source.dims_ * sizeof(float)));
    if (!ids || !vectors) { return OB_ALLOCATE_MEMORY_FAILED; }
    const ObString db = exec.get_my_session()->get_database_name();
    int64_t nq = 0;
    OZ(with_snapshot_connection(exec, [&](observer::ObInnerSQLConnection &conn) {
      return columns.scan(conn, exec, db, source.scn_, source.dims_, limit, nullptr,
          [&](int64_t id, const ObString &bytes, bool, bool) -> int {
        if (nq >= limit) { return OB_ERR_UNEXPECTED; }
        MEMCPY(vectors + nq * source.dims_, bytes.ptr(), bytes.length());
        ids[nq++] = id;
        return OB_SUCCESS;
      });
    }));
    OZ(join_host_probes(ctx, corpus, ids, vectors, nq, k, result));
  }
  return ret;
}

int join_client_probes(ObPLExecCtx &ctx, const ObObj &request, const ResidentRelation &corpus,
                       int64_t k, ObObj &result)
{
  int ret = OB_SUCCESS;
  ObArenaAllocator mem("SiriusProbes", OB_MALLOC_NORMAL_BLOCK_SIZE, MTL_ID());
  ObString bytes;
  int64_t length = 0;
  ObTextStringIter reader(request);
  OZ(ObTextStringHelper::build_text_iter(reader, ctx.exec_ctx_, ctx.exec_ctx_->get_my_session(), &mem, &mem));
  OZ(reader.get_byte_len(length));
  if (OB_SUCC(ret) && (length < 12 || length > 1024 * 1024)) {
    ret = invalid_argument("SIRIUS_SEARCH_BATCH requires an SVQ1 request of at most 1 MiB");
  }
  OZ(reader.get_full_data(bytes));
  if (OB_SUCC(ret)) {
    if (bytes.length() != length || MEMCMP(bytes.ptr(), "SVQ1", 4) != 0) {
      return invalid_argument("invalid Sirius request length or SVQ1 magic");
    }
    const int64_t dims = read_little_u32(bytes.ptr() + 4);
    const int64_t nq = read_little_u32(bytes.ptr() + 8);
    if (dims != corpus.dims_ || nq < 1 || nq > SIRIUS_RESIDENT_MAX_PROBES || nq * k > MAX_CLIENT_PAIRS
        || length != 12 + nq * (8 + dims * 4)) {
      return invalid_argument("invalid Sirius request dimension, probe count, output pair count or record length");
    }
    auto *qids = static_cast<int64_t *>(mem.alloc(nq * sizeof(int64_t)));
    auto *vectors = static_cast<float *>(mem.alloc(nq * dims * sizeof(float)));
    if (!qids || !vectors) { return OB_ALLOCATE_MEMORY_FAILED; }
    const char *record = bytes.ptr() + 12;
    for (int64_t q = 0; q < nq; ++q) {
      uint64_t id;
      MEMCPY(&id, record, sizeof(id));
      id = le64toh(id);
      MEMCPY(qids + q, &id, sizeof(id));
      record += sizeof(id);
#if __BYTE_ORDER == __LITTLE_ENDIAN
      MEMCPY(vectors + q * dims, record, dims * sizeof(float));
#else
      for (int64_t j = 0; j < dims; ++j) {
        const uint32_t bits = read_little_u32(record + j * sizeof(float));
        MEMCPY(vectors + q * dims + j, &bits, sizeof(bits));
      }
#endif
      record += dims * sizeof(float);
    }
    ret = join_host_probes(ctx, corpus, qids, vectors, nq, k, result);
  }
  return ret;
}

int build_resident_snapshot(observer::ObInnerSQLConnection &conn, ObExecContext &exec, const ObString &db,
                            const ScanColumns &columns, int64_t remaining_bytes, ResidentRelation &relation)
{
  int ret = OB_SUCCESS;
  const int64_t bytes_per_row = relation.dims_ * sizeof(float) + sizeof(int64_t) + sizeof(float);
  ObSqlString count_sql;
  OZ(count_sql.append("SELECT COUNT(*)"));
  OZ(columns.append_source(count_sql, db, relation.scn_));
  // SMART_VAR declares its owning holder outside its conditional body. Close
  // the count cursor before opening the row scan on the same SPI connection.
  {
    SMART_VAR(ObMySQLProxy::MySQLResult, result) {
      if (OB_SUCC(ret)) {
        OZ(conn.execute_read(relation.tenant_, count_sql.ptr(), result));
        if (OB_SUCC(ret) && result.get_result() == nullptr) { ret = OB_ERR_UNEXPECTED; }
        OZ(result.get_result()->next());
        OZ(result.get_result()->get_int(0L, relation.rows_));
      }
    }
  }
  if (OB_SUCC(ret)) {
    if (relation.rows_ < 0 || relation.rows_ > remaining_bytes / bytes_per_row) {
      ret = invalid_argument("SIRIUS_PIN exceeds the session's 512 MiB device snapshot limit");
    } else if (sirius_resident_create(relation.rows_, relation.dims_, &relation.gpu_) != 0) {
      ret = resident_error();
    } else {
      relation.bytes_ = relation.rows_ * bytes_per_row;
    }
  }

  if (OB_SUCC(ret) && relation.rows_ > 0) {
    ObArenaAllocator mem("SiriusPin", OB_MALLOC_NORMAL_BLOCK_SIZE, MTL_ID());
    const int64_t tile_rows = std::min<int64_t>(relation.rows_, TILE_BYTES / (relation.dims_ * sizeof(float)));
    float *values = static_cast<float *>(mem.alloc(tile_rows * relation.dims_ * sizeof(float)));
    int64_t *ids = static_cast<int64_t *>(mem.alloc(tile_rows * sizeof(int64_t)));
    int64_t uploaded = 0, used = 0;
    auto flush = [&]() -> int {
      int status = exec.check_status();
      if (status == OB_SUCCESS && used > 0) {
        const int rc = sirius_resident_upload(relation.gpu_, uploaded, used, ids, values);
        if (rc == SIRIUS_HOST_INVALID_VECTOR) {
          status = invalid_argument("SIRIUS_PIN cosine distance requires finite nonzero vectors");
        } else if (rc != 0) {
          status = resident_error();
        } else {
          uploaded += used;
          used = 0;
        }
      }
      return status;
    };
    if (nullptr == values || nullptr == ids) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
    } else {
      OZ(columns.scan(conn, exec, db, relation.scn_, relation.dims_, 0, nullptr,
          [&](int64_t id, const ObString &bytes, bool, bool) -> int {
        if (uploaded + used >= relation.rows_) { return OB_ERR_UNEXPECTED; }
        MEMCPY(values + used * relation.dims_, bytes.ptr(), bytes.length());
        ids[used++] = id;
        return used == tile_rows ? flush() : OB_SUCCESS;
      }, true));
      OZ(flush());
      if (OB_SUCC(ret) && uploaded != relation.rows_) { ret = OB_ERR_UNEXPECTED; }
    }
  }
  if (OB_SUCC(ret) && sirius_resident_finalize(relation.gpu_) != 0) { ret = resident_error(); }
  return ret;
}

int pin_relation(ObPLExecCtx &ctx, const ObString &db, const ScanColumns &columns,
                 const share::schema::ObTableSchema &table, ResidentRelation &staged, ObObj &result)
{
  int ret = OB_SUCCESS;
  auto &session = *ctx.exec_ctx_->get_my_session();
  std::shared_ptr<ResidentRelations> registry;
  if (OB_FAIL(get_or_attach_relations(session, registry))) {
    LOG_WARN("failed to acquire session Sirius device state", K(ret));
  } else {
    std::lock_guard<std::mutex> lock(registry->mutex_);
    if (ObSiriusSessionState::get(session).get() != registry.get()) { return OB_EAGAIN; }
    ResidentRelation *empty_slot = nullptr;
    int64_t remaining = MAX_PINNED_BYTES;
    for (auto &slot : registry->slots_) {
      if (!slot.gpu_) {
        empty_slot = &slot;
      } else if (slot.owned_by(session) && slot.table_id_ == table.get_table_id()
                 && slot.schema_version_ == table.get_schema_version() && slot.scn_ == staged.scn_
                 && slot.id_column_ == staged.id_column_ && slot.vector_column_ == staged.vector_column_) {
        if (slot.refs_ == INT64_MAX) { return OB_SIZE_OVERFLOW; }
        ++slot.refs_;
        result.set_int(slot.token_);
        return OB_SUCCESS;
      } else {
        remaining -= slot.bytes_;
      }
    }
    if (!empty_slot) {
      ret = invalid_argument("SIRIUS_PIN supports up to four pinned relations per session");
    } else {
      staged.tenant_ = session.get_effective_tenant_id();
      staged.user_ = session.get_user_id();
      staged.priv_user_ = session.get_priv_user_id();
      staged.table_id_ = table.get_table_id();
      staged.schema_version_ = table.get_schema_version();
      MEMCPY(staged.db_, db.ptr(), db.length());
      MEMCPY(staged.table_, columns.table_.ptr(), columns.table_.length());
      OZ(with_snapshot_connection(*ctx.exec_ctx_, [&](observer::ObInnerSQLConnection &conn) {
        return build_resident_snapshot(conn, *ctx.exec_ctx_, db, columns, remaining, staged);
      }));
    }
    if (OB_SUCC(ret)) {
      // Unique across sessions, including recycled session objects. The token
      // only selects entries owned by this connection and effective principal.
      static std::atomic<int64_t> next_token(ObTimeUtility::current_time());
      staged.token_ = next_token.fetch_add(1, std::memory_order_relaxed);
      staged.refs_ = 1;
      *empty_slot = staged;
      result.set_int(staged.token_);
    } else {
      if (staged.gpu_) { sirius_resident_destroy(staged.gpu_); }
      if (registry->empty()) { ObSiriusSessionState::clear(session); }
    }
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

int ObDBMSVectorMySql::sirius_pin(ObPLExecCtx &ctx, ParamStore &params, ObObj &result)
{
#ifndef OB_SIRIUS_HOST_BATCH
  UNUSED(ctx); UNUSED(params); UNUSED(result);
  LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_PIN requires a GPU-enabled observer");
  return OB_NOT_SUPPORTED;
#else
  int ret = OB_SUCCESS;
  if (!ctx.exec_ctx_ || !ctx.exec_ctx_->get_my_session()) { return OB_ERR_UNEXPECTED; }
  if (params.count() != 4) { return invalid_argument("SIRIUS_PIN requires three names and a snapshot SCN"); }
  ScanColumns columns;
  ResidentRelation staged;
  const share::schema::ObTableSchema *table = nullptr;
  OZ(resolve_snapshot_source(*ctx.exec_ctx_, params, 0, check_table_select_privilege, columns, staged, table));
  OZ(pin_relation(ctx, ctx.exec_ctx_->get_my_session()->get_database_name(), columns, *table, staged, result));
  return ret;
#endif
}

int ObDBMSVectorMySql::sirius_search(ObPLExecCtx &ctx, ParamStore &params, ObObj &result)
{
#ifndef OB_SIRIUS_HOST_BATCH
  UNUSED(ctx); UNUSED(params); UNUSED(result);
  LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_SEARCH requires a GPU-enabled observer");
  return OB_NOT_SUPPORTED;
#else
  int ret = OB_SUCCESS;
  if (!ctx.exec_ctx_ || !ctx.allocator_ || !ctx.exec_ctx_->get_my_session()) { return OB_ERR_UNEXPECTED; }
  if (params.count() != 6 || !params.at(0).is_int() || !params.at(1).is_int()
      || !params.at(2).is_int32() || !params.at(3).is_int32() || !params.at(4).is_int32()
      || !params.at(5).is_int32()) {
    return invalid_argument("SIRIUS_SEARCH requires two handles, offset, probe count, k and allow_newer_probes");
  }
  const int64_t offset = params.at(2).get_int32();
  const int64_t count = params.at(3).get_int32();
  const int64_t k = params.at(4).get_int32();
  const int32_t allow_newer = params.at(5).get_int32();
  if (allow_newer != 0 && allow_newer != 1) { return invalid_argument("allow_newer_probes must be 0 or 1"); }
  if (offset < 0 || count < 1 || count > MAX_PROBES || k < 1 || k > MAX_K || count * k > MAX_PAIRS) {
    return invalid_argument("SIRIUS_SEARCH supports a nonnegative offset, 1..128 probes, k 1..64, and up to 960 pairs");
  }
  auto &session = *ctx.exec_ctx_->get_my_session();
  auto registry = std::static_pointer_cast<ResidentRelations>(ObSiriusSessionState::get(session));
  if (!registry) { return invalid_argument("unknown Sirius device snapshot handle"); }
  std::lock_guard<std::mutex> lock(registry->mutex_);
  auto *probes = registry->find(session, params.at(0).get_int());
  auto *corpus = registry->find(session, params.at(1).get_int());
  if (!probes || !corpus) { return invalid_argument("unknown Sirius device snapshot handle"); }
  OZ(authorize_resident(*ctx.exec_ctx_, *probes, check_table_select_privilege));
  OZ(authorize_resident(*ctx.exec_ctx_, *corpus, check_table_select_privilege));
  if (OB_SUCC(ret) && (probes->scn_ < corpus->scn_ || (!allow_newer && probes->scn_ != corpus->scn_))) {
    ret = invalid_argument("SIRIUS_SEARCH requires matching SCNs unless newer probes are explicitly allowed");
  } else if (OB_SUCC(ret) && probes->dims_ != corpus->dims_) {
    ret = invalid_argument("SIRIUS_SEARCH requires matching vector dimensions");
  }
  const int64_t nq = std::min(count, std::max<int64_t>(0, probes->rows_ - offset));
  const int64_t hits = std::min(k, corpus->rows_);
  OZ(execute_resident_join(ctx, nq, hits, [&](int64_t *probe_ids, int64_t *ids, float *distances) {
    return nq == 0 || hits == 0 ? 0 :
        sirius_resident_join(probes->gpu_, corpus->gpu_, offset, nq, k, probe_ids, ids, distances);
  }, result));
  return ret;
#endif
}

int ObDBMSVectorMySql::sirius_search_batch(ObPLExecCtx &ctx, ParamStore &params, ObObj &result)
{
#ifndef OB_SIRIUS_HOST_BATCH
  UNUSED(ctx); UNUSED(params); UNUSED(result);
  LOG_USER_ERROR(OB_NOT_SUPPORTED, "Sirius host-probe search requires a GPU-enabled observer");
  return OB_NOT_SUPPORTED;
#else
  int ret = OB_SUCCESS;
  if (!ctx.exec_ctx_ || !ctx.allocator_ || !ctx.exec_ctx_->get_my_session()) { return OB_ERR_UNEXPECTED; }
  // The two SQL declarations share the host-probe bridge. PL supplies all
  // declared arguments, including defaults, so their arities are unambiguous.
  const bool table_probes = params.count() == 8;
  if ((!table_probes && params.count() != 3) || !params.at(0).is_int()) {
    return invalid_argument("Sirius host-probe search requires a corpus handle");
  }
  if (!table_probes && (!params.at(1).is_lob_storage() || params.at(1).get_collation_type() != CS_TYPE_BINARY)) {
    return invalid_argument("SIRIUS_SEARCH_BATCH requires an SVQ1 binary request");
  }
  const ObObj &top_k = params.at(table_probes ? 6 : 2);
  if (!top_k.is_int32() || top_k.get_int32() < 1 || top_k.get_int32() > MAX_K) {
    return invalid_argument("Sirius host-probe search expects top_k in 1..64");
  }
  const int64_t k = top_k.get_int32();
  auto &session = *ctx.exec_ctx_->get_my_session();
  auto registry = std::static_pointer_cast<ResidentRelations>(ObSiriusSessionState::get(session));
  if (!registry) { return invalid_argument("unknown Sirius device snapshot handle"); }
  std::lock_guard<std::mutex> lock(registry->mutex_);
  auto *corpus = registry->find(session, params.at(0).get_int());
  if (!corpus) { return invalid_argument("unknown Sirius device snapshot handle"); }
  OZ(authorize_resident(*ctx.exec_ctx_, *corpus, check_table_select_privilege));
  if (OB_SUCC(ret)) {
    ret = table_probes ? join_table_probes(ctx, params, *corpus, k, check_table_select_privilege, result)
                       : join_client_probes(ctx, params.at(1), *corpus, k, result);
  }
  return ret;
#endif
}

int ObDBMSVectorMySql::sirius_unpin(ObPLExecCtx &ctx, ParamStore &params, ObObj &result)
{
#ifndef OB_SIRIUS_HOST_BATCH
  UNUSED(ctx); UNUSED(params); UNUSED(result);
  LOG_USER_ERROR(OB_NOT_SUPPORTED, "SIRIUS_UNPIN requires a GPU-enabled observer");
  return OB_NOT_SUPPORTED;
#else
  if (!ctx.exec_ctx_ || !ctx.exec_ctx_->get_my_session()) { return OB_ERR_UNEXPECTED; }
  if (params.count() != 1 || !params.at(0).is_int()) {
    return invalid_argument("SIRIUS_UNPIN requires one BIGINT snapshot handle");
  }
  auto &session = *ctx.exec_ctx_->get_my_session();
  auto registry = std::static_pointer_cast<ResidentRelations>(ObSiriusSessionState::get(session));
  if (!registry) { return invalid_argument("unknown Sirius device snapshot handle"); }
  std::lock_guard<std::mutex> lock(registry->mutex_);
  auto *slot = registry->find(session, params.at(0).get_int());
  if (!slot) { return invalid_argument("unknown Sirius device snapshot handle"); }
  if (--slot->refs_ == 0) {
    sirius_resident_destroy(slot->gpu_);
    *slot = ResidentRelation();
    if (registry->empty()) { ObSiriusSessionState::clear(session); }
  }
  result.set_int(1);
  return OB_SUCCESS;
#endif
}
} // namespace pl
} // namespace oceanbase
