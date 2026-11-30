/**
 * Copyright (C) 2026 OceanBase
 * 本文件包含机密及专有信息，未经授权不得使用或披露。
 */

#include <gtest/gtest.h>
#include <cstdlib>
#define USING_LOG_PREFIX SERVER
#define protected public
#define private public

#include "env/ob_simple_cluster_test_base.h"
#include "mittest/env/ob_simple_server_helper.h"
#include "storage/tx_storage/ob_ls_service.h"
#include "storage/access/ob_table_scan_iterator.h"
#include "storage/async_index/ob_async_index_compaction_info.h"
#include "storage/async_index/ob_deletion_bitmap_provider.h"
#include "storage/async_index/ob_deletion_row_iter.h"
#include "storage/ob_micro_block_format_version_helper.h"
#include "share/schema/ob_table_schema.h"
#include "sensitive_test/object_storage/object_storage_authorization_info.h"
#include "unittest/storage/sslog/test_mock_palf_kv.h"

namespace oceanbase
{
const char *shared_storage_info = nullptr;
OB_MOCK_PALF_KV_FOR_REPLACE_SYS_TENANT

namespace unittest
{

using namespace oceanbase::storage;
using namespace oceanbase::share;
using namespace oceanbase::share::schema;
using namespace oceanbase::common;
using namespace oceanbase::blocksstable;

class TestRunCtx
{
public:
  uint64_t tenant_id_ = 0;
};
TestRunCtx R;

class MockDeletionQueryRowIterator : public ObQueryRowIterator
{
public:
  MockDeletionQueryRowIterator(ObDatumRow **rows, const int64_t row_count)
      : rows_(rows), row_count_(row_count), row_idx_(0)
  {}
  virtual ~MockDeletionQueryRowIterator() = default;
  virtual int get_next_row(ObDatumRow *&row) override
  {
    int ret = OB_SUCCESS;
    if (row_idx_ >= row_count_) {
      ret = OB_ITER_END;
    } else {
      row = rows_[row_idx_++];
    }
    return ret;
  }
  virtual void reset() override { row_idx_ = 0; }

private:
  ObDatumRow **rows_;
  int64_t row_count_;
  int64_t row_idx_;
};

// Keep the scan wrapper alive while testing logical row-SCN filtering. Detach
// stack-owned iterators before their destructors, including on ASSERT failure.
class MockDeletionScan
{
public:
  MockDeletionScan(ObDatumRow **rows, const int64_t count,
      const int64_t base_snapshot, const int64_t async_snapshot)
      : source_(rows, count)
  {
    scan_.is_inited_ = true;
    scan_.scan_param_ = &iter_.scan_param_;
    scan_.main_iter_ = &source_;
    iter_.is_inited_ = true;
    iter_.base_snapshot_ = base_snapshot;
    iter_.async_snapshot_ = async_snapshot;
    iter_.trans_col_idx_ = 2;
    iter_.row_iter_ = &scan_;
  }
  ~MockDeletionScan()
  {
    iter_.row_iter_ = nullptr;
    scan_.main_iter_ = nullptr;
    scan_.scan_param_ = nullptr;
    scan_.is_inited_ = false;
  }
  MockDeletionQueryRowIterator source_;
  ObTableScanIterator scan_;
  ObDeletionRowIter iter_;
};

static int init_deletion_row(ObIAllocator &allocator, ObDatumRow &row,
    const int64_t doc_id, const int64_t row_scn)
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(row.init(allocator, 3))) {
    SERVER_LOG(WARN, "fail to init deletion row", K(ret));
  } else {
    row.storage_datums_[0].set_int(doc_id);
    row.storage_datums_[1].set_int(INT64_MAX);
    row.storage_datums_[2].set_int(-row_scn);
  }
  return ret;
}

class TestDeletionBitmapProvider : public ObSimpleClusterTestBase
{
public:
  TestDeletionBitmapProvider()
      : ObSimpleClusterTestBase("test_deletion_bitmap_", "16G", "16G", "24G")
  {}

  void SetUp() override
  {
    if (!is_started_) {
      const char *options = std::getenv("OB_MITTEST_EXTRA_OPTSTR");
      if (nullptr != options && '\0' != options[0]) {
        get_curr_simple_server().set_extra_optstr(options);
      }
    }
    ObSimpleClusterTestBase::SetUp();
  }

  // Finish gtest/XML reporting before the base fixture exits the process.
  static void TearDownTestCase() {}

protected:
  void prepare_read_info(const ObTabletID &tablet_id, ObAsyncDeleteReadInfo &info)
  {
    ObTableSchema schema;
    schema.set_tenant_id(R.tenant_id_);
    schema.set_database_id(1);
    schema.set_tablegroup_id(1);
    schema.set_table_id(900001);
    ASSERT_EQ(OB_SUCCESS, schema.set_table_name("deletion_cache_fixture"));
    schema.set_table_type(USER_INDEX);
    schema.set_index_type(INDEX_TYPE_ASYNC_DELETE_INDEX_LOCAL);
    schema.set_index_status(INDEX_STATUS_AVAILABLE);
    schema.set_schema_version(100);
    schema.set_rowkey_column_num(1);
    schema.set_index_column_num(1);
    schema.set_max_used_column_id(OB_HIDDEN_PK_INCREMENT_COLUMN_ID);
    schema.set_merge_engine_type(ObMergeEngineType::OB_MERGE_ENGINE_PARTIAL_UPDATE);
    schema.set_micro_block_format_version(ObMicroBlockFormatVersionHelper::LATEST_VERSION);
    schema.set_block_size(16 * 1024);
    schema.set_compress_func_name("none");
    schema.set_row_store_type(FLAT_ROW_STORE);
    schema.set_pctfree(10);
    schema.set_data_table_id(900000);
    ObColumnSchemaV2 column;
    column.set_tenant_id(R.tenant_id_);
    column.set_table_id(schema.get_table_id());
    column.set_column_id(OB_HIDDEN_PK_INCREMENT_COLUMN_ID);
    ASSERT_EQ(OB_SUCCESS, column.set_column_name(OB_HIDDEN_PK_INCREMENT_COLUMN_NAME));
    column.set_data_type(ObUInt64Type);
    column.set_charset_type(CHARSET_BINARY);
    column.set_collation_type(CS_TYPE_BINARY);
    column.set_accuracy(ObAccuracy::MAX_ACCURACY[ObUInt64Type]);
    column.set_nullable(false);
    column.set_is_hidden(false);
    column.set_rowkey_position(1);
    column.set_index_position(1);
    column.set_order_in_rowkey(ObOrderType::ASC);
    ASSERT_EQ(OB_SUCCESS, schema.add_column(column));
    ASSERT_EQ(OB_SUCCESS, info.init(schema, tablet_id));
    ASSERT_TRUE(info.is_valid());
  }

  // These cases cover cache/handle semantics. Real Delete Tablet scans, their
  // publication checks and DROP behavior live in the SS integration suite.
  void seed_bitmap(ObIAllocator &allocator, const ObAsyncDeleteReadInfo &info,
      const int64_t *doc_ids, const int64_t count,
      const int64_t async_snapshot = 100, const int64_t base_snapshot = 0)
  {
    ObRoaringBitmap bitmap(&allocator);
    for (int64_t i = 0; i < count; ++i) {
      ASSERT_EQ(OB_SUCCESS, bitmap.value_add(doc_ids[i]));
    }
    ASSERT_EQ(OB_SUCCESS, ObDeletionBitmapProvider::put_bitmap_to_cache(
        R.tenant_id_, info.tablet_id_, async_snapshot, bitmap, allocator, base_snapshot));
  }

  int get_bitmap(ObIAllocator &allocator, const ObAsyncDeleteReadInfo &info,
      ObDeletionBitmapHandle &handle, const int64_t snapshot = 100, const int64_t base = 0)
  {
    return ObDeletionBitmapProvider::get_or_build_bitmap(
        ObLSID(1001), snapshot, allocator, handle, base, info);
  }
};

TEST_F(TestDeletionBitmapProvider, observer_start)
{
  SERVER_LOG(INFO, "observer_start succ");
}

TEST_F(TestDeletionBitmapProvider, add_tenant)
{
  ASSERT_EQ(OB_SUCCESS, create_tenant_with_retry("del_bmp_t", "5G", "8G", false, 4));
  ASSERT_EQ(OB_SUCCESS, get_tenant_id(R.tenant_id_, "del_bmp_t"));
  ASSERT_NE(0UL, R.tenant_id_);
  ASSERT_EQ(OB_SUCCESS, get_curr_simple_server().init_sql_proxy2("del_bmp_t"));
}

TEST_F(TestDeletionBitmapProvider, ordinary_table_is_not_a_deletion_scan_input)
{
  ObMySQLProxy &sql_proxy = get_curr_simple_server().get_sql_proxy2();
  int64_t affected_rows = 0;
  ASSERT_EQ(OB_SUCCESS, sql_proxy.write("DROP TABLE IF EXISTS t_del_mock", affected_rows));
  ASSERT_EQ(OB_SUCCESS, sql_proxy.write(
      "CREATE TABLE t_del_mock (doc_id BIGINT UNSIGNED PRIMARY KEY)", affected_rows));
  ObTabletID tablet_id;
  ObLSID ls_id;
  ASSERT_EQ(OB_SUCCESS, SSH::select_table_tablet(R.tenant_id_, "t_del_mock", tablet_id));
  ASSERT_EQ(OB_SUCCESS, SSH::select_table_loc(R.tenant_id_, "t_del_mock", ls_id));
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(tablet_id, info));
    // Even a valid persisted description must not turn an ordinary Tablet into
    // a Delete input. Repeated failures must not populate the bitmap cache.
    ObDeletionBitmapCacheKey key(R.tenant_id_, tablet_id, 100);
    for (int i = 0; i < 2; ++i) {
      ObDeletionRowIter row_iter;
      ASSERT_EQ(OB_REPLICA_NOT_READABLE, row_iter.init(ls_id, 100, allocator, 0, info));
      ASSERT_FALSE(row_iter.is_inited_);
      ASSERT_EQ(nullptr, row_iter.row_iter_);
      ObDeletionBitmapHandle handle;
      ASSERT_EQ(OB_REPLICA_NOT_READABLE, ObDeletionBitmapProvider::get_or_build_bitmap(
          ls_id, 100, allocator, handle, 0, info));
      ASSERT_FALSE(handle.is_valid());
      ObDeletionBitmapCacheHandle cached;
      ASSERT_EQ(OB_ENTRY_NOT_EXIST, OB_DELETION_BITMAP_CACHE.get_bitmap(key, cached));
    }
  }
}

TEST_F(TestDeletionBitmapProvider, row_iter_filters_exclusive_base_and_inclusive_snapshot)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObDatumRow old_row, base_row, visible_row, boundary_row, future_row;
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, old_row, 1, 49));
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, base_row, 2, 50));
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, visible_row, 3, 51));
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, boundary_row, 4, 100));
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, future_row, 5, 101));
    ObDatumRow *rows[] = {&old_row, &base_row, &visible_row, &boundary_row, &future_row};
    MockDeletionScan scan(rows, ARRAYSIZEOF(rows), 50, 100);
    ASSERT_EQ(OB_SUCCESS, scan.iter_.next());
    ASSERT_EQ(3, scan.iter_.get_current_doc_id());
    ASSERT_EQ(OB_SUCCESS, scan.iter_.next());
    ASSERT_EQ(4, scan.iter_.get_current_doc_id());
    ASSERT_EQ(OB_SUCCESS, scan.iter_.next());
    ASSERT_TRUE(scan.iter_.is_end());
    ASSERT_EQ(OB_SUCCESS, scan.iter_.next());
  }
}

TEST_F(TestDeletionBitmapProvider, row_iter_advance_skips_invisible_rows)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObDatumRow first, invisible, last;
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, first, 1, 90));
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, invisible, 5, 110));
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, last, 9, 100));
    ObDatumRow *rows[] = {&first, &invisible, &last};
    MockDeletionScan scan(rows, ARRAYSIZEOF(rows), 0, 100);
    ASSERT_EQ(OB_SUCCESS, scan.iter_.next());
    ASSERT_EQ(OB_SUCCESS, scan.iter_.advance_to(5));
    ASSERT_EQ(9, scan.iter_.get_current_doc_id());
    ASSERT_EQ(OB_SUCCESS, scan.iter_.advance_to(9));
    ASSERT_EQ(9, scan.iter_.get_current_doc_id());
    ASSERT_EQ(OB_SUCCESS, scan.iter_.advance_to(10));
    ASSERT_TRUE(scan.iter_.is_end());
  }
}

TEST_F(TestDeletionBitmapProvider, row_iter_empty_interval_and_positive_row_scn)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObDatumRow row;
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, row, 7, 100));
    row.storage_datums_[2].set_int(100);
    ObDatumRow *rows[] = {&row};
    MockDeletionScan visible(rows, 1, 99, 100);
    ASSERT_EQ(OB_SUCCESS, visible.iter_.next());
    ASSERT_EQ(7, visible.iter_.get_current_doc_id());
    MockDeletionScan empty_interval(rows, 1, 100, 100);
    ASSERT_EQ(OB_SUCCESS, empty_interval.iter_.next());
    ASSERT_TRUE(empty_interval.iter_.is_end());
    MockDeletionScan no_rows(nullptr, 0, 0, 100);
    ASSERT_EQ(OB_SUCCESS, no_rows.iter_.next());
    ASSERT_TRUE(no_rows.iter_.is_end());
  }
}

TEST_F(TestDeletionBitmapProvider, row_iter_rejects_missing_or_invalid_row_scn)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObDatumRow row;
    ASSERT_EQ(OB_SUCCESS, init_deletion_row(allocator, row, 1, 100));
    ObDatumRow *rows[] = {&row};
    for (const int64_t bad_scn : {int64_t(0), int64_t(INT64_MIN)}) {
      row.storage_datums_[2].set_int(bad_scn);
      MockDeletionScan scan(rows, 1, 0, 100);
      ASSERT_EQ(OB_ERR_UNEXPECTED, scan.iter_.next());
    }
    row.storage_datums_[2].set_int(-100);
    for (const int64_t bad_idx : {int64_t(-1), int64_t(3)}) {
      MockDeletionScan scan(rows, 1, 0, 100);
      scan.iter_.trans_col_idx_ = bad_idx;
      ASSERT_EQ(OB_ERR_UNEXPECTED, scan.iter_.next());
    }
  }
}

TEST_F(TestDeletionBitmapProvider, cached_bitmap_membership_and_inclusive_ranges)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(ObTabletID(800000001), info));
    const int64_t ids[] = {1, 3, 5, 7, 10, 100, 200, 500, 1000};
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, ids, ARRAYSIZEOF(ids)));
    ObDeletionBitmapHandle handle;
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, handle));
    ASSERT_TRUE(handle.is_valid());
    ASSERT_FALSE(handle.is_empty());
    ASSERT_EQ(ARRAYSIZEOF(ids), handle.get_deletion_count());
    for (const auto id : ids) {
      ASSERT_TRUE(handle.contains(id));
      ASSERT_TRUE(handle.contains_any_in_range(id, id));
    }
    ASSERT_FALSE(handle.contains(2));
    ASSERT_FALSE(handle.contains_any_in_range(11, 99));
    ASSERT_FALSE(handle.contains_any_in_range(1001, 2000));
    ASSERT_TRUE(handle.contains_any_in_range(11, 100));
    ASSERT_TRUE(handle.contains_any_in_range(1000, 1001));
  }
}

TEST_F(TestDeletionBitmapProvider, cached_bitmap_iterator_rescan_and_advance)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(ObTabletID(800000002), info));
    const int64_t ids[] = {1, 3, 5, 7, 10, 100, 200, 500, 1000};
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, ids, ARRAYSIZEOF(ids)));
    ObDeletionBitmapHandle handle;
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, handle));
    int64_t id = 0;
    ASSERT_EQ(OB_NOT_INIT, handle.get_next(id));
    ASSERT_EQ(OB_SUCCESS, handle.open_iter());
    ASSERT_EQ(OB_INIT_TWICE, handle.open_iter());
    for (const auto expected : ids) {
      ASSERT_EQ(OB_SUCCESS, handle.get_next(id));
      ASSERT_EQ(expected, id);
    }
    ASSERT_EQ(OB_ITER_END, handle.get_next(id));
    ASSERT_EQ(OB_SUCCESS, handle.rescan());
    ASSERT_EQ(OB_SUCCESS, handle.get_next(id));
    ASSERT_EQ(1, id);
    ASSERT_EQ(OB_SUCCESS, handle.advance_to(6, id));
    ASSERT_EQ(7, id);
    ASSERT_EQ(OB_SUCCESS, handle.get_next(id));
    ASSERT_EQ(10, id);
    ASSERT_EQ(OB_SUCCESS, handle.advance_to(1000, id));
    ASSERT_EQ(1000, id);
    ASSERT_EQ(OB_ITER_END, handle.advance_to(1001, id));
  }
}

TEST_F(TestDeletionBitmapProvider, cached_empty_bitmap_is_valid)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(ObTabletID(800000003), info));
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, nullptr, 0));
    ObDeletionBitmapHandle handle;
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, handle));
    ASSERT_TRUE(handle.is_valid());
    ASSERT_TRUE(handle.is_empty());
    ASSERT_EQ(0, handle.get_deletion_count());
    ASSERT_FALSE(handle.contains(1));
    ASSERT_FALSE(handle.contains_any_in_range(0, 100));
    ASSERT_EQ(OB_ITER_END, handle.open_iter());
    handle.reset();
    ASSERT_FALSE(handle.is_valid());
  }
}

TEST_F(TestDeletionBitmapProvider, cached_large_bitmap_keeps_sparse_and_64bit_ids)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(ObTabletID(800000004), info));
    int64_t ids[1001];
    for (int64_t i = 0; i < 1000; ++i) {
      ids[i] = i * 2 + 1;
    }
    ids[1000] = (int64_t(1) << 40) + 7;
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, ids, ARRAYSIZEOF(ids)));
    ObDeletionBitmapHandle handle;
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, handle));
    ASSERT_EQ(1001, handle.get_deletion_count());
    ASSERT_EQ(OB_SUCCESS, handle.open_iter());
    for (const auto expected : ids) {
      int64_t id = 0;
      ASSERT_EQ(OB_SUCCESS, handle.get_next(id));
      ASSERT_EQ(expected, id);
      ASSERT_TRUE(handle.contains(expected));
      ASSERT_FALSE(handle.contains(expected + 1));
    }
    int64_t id = 0;
    ASSERT_EQ(OB_ITER_END, handle.get_next(id));
  }
}

TEST_F(TestDeletionBitmapProvider, cache_handles_remain_independent_across_reset_and_erase)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(ObTabletID(800000005), info));
    const int64_t ids[] = {42};
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, ids, ARRAYSIZEOF(ids)));
    ObDeletionBitmapHandle first, second;
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, first));
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, second));
    ASSERT_EQ(OB_SUCCESS, first.open_iter());
    ASSERT_EQ(OB_SUCCESS, second.open_iter());
    first.reset();
    first.reset();
    ASSERT_FALSE(first.is_valid());
    ObDeletionBitmapCacheKey key(R.tenant_id_, info.tablet_id_, 100);
    ASSERT_EQ(OB_SUCCESS, OB_DELETION_BITMAP_CACHE.erase(key));
    int64_t id = 0;
    ASSERT_EQ(OB_SUCCESS, second.get_next(id));
    ASSERT_EQ(42, id);
    ASSERT_EQ(OB_ITER_END, second.get_next(id));
    ASSERT_TRUE(second.contains(42));
    ASSERT_EQ(OB_SUCCESS, second.rescan());
    ASSERT_EQ(OB_SUCCESS, second.advance_to(42, id));
    ASSERT_EQ(42, id);
    ASSERT_EQ(OB_ITER_END, second.get_next(id));
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, ids, ARRAYSIZEOF(ids)));
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, first));
    ASSERT_TRUE(first.contains(42));
  }
}

TEST_F(TestDeletionBitmapProvider, cache_key_isolates_snapshot_and_base_snapshot)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(ObTabletID(800000006), info));
    const int64_t full[] = {1, 2}, delta[] = {2}, newer[] = {3};
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, full, 2, 100, 0));
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, delta, 1, 100, 50));
    ASSERT_NO_FATAL_FAILURE(seed_bitmap(allocator, info, newer, 1, 101, 50));
    ObDeletionBitmapHandle full_handle, delta_handle, newer_handle;
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, full_handle, 100, 0));
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, delta_handle, 100, 50));
    ASSERT_EQ(OB_SUCCESS, get_bitmap(allocator, info, newer_handle, 101, 50));
    ASSERT_EQ(2, full_handle.get_deletion_count());
    ASSERT_TRUE(full_handle.contains(1));
    ASSERT_EQ(1, delta_handle.get_deletion_count());
    ASSERT_FALSE(delta_handle.contains(1));
    ASSERT_TRUE(delta_handle.contains(2));
    ASSERT_EQ(1, newer_handle.get_deletion_count());
    ASSERT_FALSE(newer_handle.contains(2));
    ASSERT_TRUE(newer_handle.contains(3));
  }
}

TEST_F(TestDeletionBitmapProvider, invalid_read_description_and_snapshot_are_rejected)
{
  int ret = OB_SUCCESS;
  MTL_SWITCH(R.tenant_id_) {
    ObArenaAllocator allocator("DelBmpTest");
    ObAsyncDeleteReadInfo info, missing;
    ASSERT_NO_FATAL_FAILURE(prepare_read_info(ObTabletID(800000007), info));
    ObDeletionBitmapHandle handle;
    ASSERT_EQ(OB_INVALID_ARGUMENT, get_bitmap(allocator, missing, handle));
    const int64_t bounds[][2] = {{0, 0}, {INT64_MAX, 0}, {100, -1}, {100, 101}};
    for (const auto &bound : bounds) {
      ObDeletionRowIter iter;
      ASSERT_EQ(OB_INVALID_ARGUMENT, iter.init(ObLSID(1001), bound[0], allocator, bound[1], info));
      ASSERT_FALSE(iter.is_inited_);
      ASSERT_EQ(OB_INVALID_ARGUMENT, get_bitmap(allocator, info, handle, bound[0], bound[1]));
      ASSERT_FALSE(handle.is_valid());
    }
    ASSERT_EQ(OB_INVALID_ARGUMENT, ObDeletionBitmapProvider::get_or_build_bitmap(
        ObLSID(), 100, allocator, handle, 0, info));
  }
}

TEST_F(TestDeletionBitmapProvider, end)
{
  SERVER_LOG(INFO, "all deletion bitmap tests done");
}

} // namespace unittest
} // namespace oceanbase

int main(int argc, char **argv)
{
  const char *bucket = std::getenv("OB_MITTEST_S3_BUCKET");
  const char *endpoint = std::getenv("OB_MITTEST_S3_ENDPOINT");
  const char *region = std::getenv("OB_MITTEST_S3_REGION");
  const bool local_endpoint = nullptr != endpoint && '\0' != endpoint[0];
  bucket = nullptr == bucket ? oceanbase::unittest::S3_BUCKET : bucket;
  endpoint = local_endpoint ? endpoint : oceanbase::unittest::S3_ENDPOINT;
  region = nullptr == region ? oceanbase::unittest::S3_REGION : region;
  // Match the local MinIO override used by the async compaction integration test.
  const char *access_id = local_endpoint ? "minioadmin" : oceanbase::unittest::S3_AK;
  const char *access_key = local_endpoint ? "minioadmin" : oceanbase::unittest::S3_SK;
  char storage_info[1000] = {};
  const int size = snprintf(storage_info, sizeof(storage_info),
      "%s/%lld?host=%s&access_id=%s&access_key=%s&s3_region=%s"
      "&max_iops=10000&max_bandwidth=200000000B&scope=region",
      bucket, static_cast<long long>(oceanbase::common::ObTimeUtility::current_time_ns()),
      endpoint, access_id, access_key, region);
  if (size < 0 || size >= static_cast<int>(sizeof(storage_info))) {
    return 1;
  }
  oceanbase::shared_storage_info = storage_info;
  oceanbase::unittest::init_log_and_gtest(argc, argv);
  OB_LOGGER.set_log_level("INFO");
  GCONF.ob_startup_mode.set_value("shared_storage");
  ::testing::InitGoogleTest(&argc, argv);
  const int ret = RUN_ALL_TESTS();
  fflush(nullptr);
  oceanbase::unittest::ObSimpleClusterTestBase::TearDownTestCase();
  std::_Exit(ret);
}
