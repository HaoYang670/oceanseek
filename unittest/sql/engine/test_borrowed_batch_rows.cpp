/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#include <gtest/gtest.h>
#include "sql/engine/ob_exec_context.h"
#include "sql/executor/ob_execute_result.h"

namespace oceanbase
{
namespace sql
{
using namespace common;

// Reuse the same eight bytes for every operator batch so crossing a fetch
// boundary before consuming the pointers immediately corrupts the result.
class ReusingBatchOperator : public ObOperator
{
public:
  ReusingBatchOperator(ObExecContext &ctx, const ObOpSpec &spec, ObDatum *datums)
      : ObOperator(ctx, spec, nullptr), datums_(datums) {}

  int get_next_batch(int64_t, const ObBatchRows *&batch) override
  {
    ++fetches_;
    ObBatchRows &rows = get_brs();
    rows.skip_ = reinterpret_cast<ObBitVector *>(&skip_bits_);
    skip_bits_ = 0;
    rows.size_ = fetches_ == 1 ? 8 : fetches_ == 2 ? 3 : 0;
    rows.end_ = rows.size_ == 0;
    if (fetches_ == 1) {
      for (auto i : {0, 2, 5, 7}) { rows.set_skip(i); }
    } else if (fetches_ == 2) {
      rows.set_skip(1);
    }
    for (int i = 0; i < 8; ++i) {
      payload_[i] = static_cast<char>(10 * fetches_ + i);
      datums_[i].set_string(&payload_[i], 1);
    }
    batch = &rows;
    return OB_SUCCESS;
  }
  int inner_get_next_row() override { return OB_NOT_SUPPORTED; }
  void destroy() override { ObOperator::destroy(); }

  int fetches_ = 0;
private:
  ObDatum *datums_;
  uint64_t skip_bits_ = 0;
  char payload_[8] = {};
};

TEST(BorrowedBatchRows, prefetched_row_skip_bitmap_and_short_tail)
{
  ObArenaAllocator alloc;
  ObExecContext ctx(alloc);
  ObDatum datums[8];
  char *frames[] = {reinterpret_cast<char *>(datums)};
  ctx.set_frames(frames);
  ObOpSpec spec(alloc, PHY_TABLE_SCAN);
  spec.max_batch_size_ = 8;
  ObExpr vec;
  vec.frame_idx_ = 0;
  vec.datum_off_ = 0;
  vec.batch_result_ = true;
  vec.obj_meta_.set_collection(1);
  vec.obj_datum_map_ = OBJ_DATUM_STRING;
  ASSERT_EQ(OB_SUCCESS, spec.output_.init(1));
  ASSERT_EQ(OB_SUCCESS, spec.output_.push_back(&vec));
  ReusingBatchOperator root(ctx, spec, datums);
  ObExecuteResult result;
  result.set_static_engine_root(&root);
  EXPECT_EQ(0, result.rows_in_current_batch(3));
  const ObNewRow *row = nullptr;
  // ObInnerSQLResult::open prefetches this row before the consumer starts.
  ASSERT_EQ(OB_SUCCESS, result.get_next_row(ctx, row));
  const int expected[] = {11, 13, 14, 16, 20, 22};
  int consumed = 0;
  for (const int64_t wanted : {3, 1, 2}) {
    if (consumed > 0) { ASSERT_EQ(OB_SUCCESS, result.get_next_row(ctx, row)); }
    const int generation = root.fetches_;
    const int64_t count = result.rows_in_current_batch(3);
    ASSERT_EQ(wanted, count);
    const char *borrowed[3] = {};
    for (int64_t i = 0; i < count; ++i) {
      if (i > 0) { ASSERT_EQ(OB_SUCCESS, result.get_next_row(ctx, row)); }
      borrowed[i] = row->cells_[0].get_string().ptr();
    }
    EXPECT_EQ(generation, root.fetches_);
    for (int64_t i = 0; i < count; ++i) { EXPECT_EQ(expected[consumed++], *borrowed[i]); }
  }
  EXPECT_EQ(2, root.fetches_);
  EXPECT_EQ(OB_ITER_END, result.get_next_row(ctx, row));
  EXPECT_EQ(0, result.rows_in_current_batch(3));
}
} // namespace sql
} // namespace oceanbase

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
