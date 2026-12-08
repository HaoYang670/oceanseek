/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#include <gtest/gtest.h>
#include "sql/engine/ob_exec_context.h"
#include "pl/sys_package/ob_sirius_cursor_slots.h"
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

TEST(BorrowedBatchRows, certify_only_current_datum_frame_or_dynamic_slot)
{
  struct Frame {
    ObDatum datums_[8];
    ObDatum keys_[8];
    int64_t ids_[8] = {};
    ObDynReserveBuf dynamic_[8] = {};
    char bytes_[8][16] = {};
  } frame;
  ObArenaAllocator alloc;
  ObExecContext ctx(alloc);
  char *frames[] = {reinterpret_cast<char *>(&frame)};
  ctx.set_frames(frames);
  ctx.set_frame_cnt(1);
  ObPhysicalPlan plan;
  auto &datum_frames = plan.get_expr_frame_info().datum_frame_;
  ASSERT_EQ(OB_SUCCESS, datum_frames.init(1));
  ASSERT_EQ(OB_SUCCESS, datum_frames.push_back(ObFrameInfo(1, 0, sizeof(frame), 0, 0, false)));
  ObOpSpec spec(alloc, PHY_TABLE_SCAN);
  spec.plan_ = &plan;
  spec.max_batch_size_ = 8;
  ObExpr vec;
  vec.type_ = T_REF_COLUMN;
  vec.frame_idx_ = 0;
  vec.datum_off_ = offsetof(Frame, datums_);
  vec.dyn_buf_header_offset_ = offsetof(Frame, dynamic_);
  vec.res_buf_off_ = offsetof(Frame, bytes_);
  vec.res_buf_len_ = sizeof(frame.bytes_[0]);
  vec.batch_result_ = true;
  vec.batch_idx_mask_ = UINT64_MAX;
  vec.datum_meta_.type_ = ObCollectionSQLType;
  vec.obj_meta_.set_collection(1);
  vec.obj_datum_map_ = OBJ_DATUM_STRING;
  ObExpr key;
  key.frame_idx_ = 0;
  key.datum_off_ = offsetof(Frame, keys_);
  key.batch_result_ = true;
  key.datum_meta_.type_ = ObIntType;
  key.obj_meta_.set_int();
  key.obj_datum_map_ = OBJ_DATUM_8BYTE_DATA;
  for (int i = 0; i < 8; ++i) {
    frame.ids_[i] = i;
    frame.keys_[i].set_string(reinterpret_cast<char *>(&frame.ids_[i]), sizeof(int64_t));
  }
  ASSERT_EQ(OB_SUCCESS, spec.output_.init(2));
  ASSERT_EQ(OB_SUCCESS, spec.output_.push_back(&key));
  ASSERT_EQ(OB_SUCCESS, spec.output_.push_back(&vec));
  ReusingBatchOperator root(ctx, spec, frame.datums_);
  pl::ObSiriusCursorSlots slots;
  auto owned = [&](int64_t id, const ObString &slice) {
    slots.begin(&root);
    return slots.owns(id, frame.datums_[id].get_string(), slice);
  };
  ObExecuteResult result;
  result.set_static_engine_root(&root);
  const ObNewRow *row = nullptr;
  ASSERT_EQ(OB_SUCCESS, result.get_next_row(ctx, row)); // slot 1, slot 0 is filtered
  EXPECT_FALSE(owned(1, row->cells_[1].get_string())); // operator scratch
  frame.datums_[0].set_string(frame.bytes_[0], 16);
  EXPECT_FALSE(owned(0, ObString(16, frame.bytes_[0]))); // filtered
  frame.datums_[1].set_string(frame.bytes_[1], 16);
  EXPECT_TRUE(owned(1, ObString(15, frame.bytes_[1] + 1)));
  char *slot = vec.get_str_res_mem(root.get_eval_ctx(), 64, 1);
  ASSERT_NE(nullptr, slot);
  frame.datums_[1].set_string(slot, 64);
  EXPECT_TRUE(owned(1, ObString(63, slot + 1)));
  EXPECT_FALSE(owned(1, ObString(64, slot + 1)));
  frame.datums_[1].set_string(slot, 65);
  EXPECT_FALSE(owned(1, ObString(64, slot + 1))); // outside allocation
  ASSERT_EQ(OB_SUCCESS, result.get_next_row(ctx, row)); // slot 3, slot 2 is filtered
  EXPECT_EQ(1, slots.frame_rows());
  EXPECT_EQ(1, slots.dynamic_rows());
  frame.datums_[3].set_string(slot, 64); // aliases a different slot
  EXPECT_FALSE(owned(3, ObString(64, slot)));
}
} // namespace sql
} // namespace oceanbase

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
