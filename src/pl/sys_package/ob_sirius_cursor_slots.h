/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include "sql/engine/ob_exec_context.h"
#include "sql/engine/ob_physical_plan.h"
#include "sql/executor/ob_execute_result.h"

namespace oceanbase
{
namespace pl
{
// Locate the SPI row in the already projected root batch. Store only the
// selection position between calls. A fresh batch can reuse all payload bytes.
class ObSiriusCursorSlots
{
public:
  void begin(const sql::ObOperator *root)
  {
    // The operator only exposes mutable accessors for its current projection.
    root_ = const_cast<sql::ObOperator *>(root);
    next_ = 0;
  }

  bool owns(int64_t id, const common::ObString &locator, const common::ObString &slice)
  {
    using namespace sql;
    if (!root_ || slice.empty() || !slice.ptr()) { return false; }
    const ObOpSpec &spec = root_->get_spec();
    const ObBatchRows &batch = root_->get_brs();
    if (!spec.plan_ || !batch.skip_ || batch.size_ > spec.max_batch_size_
        || spec.output_.count() != 2) { return false; }
    const ObExpr *key = spec.output_.at(0);
    const ObExpr *expr = spec.output_.at(1);
    if (!key || !expr || !key->is_batch_result() || !expr->is_batch_result()
        || key->datum_meta_.type_ != common::ObIntType || expr->type_ != T_REF_COLUMN
        || expr->datum_meta_.type_ != common::ObCollectionSQLType) { return false; }
    ObEvalCtx &eval = root_->get_eval_ctx();
    const common::ObDatum *keys = key->locate_batch_datums(eval);
    const common::ObDatum *vectors = expr->locate_batch_datums(eval);
    // Skips, the prefetched first row and a capped suffix all use the real PK
    // and exact locator view to identify the current physical slot.
    int64_t idx = next_;
    while (idx < batch.size_ && (batch.skip_->at(idx) || keys[idx].is_null()
        || keys[idx].get_int() != id)) { ++idx; }
    if (idx >= batch.size_) { return false; }
    next_ = idx + 1;
    if (vectors[idx].is_null() || vectors[idx].ptr_ != locator.ptr()
        || vectors[idx].len_ != static_cast<uint32_t>(locator.length())) { return false; }
    const ObExprFrameInfo &frames = spec.plan_->get_expr_frame_info();
    const int64_t pos = static_cast<int64_t>(expr->frame_idx_) - frames.const_frame_.count()
        - frames.param_frame_.count() - frames.dynamic_frame_.count();
    if (pos < 0 || pos >= frames.datum_frame_.count() || expr->frame_idx_ >= eval.exec_ctx_.get_frame_cnt()
        || eval.frames_ != eval.exec_ctx_.get_frames()
        || &eval.get_expr_res_alloc() != &eval.exec_ctx_.get_eval_res_allocator()) { return false; }
    const ObFrameInfo &desc = frames.datum_frame_.at(pos);
    const char *frame = eval.frames_[expr->frame_idx_];
    if (!frame || desc.frame_idx_ != expr->frame_idx_) { return false; }

    const auto contains = [&slice](const char *base, uint64_t length) {
      const uintptr_t ptr = reinterpret_cast<uintptr_t>(slice.ptr());
      const uintptr_t begin = reinterpret_cast<uintptr_t>(base);
      const uint64_t bytes = static_cast<uint64_t>(slice.length());
      return base && ptr >= begin && bytes <= length && ptr - begin <= length - bytes;
    };
    if (!contains(locator.ptr(), locator.length())) { return false; }
    // alloc_frame() makes one cursor-owned allocation for each datum frame.
    if (contains(frame, desc.frame_size_)) {
      ++frame_rows_;
      return true;
    }
    // alloc_str_res_mem() extends a slot in the exec context's result arena.
    // Previous allocations also remain live until the exec context is destroyed.
    const uint64_t offset = expr->dyn_buf_header_offset_ + sizeof(ObDynReserveBuf) * idx;
    if (offset > desc.frame_size_ || sizeof(ObDynReserveBuf) > desc.frame_size_ - offset) { return false; }
    const ObDynReserveBuf *slot = reinterpret_cast<const ObDynReserveBuf *>(frame + offset);
    const bool owned = slot->magic_ == ObDynReserveBuf::MAGIC_NUM && contains(slot->mem_, slot->len_);
    dynamic_rows_ += owned;
    return owned;
  }

  int64_t frame_rows() const { return frame_rows_; }
  int64_t dynamic_rows() const { return dynamic_rows_; }
private:
  sql::ObOperator *root_ = nullptr;
  int64_t next_ = 0;
  int64_t frame_rows_ = 0;
  int64_t dynamic_rows_ = 0;
};
} // namespace pl
} // namespace oceanbase
