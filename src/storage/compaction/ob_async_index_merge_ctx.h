/**
 * Copyright (c) 2026 OceanBase
 * 本文件包含机密及专有信息，未经授权不得使用或披露。
 */

#ifndef OCEANBASE_STORAGE_COMPACTION_OB_ASYNC_INDEX_MERGE_CTX_H_
#define OCEANBASE_STORAGE_COMPACTION_OB_ASYNC_INDEX_MERGE_CTX_H_

#include "storage/blocksstable/async_index/ob_inv_idx_row_desc.h"
#include "storage/compaction/ob_basic_tablet_merge_ctx.h"
#include "storage/async_index/ob_deletion_bitmap_provider.h"
#include "storage/async_index/ob_async_index_compaction_info.h"

namespace oceanbase
{
namespace compaction
{

// =============================================================================
// ObAsyncIndexMergeCtx — common merge context for async indexes
//
// Inherits ObBasicTabletMergeCtx so it IS the merge context (tablet handle /
// ls handle / arena / static_param_ all live in the base), and can be passed
// directly into ObTabletCreateSSTableParam::init_for_merge without a borrowed
// pointer hop. The DAG is selected using the generic async-index flag before
// the storage schema is loaded. prepare_schema() confirms the concrete index
// type and only then marks the current inverted-index implementation.
//
// The base declares several pure virtuals geared to the row-store merge_info
// lifecycle. The current inverted merge produces its sstable through
// ObPartitionInvSSTableMerger instead, so those paths are not driven through
// this ctx yet — they are stubbed to OB_NOT_SUPPORTED until the inverted merge
// scheduling lands.
// =============================================================================
struct ObAsyncIndexMergeCtx : public ObBasicTabletMergeCtx
{
  ObAsyncIndexMergeCtx(
      ObTabletMergeDagParam &param,
      common::ObArenaAllocator &allocator)
    : ObBasicTabletMergeCtx(param, allocator)
  {}
  virtual ~ObAsyncIndexMergeCtx() { reset(); }
  void reset();

  // --- merge lifecycle implementations ---
  virtual int init_tablet_merge_info() override;
  using ObBasicTabletMergeCtx::get_merge_tables;
  virtual int prepare_index_tree() override;
  virtual int create_sstable(const blocksstable::ObSSTable *&new_sstable) override;
  virtual int collect_running_info() override;
  virtual ObSSTableMergeHistory &get_merge_history() override { return merge_info_.get_merge_history(); }
  ObTabletMergeInfo &get_merge_info() { return merge_info_; }

  // --- async index lifecycle overrides ---
  virtual int build_ctx(bool &finish_flag) override;
  virtual int check_merge_ctx_valid() override;
  virtual int update_tablet_after_merge() override;
  virtual int prepare_schema() override;
  virtual int cal_merge_param() override;

  // --- async index specific methods ---
  // Resolve delete-log tablet and build deletion bitmap + row iter
  int prepare_deletion_bitmap();
  // prepare compaction filter for async index merge
  virtual int prepare_compaction_filter() override;
  // Load the row description resolved and persisted with this Medium plan.
  int prepare_inv_row_desc();
  // Collect inc major input tx info into uncommit_tx_info_ for integrate.
  int init_inc_major_uncommit_tx_info();

private:
  int load_async_index_compaction_info(const ObMediumCompactionInfo &medium_info);
  static int check_deletion_bitmap_ready(
      storage::ObLS &ls,
      const common::ObTabletID &delete_index_tablet_id,
      const int64_t async_snapshot);

public:
  storage::ObAsyncIndexCompactionInfo async_index_compaction_info_;
  // Output inv SSTable produced after merge completes (set during close phase)
  storage::ObTableHandleV2 merged_table_handle_;

  ObTabletMergeInfo merge_info_;

  // Deletion bitmap handle, lifetime covers all merge tasks within this DAG.
  // Built once in the prepare task (single-threaded) and shared by all parallel
  // merge tasks afterwards, so consumers must stay on the const read-only
  // interface (contains / contains_any_in_range). Advancing its internal
  // iterator (open_iter / rescan / advance_to / get_next) mutates shared state
  // and is not thread safe here.
  storage::ObDeletionBitmapHandle deletion_bitmap_handle_;

  blocksstable::ObInvIdxRowDesc inv_idx_row_desc_;

  INHERIT_TO_STRING_KV("ObBasicTabletMergeCtx", ObBasicTabletMergeCtx,
      K_(async_index_compaction_info), K_(inv_idx_row_desc));
};

} // namespace compaction
} // namespace oceanbase

#endif // OCEANBASE_STORAGE_COMPACTION_OB_ASYNC_INDEX_MERGE_CTX_H_
