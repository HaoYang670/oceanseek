/**
 * Copyright (c) 2026 OceanBase
 * 本文件包含机密及专有信息，未经授权不得使用或披露。
 */

#define USING_LOG_PREFIX STORAGE_COMPACTION
#include "storage/compaction/ob_async_index_merge_ctx.h"
#include "storage/ls/ob_ls.h"
#include "storage/ob_storage_schema_util.h"
#include "storage/compaction_v2/ob_ss_compact_helper.h"
#include "storage/tablet/ob_tablet_medium_info_reader.h"

namespace oceanbase
{
namespace compaction
{
using namespace share::schema;
using namespace blocksstable;

void ObAsyncIndexMergeCtx::reset()
{
  deletion_bitmap_handle_.reset();
  async_index_compaction_info_.reset();
  merged_table_handle_.reset();
  merge_info_.destroy();
}

int ObAsyncIndexMergeCtx::build_ctx(bool &finish_flag)
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(ObBasicTabletMergeCtx::build_ctx(finish_flag))) {
    LOG_WARN("failed to build basic merge ctx", KR(ret), KPC(this));
    CTX_SET_DIAGNOSE_LOCATION(*this);
  } else if (!finish_flag && is_inv_index_merge()
      && OB_FAIL(prepare_inv_row_desc())) {
    LOG_WARN("failed to prepare inv row desc", KR(ret), KPC(this));
    CTX_SET_DIAGNOSE_LOCATION(*this);
  }
  return ret;
}

int ObAsyncIndexMergeCtx::prepare_compaction_filter()
{
  return prepare_deletion_bitmap();
}

int ObAsyncIndexMergeCtx::check_merge_ctx_valid()
{
  // Verify all input tables match the concrete async index schema. If tables_handle_ is empty,
  // return OB_NO_NEED_MERGE so DAG finishes without creating merge tasks.
  int ret = OB_SUCCESS;
  if (!tablet_handle_.is_valid()) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("tablet handle is invalid", K(ret), K_(tablet_handle));
  } else if (static_param_.tables_handle_.empty()) {
    ret = OB_NO_NEED_MERGE;
    LOG_INFO("no async index sstables to merge", K(ret));
  } else {
    const bool is_ivf_index = static_param_.schema_->is_async_ivf_index();
    for (int64_t i = 0; OB_SUCC(ret) && i < static_param_.tables_handle_.get_count(); ++i) {
      const storage::ObITable *table = static_param_.tables_handle_.get_table(i);
      if (OB_ISNULL(table)
          || (is_ivf_index && !table->is_ivf_sstable())
          || (!is_ivf_index && !table->is_inv_sstable())) {
        ret = OB_INVALID_ARGUMENT;
        LOG_WARN("unexpected input table for async index merge", K(ret), K(i), KPC(table));
      }
    }
  }
  return ret;
}

int ObAsyncIndexMergeCtx::init_tablet_merge_info()
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(init_sstable_merge_history())) {
    LOG_WARN("failed to init merge history", KR(ret));
  } else if (OB_FAIL(merge_info_.init(static_history_))) {
    LOG_WARN("failed to init merge info", KR(ret));
  }
  return ret;
}

int ObAsyncIndexMergeCtx::prepare_schema()
{
  int ret = OB_SUCCESS;
  ObArenaAllocator allocator("GetMediumInfo", OB_MALLOC_NORMAL_BLOCK_SIZE, MTL_ID());
  ObMediumCompactionInfo *medium_info = nullptr;
  // MEDIUM and INC_MAJOR both use the persisted physical schema and execution
  // description. A missing description is an invalid plan, not a Schema fallback.
  if (!is_major_merge_type(get_merge_type()) && !is_inc_major_merge(get_merge_type())) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("unexpected merge type for async index execution", KR(ret), KPC(this));
  } else if (OB_FAIL(ObTabletMediumInfoReader::get_medium_info_with_merge_version(
      get_merge_version(), *get_tablet(), allocator, medium_info))) {
    LOG_WARN("failed to get async index medium info", KR(ret), KPC(this));
  } else if (is_major_merge_type(get_merge_type())) {
    if (OB_FAIL(prepare_from_medium_compaction_info(medium_info))) {
      LOG_WARN("failed to restore async index compaction parameters", KR(ret), KPC(medium_info), KPC(this));
    }
  } else {
    ObStorageSchema *storage_schema = nullptr;
    if (!medium_info->is_inc_major_compaction()
        || medium_info->merge_base_version_ != get_merge_base_version()) {
      ret = OB_STATE_NOT_MATCH;
      LOG_WARN("incremental merge does not match persisted plan", KR(ret), KPC(medium_info), KPC(this));
    } else if (OB_FAIL(ObStorageSchemaUtil::alloc_storage_schema(mem_ctx_.get_allocator(), storage_schema))) {
      LOG_WARN("failed to allocate incremental merge schema", KR(ret));
    } else if (OB_FAIL(storage_schema->init(mem_ctx_.get_allocator(), medium_info->storage_schema_))) {
      LOG_WARN("failed to restore incremental merge schema", KR(ret), KPC(medium_info));
      ObStorageSchemaUtil::free_storage_schema(mem_ctx_.get_allocator(), storage_schema);
    } else {
      static_param_.schema_ = storage_schema;
      static_param_.data_version_ = medium_info->data_version_;
      static_param_.encoding_granularity_ = medium_info->encoding_granularity_;
      static_param_.merge_reason_ =
          static_cast<ObAdaptiveMergePolicy::AdaptiveMergeReason>(medium_info->medium_merge_reason_);
    }
  }
  if (OB_SUCC(ret) && OB_FAIL(load_async_index_compaction_info(*medium_info))) {
    LOG_WARN("failed to load async index execution info", KR(ret), KPC(medium_info));
  }
  ObTabletObjLoadHelper::free(allocator, medium_info);
  if (OB_SUCC(ret)) {
    static_param_.is_inv_index_ = async_index_compaction_info_.has_inverted_info();
    static_param_.is_ivf_index_ = async_index_compaction_info_.has_ivf_info();
  }
  return ret;
}

int ObAsyncIndexMergeCtx::load_async_index_compaction_info(const ObMediumCompactionInfo &medium_info)
{
  int ret = OB_SUCCESS;
  if (!medium_info.contain_async_index_compaction_info_) {
    ret = OB_INVALID_DATA;
    LOG_WARN("async index medium has no execution description", KR(ret), K(medium_info));
  } else if (OB_ISNULL(get_schema())) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("async index storage schema is null", KR(ret), K(medium_info), KPC(this));
  } else if (OB_FAIL(medium_info.async_index_compaction_info_.validate(*get_schema()))) {
    LOG_WARN("async execution descriptor does not match storage layout", KR(ret), K(medium_info));
  } else if (OB_FAIL(async_index_compaction_info_.assign(
      medium_info.async_index_compaction_info_))) {
    LOG_WARN("failed to copy async execution descriptor", KR(ret));
  }
  return ret;
}

int ObAsyncIndexMergeCtx::check_deletion_bitmap_ready(
    storage::ObLS &ls,
    const common::ObTabletID &delete_index_tablet_id,
    const int64_t async_snapshot)
{
  int ret = OB_SUCCESS;
  int64_t query_published_version = 0;
  storage::ObTabletHandle tablet_handle;

  if (OB_UNLIKELY(!delete_index_tablet_id.is_valid()
      || async_snapshot <= 0)) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid deletion bitmap snapshot arguments", KR(ret),
        K(delete_index_tablet_id), K(async_snapshot));
  } else if (OB_FAIL(share::SSCompactHelper::ensure_async_index_tablet_ready(
      ls, delete_index_tablet_id))) {
    LOG_WARN("failed to ensure deletion tablet readiness", KR(ret), K(delete_index_tablet_id));
  } else if (OB_FAIL(ls.get_tablet(delete_index_tablet_id, tablet_handle,
      0 /*timeout*/, ObMDSGetTabletMode::READ_ALL_COMMITED))) {
    LOG_WARN("failed to get deletion tablet", KR(ret), K(delete_index_tablet_id));
  } else if (OB_ISNULL(tablet_handle.get_obj())) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("deletion tablet is null", KR(ret), K(delete_index_tablet_id));
  } else if (OB_UNLIKELY(!tablet_handle.get_obj()->is_async_delete_index())) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("tablet is not async deletion index", KR(ret), K(delete_index_tablet_id));
  } else if (OB_FAIL(tablet_handle.get_obj()->get_latest_async_index_published_version(
      query_published_version))) {
    LOG_WARN("failed to get committed deletion published version", KR(ret),
        K(delete_index_tablet_id), K(async_snapshot));
  } else if (query_published_version < async_snapshot) {
    ret = OB_NEED_RETRY;
    LOG_INFO("deletion tablet has not reached the async index merge snapshot",
        KR(ret), K(delete_index_tablet_id), K(async_snapshot),
        K(query_published_version));
  } else {
    LOG_INFO("deletion bitmap input is ready", K(delete_index_tablet_id),
        K(async_snapshot), K(query_published_version));
  }
  return ret;
}

int ObAsyncIndexMergeCtx::prepare_deletion_bitmap()
{
  int ret = OB_SUCCESS;
  const storage::ObAsyncDeleteReadInfo &read_info = async_index_compaction_info_.deletion_info_;
  const common::ObTabletID &delete_index_tablet_id = read_info.tablet_id_;
  deletion_bitmap_handle_.reset();
  if (! is_major_merge_type(get_merge_type())) {
    LOG_INFO("skip prepare deletion bitmap for non-major merge", K(get_merge_type()));
  } else if (!async_index_compaction_info_.has_deletion_info() || !read_info.is_valid()) {
    ret = OB_INVALID_DATA;
    LOG_WARN("async index plan has no valid deletion description", K(ret), K(read_info));
  } else {
    const int64_t async_snapshot = get_snapshot();
    // The input Major already applied deletions through this fixed snapshot.
    // Exclude those rows even before deletion GC, so retries make the same
    // macro/logical block reuse decisions after they are physically removed.
    const int64_t base_snapshot = get_read_base_version();
    if (OB_UNLIKELY(async_snapshot <= 0 || base_snapshot < 0 || base_snapshot > async_snapshot)) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("invalid logical snapshot for deletion bitmap", K(ret),
          K(async_snapshot), K(base_snapshot));
    } else if (OB_ISNULL(get_ls())) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("ls is null when preparing deletion bitmap", K(ret), K(get_ls_id()));
    } else if (OB_FAIL(check_deletion_bitmap_ready(
        *get_ls(), delete_index_tablet_id, async_snapshot))) {
      if (OB_NEED_RETRY == ret) {
        LOG_INFO("deletion bitmap input is not ready, retry async index merge later",
            K(ret), K(delete_index_tablet_id), K(async_snapshot));
      } else {
        LOG_WARN("failed to check deletion bitmap input", K(ret),
            K(delete_index_tablet_id), K(async_snapshot));
      }
    } else if (OB_FAIL(ObDeletionBitmapProvider::get_or_build_bitmap(
        get_ls_id(), async_snapshot,
        mem_ctx_.get_allocator(), deletion_bitmap_handle_, base_snapshot,
        read_info))) {
      LOG_WARN("failed to get or build deletion bitmap", K(ret), K(delete_index_tablet_id),
          K(async_snapshot), K(base_snapshot));
    } else {
      LOG_INFO("success to prepare deletion bitmap", K(ret), K(delete_index_tablet_id),
          K(async_snapshot), K(base_snapshot),
          "deletion_count", deletion_bitmap_handle_.get_deletion_count());
    }
  }
  return ret;
}

int ObAsyncIndexMergeCtx::prepare_index_tree()
{
  return ObBasicTabletMergeCtx::build_index_tree(
      merge_info_, &get_tablet()->get_rowkey_read_info());
}

int ObAsyncIndexMergeCtx::create_sstable(const ObSSTable *&new_sstable)
{
  new_sstable = nullptr;
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(merged_table_handle_.is_valid())) {
    ret = OB_ERR_UNEXPECTED;
    LOG_ERROR("merged table handle is unexpected valid before create", KR(ret), K(merged_table_handle_));
  } else {
    LOG_INFO("create new merged sstable", "dag_param", get_dag_param(),
             "snapshot_version", get_snapshot(), "scn_range", static_param_.scn_range_);
    mem_ctx_.mem_click();
    bool skip_to_create_empty_cg = false;
    if (OB_FAIL(merge_info_.create_sstable(*this, merged_table_handle_, skip_to_create_empty_cg))) {
      LOG_WARN("fail to create sstable", KR(ret));
    } else if (OB_FAIL(merged_table_handle_.get_sstable(new_sstable))) {
      LOG_WARN("fail to get sstable", KR(ret), K_(merged_table_handle));
    } else {
      LOG_INFO("success to create sstable", K(ret), KPC(new_sstable), K(new_sstable->get_row_count()));
      time_guard_click(ObStorageCompactionTimeGuard::CREATE_SSTABLE);
      mem_ctx_.mem_click();
    }
  }
  return ret;
}

int ObAsyncIndexMergeCtx::collect_running_info()
{
  int ret = OB_SUCCESS;
  time_guard_click(ObStorageCompactionTimeGuard::DAG_FINISH);
  const ObSSTable *new_table = nullptr;
  if (OB_FAIL(merged_table_handle_.get_sstable(new_table))) {
    LOG_WARN("failed to get sstable", KR(ret), "merged_table_handle", merged_table_handle_);
  } else if (nullptr != merge_dag_) {
    add_sstable_merge_info(merge_info_.get_merge_history(), merge_dag_->get_dag_id(),
                           merge_dag_->hash(), info_collector_.time_guard_, new_table,
                           &static_param_.snapshot_info_);
  }
  return ret;
}

// Publish still goes through ObBasicTabletMergeCtx: create sstable + update tablet
// table store. This override only fills the diagnostic gap that row-store merge
// already has in ObTabletMergeFinishTask ("sstable merge finish" + merge_info +
// sstable). Async index finish task logs KPC(ctx), but ObAsyncIndexMergeCtx::
// to_string does not print merged_table_handle_ or merge_block_info, so reuse /
// publish results would be invisible.
// After the base call succeeds the tablet is already published. get_sstable()
// here is logging-only, so it must use tmp_ret: a fail-ed get_sstable must not
// overwrite ret, or FinishTask would retry an already-updated tablet.
int ObAsyncIndexMergeCtx::update_tablet_after_merge()
{
  int ret = OB_SUCCESS;
  if (OB_FAIL(ObBasicTabletMergeCtx::update_tablet_after_merge())) {
    LOG_WARN("failed to publish async index merged sstable",
        K(ret), "dag_param", get_dag_param(), K_(merged_table_handle));
  } else {
    const ObSSTable *merged_sstable = nullptr;
    int tmp_ret = OB_SUCCESS;
    if (OB_SUCCESS != (tmp_ret = merged_table_handle_.get_sstable(merged_sstable))) {
      LOG_WARN("failed to get published async index sstable",
          K(tmp_ret), "dag_param", get_dag_param(), K_(merged_table_handle));
    } else {
      LOG_INFO("finish to publish async index merged sstable",
          "dag_param", get_dag_param(), KPC(merged_sstable),
          "merge_block_info", merge_info_.get_merge_history().block_info_);
    }
  }
  return ret;
}

int ObAsyncIndexMergeCtx::prepare_inv_row_desc()
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(!async_index_compaction_info_.inverted_row_desc_.is_valid())) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("async plan has no inverted row description", KR(ret), KPC(this));
  } else {
    // Use the row descriptor persisted with this Medium's physical schema.
    inv_idx_row_desc_ = async_index_compaction_info_.inverted_row_desc_;
  }
  return ret;
}

int ObAsyncIndexMergeCtx::init_inc_major_uncommit_tx_info()
{
  int ret = OB_SUCCESS;
  int concurrent_cnt = get_concurrent_cnt();
  void *uncommit_tx_info_buf = nullptr;
  if (is_major_merge_type(get_merge_type())) {
    LOG_INFO("skip init inc major uncommit tx info for medium major merge", K(get_merge_type()));
  } else if (! is_inc_major_merge(get_merge_type())) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("unexpected merge type for inc major uncommit tx info", K(ret), K(get_merge_type()));
  } else if (OB_ISNULL(uncommit_tx_info_buf = static_cast<void *>(mem_ctx_.get_allocator().alloc(concurrent_cnt * sizeof(ObMemUncommitTxInfo))))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
    LOG_WARN("Fail to allocate memory for uncommit txinfo", K(ret), K(concurrent_cnt));
  } else {
    uncommit_tx_info_ = new (uncommit_tx_info_buf) ObMemUncommitTxInfo[concurrent_cnt];
    const ObTablesHandleArray &tables_handle = get_tables_handle();
    ObUncommitTxDesc tx_desc(-1, 0);
    for (int64_t i = 0; OB_SUCC(ret) && i < tables_handle.get_count(); ++i) {
      const ObITable *table = tables_handle.get_table(i);
      const ObSSTable *sstable = nullptr;
      ObSSTableMetaHandle meta_handle;
      if (OB_ISNULL(table)
          || (!table->is_inc_inv_sstable() && !table->is_inc_ivf_sstable())) {
        ret = OB_INVALID_ARGUMENT;
        LOG_WARN("invalid input table for async index inc major merge", KR(ret), KPC(table));
      } else if (OB_FALSE_IT(sstable = static_cast<const ObSSTable *>(table))) {
      } else if (OB_FAIL(sstable->get_meta(meta_handle))) {
        LOG_WARN("failed to get sstable meta handle", KR(ret), KPC(sstable));
      } else if (OB_UNLIKELY(meta_handle.get_sstable_meta().get_uncommit_tx_info().get_info_count() <= 0)) {
        ret = OB_ERR_UNEXPECTED;
        LOG_WARN("get empty tx info for async index inc major input", KR(ret), KPC(sstable));
      } else {
        const ObUncommitTxDesc &cur_tx_desc = meta_handle.get_sstable_meta().get_uncommit_tx_info().tx_infos_[0];
        if (OB_UNLIKELY(! cur_tx_desc.is_valid())) {
          ret = OB_ERR_UNEXPECTED;
          LOG_WARN("invalid tx desc for async index inc major merge", KR(ret), K(i), K(cur_tx_desc), KPC(sstable));
        } else if (!tx_desc.is_valid() || tx_desc.commit_version_ < cur_tx_desc.commit_version_) {
          tx_desc = cur_tx_desc;
        }
      }
    }
    if (OB_FAIL(ret)) {
    } else if (OB_UNLIKELY(! tx_desc.is_valid())) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("invalid tx desc for async index inc major merge", KR(ret), K(tx_desc), K(tables_handle));
    } else {
      for (int64_t i = 0; OB_SUCC(ret) && i < concurrent_cnt; ++i) {
        uncommit_tx_info_[i].reuse();
        if (OB_FAIL(uncommit_tx_info_[i].push_back(tx_desc))) {
          LOG_WARN("failed to push back uncommit tx desc", KR(ret), K(tx_desc));
        } else {
          LOG_INFO("success to init inc major uncommit tx info", KR(ret), K(i), KPC(&uncommit_tx_info_[i]));
        }
      }
    }
  }
  return ret;
}

int ObAsyncIndexMergeCtx::cal_merge_param()
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(static_param_.tables_handle_.empty()
      || nullptr == static_param_.tables_handle_.get_table(0))) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("tables handle is invalid for async index merge", KR(ret), K(static_param_.tables_handle_));
  } else {
    static_param_.merge_level_ = MACRO_BLOCK_MERGE_LEVEL;
    if (OB_ISNULL(static_param_.schema_)) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("async index merge schema is null", KR(ret), KPC(this));
    } else {
      // PROGRESSIVE_MERGE_NUM is repurposed as a persistent reuse switch here,
      // not a step count: any positive value disables macro-block reuse until
      // the user sets it back to 0.
      const bool reuse_disabled_by_user = static_param_.schema_->get_progressive_merge_num() > 0;
      // ObStaticMergeParam::init_sstable_logic_seq() in ob_basic_tablet_merge_ctx.cpp
      // sets is_full_merge_ = true when INC_MAJOR wraps to generation 0.
      // Otherwise, INC_MAJOR uses max(input generation) + 1, which is at least 1.
       const bool inc_major_generation_wrap =
          is_inc_major_merge(get_merge_type()) && 0 == static_param_.sstable_logic_seq_;
      static_param_.is_full_merge_ = reuse_disabled_by_user || inc_major_generation_wrap;
    }
  }
  return ret;
}

} // namespace compaction
} // namespace oceanbase
