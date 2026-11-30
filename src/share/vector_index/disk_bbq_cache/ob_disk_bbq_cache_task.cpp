/**
 * Copyright (C) 2026 OceanBase
 * 本文件包含机密及专有信息，未经授权不得使用或披露。
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX SHARE

#include "share/vector_index/disk_bbq_cache/ob_disk_bbq_cache_task.h"
#include "lib/time/ob_time_utility.h"
#include "share/vector_index/ob_plugin_vector_index_service.h"
#include "share/vector_index/ob_vector_index_util.h"
#include "storage/access/ob_table_read_info.h"
#include "storage/blocksstable/vector_index/ob_ivf_sstable.h"
#include "storage/ob_storage_schema.h"
#include "storage/ls/ob_ls.h"
#include "storage/tablet/ob_tablet.h"

namespace oceanbase
{
namespace share
{

int ObDiskBBQCacheTaskUtil::check_sstable_exists(
    storage::ObLS &ls,
    const ObIvfCacheMgrKey &cache_key,
    bool &exists,
    storage::ObTabletHandle *out_tablet,
    storage::ObTableHandleV2 *out_table)
{
  int ret = OB_SUCCESS;
  storage::ObTabletHandle local_tablet;
  storage::ObTableHandleV2 local_table;
  auto &tablet_handle = out_tablet != nullptr ? *out_tablet : local_tablet;
  auto &table_handle = out_table != nullptr ? *out_table : local_table;
  exists = false;
  if (!cache_key.is_sstable_key()) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid DiskBBQ cache key", KR(ret), K(cache_key));
  } else if (OB_ISNULL(ls.get_tablet_svr())) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("DiskBBQ cache tablet service is null", KR(ret), K(cache_key));
  } else if (OB_FAIL(ls.get_tablet_svr()->get_tablet(
                 cache_key.get_tablet_id(), tablet_handle))) {
    if (OB_TABLET_NOT_EXIST == ret || OB_ENTRY_NOT_EXIST == ret) {
      ret = OB_SUCCESS;
    } else {
      LOG_WARN("failed to get DiskBBQ cache tablet", KR(ret), K(cache_key));
    }
  } else if (OB_ISNULL(tablet_handle.get_obj())) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("DiskBBQ cache tablet handle is null", KR(ret), K(cache_key));
  } else if (OB_FAIL(tablet_handle.get_obj()->get_table(
                 cache_key.get_sstable_key(), table_handle))) {
    if (OB_ENTRY_NOT_EXIST == ret || OB_TABLE_NOT_EXIST == ret) {
      ret = OB_SUCCESS;
    } else {
      LOG_WARN("failed to get cached DiskBBQ SSTable", KR(ret), K(cache_key));
    }
  } else {
    exists = true;
  }
  return ret;
}

int ObDiskBBQCacheAsyncTask::clean_invalid_caches_()
{
  int ret = OB_SUCCESS;
  ObSEArray<ObLSCacheMgrKeyPair, 64> cache_keys;
  ObLSID ls_id = ls_id_;
  storage::ObLS *ls = OB_ISNULL(ctx_) ? nullptr : ctx_->get_ls();
  if (OB_ISNULL(vec_idx_mgr_) || OB_ISNULL(ls) || OB_ISNULL(ctx_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("invalid DiskBBQ cache clean task state",
             KR(ret), KP_(vec_idx_mgr), KP(ls), KP_(ctx));
  } else if (OB_FAIL(vec_idx_mgr_->get_cache_keys(ls_id, cache_keys))) {
    LOG_WARN("failed to snapshot DiskBBQ cache keys", KR(ret), K(ls_id));
  }

  for (int64_t i = 0; OB_SUCC(ret) && i < cache_keys.count(); ++i) {
    const ObIvfCacheMgrKey &cache_key = cache_keys.at(i).key_;
    if (!cache_key.is_sstable_key()
        || cache_key.get_tablet_id() != ctx_->task_status_.tablet_id_) {
      continue;
    }
    bool exists = false;
    bool is_cancel = false;
    if (OB_FAIL(ObVecIndexAsyncTaskUtil::check_task_is_cancel(ctx_, is_cancel))) {
      LOG_WARN("failed to check DiskBBQ cache clean task cancellation", KR(ret));
    } else if (is_cancel) {
      ret = OB_CANCELED;
    } else if (OB_FAIL(ObDiskBBQCacheTaskUtil::check_sstable_exists(
            *ls, cache_key, exists))) {
      LOG_WARN("failed to validate DiskBBQ cache", KR(ret), K(cache_key));
    } else if (!exists) {
      ObIvfCacheMgrGuard cache_mgr_guard;
      ObIvfCacheMgr *cache_mgr = nullptr;
      ObIvfSSTableCentCache *cache = nullptr;
      const int tmp_ret = vec_idx_mgr_->get_ivf_cache_mgr_guard(
          cache_key, cache_mgr_guard);
      if (OB_HASH_NOT_EXIST == tmp_ret || OB_ENTRY_NOT_EXIST == tmp_ret) {
      } else if (OB_SUCCESS != tmp_ret) {
        ret = tmp_ret;
        LOG_WARN("failed to acquire invalid DiskBBQ cache manager",
                 KR(ret), K(cache_key));
      } else if (OB_ISNULL(cache_mgr = cache_mgr_guard.get_ivf_cache_mgr())) {
        ret = OB_ERR_UNEXPECTED;
        LOG_WARN("invalid null DiskBBQ cache manager", KR(ret), K(cache_key));
      } else {
        const int cache_ret = cache_mgr->get_cache_node<ObIvfSSTableCentCache>(
            IVF_SSTABLE_CENTROID_CACHE, cache);
        if (OB_SUCCESS != cache_ret && OB_HASH_NOT_EXIST != cache_ret
            && OB_ENTRY_NOT_EXIST != cache_ret) {
          ret = cache_ret;
          LOG_WARN("failed to inspect invalid DiskBBQ cache",
                   KR(ret), K(cache_key));
        }
      }
      if (OB_SUCC(ret) && OB_NOT_NULL(cache_mgr)) {
        bool erased = false;
        uint64_t registered_hold = 0;
        const int64_t last_access_ts = OB_ISNULL(cache)
            ? 0 : cache->get_last_access_ts();
        if (OB_FAIL(vec_idx_mgr_->try_erase_sstable_cache_mgr(
                cache_key, cache_mgr, cache, last_access_ts,
                false /* failed_build */, erased, registered_hold))) {
          LOG_WARN("failed to erase invalid DiskBBQ cache", KR(ret), K(cache_key));
        } else if (!erased) {
          LOG_DEBUG("invalid DiskBBQ cache is still referenced", K(cache_key));
        }
      }
    }
  }
  return ret;
}

int ObDiskBBQCacheAsyncTask::build_hgraph_from_storage_(
    const storage::ObTablet &tablet, blocksstable::ObIvfSSTable &table,
    uint64_t table_id, ObIvfSSTableCentCache &cache, const ObVectorIndexParam &param)
{
  int ret = OB_SUCCESS;
  ObArenaAllocator arena(ObMemAttr(MTL_ID(), "DiskBBQAsyncHG", ObCtxIds::VECTOR_CTX_ID));
  storage::ObStorageSchema *storage_schema = nullptr;
  ObSEArray<schema::ObColDesc, 8> columns;
  storage::ObRowkeyReadInfo read_info;
  int64_t stored_cols = 0;
  if (OB_FAIL(tablet.load_storage_schema(arena, storage_schema))) {
    LOG_WARN("failed to load storage schema for DiskBBQ HGraph", K(ret), K(table.get_key()));
  } else if (OB_ISNULL(storage_schema)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("missing storage schema for DiskBBQ HGraph", K(ret), K(table.get_key()));
  } else if (OB_FAIL(storage_schema->get_store_column_count(stored_cols, true /* full_col */))) {
    LOG_WARN("failed to count stored columns for DiskBBQ HGraph", K(ret), K(table.get_key()));
  } else if (OB_FAIL(storage_schema->get_multi_version_column_descs(columns))) {
    LOG_WARN("failed to get multiversion columns for DiskBBQ HGraph", K(ret), K(table.get_key()));
  } else if (OB_FAIL(read_info.init(arena, stored_cols, storage_schema->get_rowkey_column_num(),
      storage_schema->is_oracle_mode(), columns))) {
    LOG_WARN("failed to initialize SSTable read info for DiskBBQ HGraph",
             K(ret), K(table.get_key()), K(stored_cols), "column_count", columns.count());
  } else {
    ObIvfSSTableCentCache::StorageGraphSource source{table, read_info, ls_id_, table_id, ctx_};
    ret = cache.build_sstable_hgraph(param, &source);
  }
  if (storage_schema != nullptr) { storage_schema->~ObStorageSchema(); }
  return ret;
}

int ObDiskBBQCacheAsyncTask::build_one_hgraph_(
    ObIvfCacheMgr &cache_mgr,
    ObIvfSSTableCentCache &cache,
    const storage::ObTablet &tablet,
    blocksstable::ObIvfSSTable &table,
    bool from_storage,
    bool &built,
    bool &discard_cache)
{
  int ret = OB_SUCCESS;
  uint64_t storage_memory = 0;
  discard_cache = false;
  built = false;
  ObPluginVectorIndexService *service = MTL(ObPluginVectorIndexService *);
  ObVectorIndexParam hgraph_param = cache_mgr.get_vec_param();
  const auto &meta = table.get_ivf_meta();
  hgraph_param.nlist_ = from_storage ? meta.root_centroid_count() : cache.get_count();
  hgraph_param.dim_ = from_storage ? meta.dim_ : cache.get_cent_vec_dim();
  hgraph_param.type_ = VIAT_HGRAPH;
  hgraph_param.lib_ = VIAL_VSAG;
  hgraph_param.m_ = 16;
  hgraph_param.ef_construction_ = 200;
  hgraph_param.ef_search_ = 64;
  hgraph_param.extra_info_actual_size_ = 0;
  hgraph_param.refine_type_ = 0;
  hgraph_param.bq_bits_query_ = 32;
  hgraph_param.bq_use_fht_ = false;
  int64_t estimated = 0;
  if (OB_ISNULL(service) || OB_ISNULL(vec_idx_mgr_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("vector index service or manager is null for DiskBBQ HGraph build", KR(ret), KP(service), KP_(vec_idx_mgr));
  } else if (service->get_ivf_sstable_cache_controller().is_admission_closed()) {
    const auto &controller = service->get_ivf_sstable_cache_controller();
    discard_cache = from_storage && (!controller.is_cache_enabled() || 0 == controller.get_limit());
  } else if (from_storage && OB_FAIL(ObIvfSSTableCentCache::estimate_storage_hgraph_extra_memory(
                 meta, storage_memory))) {
  } else if (OB_FAIL(ObVectorIndexUtil::estimate_hgraph_memory_for_ivf_centers(
                 hgraph_param, estimated))) {
    LOG_WARN("failed to estimate DiskBBQ HGraph memory", KR(ret), K(hgraph_param));
  } else if (estimated <= 0) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("invalid DiskBBQ HGraph memory estimate", KR(ret), K(hgraph_param));
  } else {
    uint64_t reservation = static_cast<uint64_t>(estimated) + storage_memory;
    ObIvfSSTableCacheController &controller =
        service->get_ivf_sstable_cache_controller();
    if (!controller.try_reserve(reservation)) {
      discard_cache = from_storage && reservation > controller.get_limit();
      LOG_DEBUG("DiskBBQ HGraph build rejected by cache admission",
                K(hgraph_param), K(reservation), K(discard_cache), K(controller));
    } else {
      if (OB_FAIL(from_storage ? build_hgraph_from_storage_(tablet, table,
              static_cast<uint64_t>(cache_mgr.get_table_id()), cache, hgraph_param)
                              : cache.build_sstable_hgraph(hgraph_param))) {
        LOG_WARN("failed to build DiskBBQ centroid HGraph", KR(ret), K(hgraph_param));
      } else {
        // The dynamic threshold may have changed after task admission.
        built = cache.has_hgraph_index();
        discard_cache = from_storage && !built;
      }
      const uint64_t new_hold = cache.get_memory_hold();
      // The task guard keeps this cache alive even after map removal. Its graph
      // still consumes quota; a replacement cache has independent accounting.
      if (cache.update_registered_hold(new_hold, reservation)) {
        reservation = 0;
      } else {
        LOG_WARN_RET(OB_ERR_UNEXPECTED, "[DISK_BBQ] graph cache lost memory accounting",
            K(new_hold), K(reservation));
        if (OB_SUCC(ret)) { ret = OB_ERR_UNEXPECTED; }
      }
      if (OB_SUCC(ret) && built && from_storage) {
        built = false;
        CHECK_TASK_CANCELLED(ret, ctx_);
        if (OB_FAIL(ret)) {
        } else if (!cache.can_build_hgraph(meta.root_centroid_count())) {
          discard_cache = true;
        } else {
          if (OB_FAIL(service->try_publish_ivf_sstable_cache(ls_id_, cache_mgr.get_cache_mgr_key(),
                  &cache_mgr, &cache, new_hold, built))) {
            LOG_WARN("failed to publish storage-built DiskBBQ HGraph",
                     K(ret), K_(ls_id), K(cache_mgr.get_cache_mgr_key()), K(new_hold));
          }
        }
      }
      if (reservation > 0) {
        controller.release_reservation(reservation);
      }
    }
  }
  return ret;
}

int ObDiskBBQCacheAsyncTask::process_one_hgraph_(
    const ObIvfCacheMgrKey &cache_key)
{
  int ret = OB_SUCCESS;
  bool exists = false;
  bool erase_pending = false;
  bool discard_cache = false;
  bool started = false;
  storage::ObTabletHandle tablet_handle;
  storage::ObTableHandleV2 table_handle;
  bool from_storage = false;
  blocksstable::ObSSTable *sstable = nullptr;
  storage::ObLS *ls = OB_ISNULL(ctx_) ? nullptr : ctx_->get_ls();
  ObIvfCacheMgrGuard cache_mgr_guard;
  ObIvfCacheMgr *cache_mgr = nullptr;
  ObIvfSSTableCentCache *cache = nullptr;
  if (OB_ISNULL(vec_idx_mgr_) || OB_ISNULL(ls)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("invalid DiskBBQ HGraph task state", KR(ret), K(cache_key));
  } else if (!vec_idx_mgr_->has_ivf_sstable_hgraph_pending(cache_key)) {
  } else if (OB_FAIL(ObDiskBBQCacheTaskUtil::check_sstable_exists(
                 *ls, cache_key, exists, &tablet_handle, &table_handle))) {
    LOG_WARN("failed to validate DiskBBQ HGraph cache", K(ret), K(cache_key));
  } else if (!exists) {
    erase_pending = true;
  } else if (OB_FAIL(table_handle.get_sstable(sstable))) {
    LOG_WARN("failed to read DiskBBQ HGraph SSTable", K(ret), K(cache_key));
  } else if (OB_ISNULL(sstable) || !sstable->is_ivf_sstable()) {
    ret = OB_INVALID_DATA;
    LOG_WARN("invalid DiskBBQ HGraph SSTable", K(ret), K(cache_key));
  } else {
    const auto &meta = static_cast<blocksstable::ObIvfSSTable *>(sstable)->get_ivf_meta();
    const int tmp_ret = vec_idx_mgr_->get_ivf_cache_mgr_guard(
        cache_key, cache_mgr_guard);
    if (OB_HASH_NOT_EXIST == tmp_ret || OB_ENTRY_NOT_EXIST == tmp_ret) {
      // Remove an orphan only while the map still has no manager for this key.
      erase_pending = true;
    } else if (OB_SUCCESS != tmp_ret) {
      ret = tmp_ret;
      LOG_WARN("failed to acquire DiskBBQ HGraph cache manager",
               KR(ret), K(cache_key));
    } else if (OB_ISNULL(cache_mgr = cache_mgr_guard.get_ivf_cache_mgr())) {
      ret = OB_ERR_UNEXPECTED;
      LOG_WARN("invalid null DiskBBQ HGraph cache manager", KR(ret), K(cache_key));
    } else {
      const int cache_ret = cache_mgr->get_cache_node<ObIvfSSTableCentCache>(
          IVF_SSTABLE_CENTROID_CACHE, cache);
      if (OB_HASH_NOT_EXIST == cache_ret || OB_ENTRY_NOT_EXIST == cache_ret) {
        // Cache-node creation may be in progress. Its publisher will reuse the
        // idempotent pending key after the ARRAY cache becomes queryable.
      } else if (OB_SUCCESS != cache_ret) {
        ret = cache_ret;
        LOG_WARN("failed to get DiskBBQ HGraph cache", KR(ret), K(cache_key));
      } else if (OB_ISNULL(cache)) {
        ret = OB_ERR_UNEXPECTED;
        LOG_WARN("DiskBBQ HGraph cache is null", KR(ret), K(cache_key));
      } else {
        common::RWLock::RLockGuard cache_guard(cache->get_lock());
        from_storage = cache->should_build_hgraph_from_storage();
        const bool source_ready = from_storage ? cache->is_writing() : cache->is_completed();
        if (!source_ready || !cache->is_memory_registered() || cache->is_hgraph_building()) {
          // A replacement can still be loading its ARRAY. Leave its pending key intact.
        } else if (cache->has_hgraph_index() || !cache->can_build_hgraph(
                       from_storage ? meta.root_centroid_count() : cache->get_count())) {
          discard_cache = from_storage;
          erase_pending = !from_storage;
        } else if (!from_storage && OB_ISNULL(cache->get_centroids())) {
          ret = OB_ERR_UNEXPECTED;
          LOG_WARN("DiskBBQ ARRAY cache is null before HGraph build",
                   KR(ret), K(cache_key));
        } else {
          started = cache->try_start_hgraph_build();
        }
      }
    }
  }

  if (started) {
    bool built = false;
    const int64_t started_at = ObTimeUtility::current_time();
    ret = build_one_hgraph_(*cache_mgr, *cache, *tablet_handle.get_obj(),
        *static_cast<blocksstable::ObIvfSSTable *>(sstable), from_storage, built, discard_cache);
    if (from_storage && !built
        && (OB_CANCELED == ret || OB_INVALID_DATA == ret || OB_SIZE_OVERFLOW == ret || cache->has_hgraph_index())) {
      discard_cache = true;
    }
    cache->finish_hgraph_build();
    if (OB_SUCC(ret) && built) {
      const int64_t elapsed_us = ObTimeUtility::current_time() - started_at;
      LOG_INFO("DiskBBQ centroid HGraph cache built", K(cache_key), K(elapsed_us),
          "centroid_count", cache->get_count(), "registered_hold", cache->get_registered_hold());
    }
    erase_pending = erase_pending || built;
  }
  if (discard_cache) {
    bool erased = false;
    uint64_t hold = 0;
    const int erase_ret = vec_idx_mgr_->try_erase_sstable_cache_mgr(cache_key, cache_mgr,
        cache, cache->get_last_access_ts(), true /* failed_build */, erased, hold);
    if (OB_SUCCESS != erase_ret) {
      LOG_WARN("failed to discard unpublished storage HGraph cache", K(erase_ret), K(cache_key));
      if (OB_SUCC(ret)) { ret = erase_ret; }
    }
  } else if (erase_pending) {
    const int erase_ret = vec_idx_mgr_->try_erase_ivf_sstable_hgraph_pending(cache_key, cache_mgr, cache);
    if (OB_SUCCESS != erase_ret) {
      LOG_WARN("failed to erase DiskBBQ HGraph pending key", K(erase_ret), K(cache_key));
      if (OB_SUCC(ret)) { ret = erase_ret; }
    }
  }
  return ret;
}

int ObDiskBBQCacheAsyncTask::build_pending_hgraphs_()
{
  int ret = OB_SUCCESS;
  int first_ret = OB_SUCCESS;
  ObSEArray<ObLSCacheMgrKeyPair, 64> cache_keys;
  ObLSID ls_id = ls_id_;
  if (OB_ISNULL(vec_idx_mgr_) || OB_ISNULL(ctx_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("invalid DiskBBQ HGraph task state", KR(ret), KP_(vec_idx_mgr), KP_(ctx));
  } else if (OB_FAIL(vec_idx_mgr_->get_cache_keys(ls_id, cache_keys))) {
    LOG_WARN("failed to snapshot DiskBBQ HGraph cache keys", KR(ret), K(ls_id));
  }
  for (int64_t i = 0; OB_SUCC(ret) && i < cache_keys.count(); ++i) {
    const ObIvfCacheMgrKey &cache_key = cache_keys.at(i).key_;
    if (!cache_key.is_sstable_key() || cache_key.get_group_id() != 0
        || cache_key.get_tablet_id() != ctx_->task_status_.tablet_id_) {
      continue;
    }
    bool is_cancel = false;
    if (OB_FAIL(ObVecIndexAsyncTaskUtil::check_task_is_cancel(ctx_, is_cancel))) {
      LOG_WARN("failed to check DiskBBQ HGraph task cancellation", KR(ret));
    } else if (is_cancel) {
      ret = OB_CANCELED;
    } else {
      const int tmp_ret = process_one_hgraph_(cache_key);
      if (OB_SUCCESS != tmp_ret) {
        LOG_WARN("failed to process DiskBBQ HGraph pending key",
                 K(tmp_ret), K(cache_key));
        if (OB_SUCCESS == first_ret) {
          first_ret = tmp_ret;
        }
      }
    }
  }
  if (OB_SUCC(ret) && OB_SUCCESS != first_ret) {
    ret = first_ret;
  }
  return ret;
}

int ObDiskBBQCacheAsyncTask::do_work()
{
  int ret = OB_SUCCESS;
  const ObFunctionType function_type =
      task_type_ == OB_VECTOR_ASYNC_DISK_BBQ_CACHE_CLEAN
          ? ObFunctionType::PRIO_VECTOR_HIGH
          : ObFunctionType::PRIO_VECTOR_LOW;
  CONSUMER_GROUP_FUNC_GUARD(function_type);
  if (!is_inited_) {
    ret = OB_NOT_INIT;
    LOG_WARN("DiskBBQ cache task is not initialized", KR(ret));
  } else if (OB_ISNULL(ctx_) || OB_ISNULL(ctx_->get_ls())
             || OB_ISNULL(vec_idx_mgr_)) {
    ret = OB_ERR_UNEXPECTED;
    LOG_WARN("invalid DiskBBQ cache task state",
             KR(ret), KP_(ctx), KP_(vec_idx_mgr));
  } else {
    ObTraceIdGuard trace_guard(ctx_->task_status_.trace_id_);
    if (task_type_ == OB_VECTOR_ASYNC_DISK_BBQ_CACHE_CLEAN) {
      if (OB_FAIL(clean_invalid_caches_())) {
        LOG_WARN("failed to clean invalid DiskBBQ caches", KR(ret));
      }
    } else if (task_type_ == OB_VECTOR_ASYNC_DISK_BBQ_HGRAPH_BUILD) {
      if (OB_FAIL(build_pending_hgraphs_())) {
        LOG_WARN("failed to build pending DiskBBQ HGraphs", KR(ret));
      }
    } else {
      ret = OB_INVALID_ARGUMENT;
      LOG_WARN("invalid DiskBBQ cache task type", KR(ret), K_(task_type));
    }
  }
  if (OB_NOT_NULL(ctx_)) {
    common::ObSpinLockGuard ctx_guard(ctx_->lock_);
    ctx_->task_status_.ret_code_ = ret;
  }
  return ret;
}

} // namespace share
} // namespace oceanbase
