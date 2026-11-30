/**
 * Copyright (C) 2026 OceanBase
 * 本文件包含机密及专有信息，未经授权不得使用或披露。
 */

#ifndef OB_STORAGE_ASYNC_INDEX_COMPACTION_INFO_H_
#define OB_STORAGE_ASYNC_INDEX_COMPACTION_INFO_H_

#include "common/ob_tablet_id.h"
#include "lib/utility/ob_unify_serialize.h"
#include "share/schema/ob_schema_struct.h"
#include "share/vector_index/ob_vector_index_common_define.h"
#include "storage/blocksstable/async_index/ob_inv_idx_row_desc.h"

namespace oceanbase
{
namespace share
{
namespace schema
{
class ObTableParam;
class ObTableSchema;
}
}
namespace storage
{
class ObStorageSchema;

// Delete has one UInt64 doc-id key. Persist its identity and physical format;
// rebuild column descriptors and projectors with the existing scan conversion.
struct ObAsyncDeleteReadInfo
{
  // Append optional fields within this version; bump it for incompatible semantics.
  OB_UNIS_VERSION(1);
public:
  ObAsyncDeleteReadInfo();
  void reset();
  bool is_valid() const;
  int init(const share::schema::ObTableSchema &schema, const common::ObTabletID &tablet_id);
  int build_table_param(share::schema::ObTableParam &table_param) const;
  TO_STRING_KV(K_(table_id), K_(tablet_id), K_(schema_version), K_(micro_block_format_version));

  uint64_t table_id_;
  common::ObTabletID tablet_id_;
  int64_t schema_version_;
  int64_t micro_block_format_version_;
private:
  static int check_async_delete_scan_layout_(const share::schema::ObTableSchema &schema);
  static int build_async_delete_scan_schema_(
      const uint64_t tenant_id,
      const uint64_t table_id,
      const int64_t schema_version,
      const int64_t micro_block_format_version,
      share::schema::ObTableSchema &schema);
};

// Keep resolved IVF execution parameters, not the full logical table schema.
// Optional fields may be appended; incompatible semantics require a new version.
struct ObAsyncIvfCompactionInfo
{
  OB_UNIS_VERSION(1);
public:
  ObAsyncIvfCompactionInfo() { reset(); }
  void reset();
  bool is_valid() const;
  int init(const share::schema::ObTableSchema &index_schema,
           const share::schema::ObTableSchema &data_schema);
  TO_STRING_KV(K_(index_table_id), K_(vector_dim), K_(dist_algorithm), K_(cluster_size));

  uint64_t index_table_id_;
  int64_t vector_dim_;
  share::ObVectorIndexDistAlgorithm dist_algorithm_;
  int64_t cluster_size_;
};

// Persist column roles and dependencies absent from the Medium's physical
// schema. Column types and storage layout remain in that schema.
struct ObAsyncIndexCompactionInfo
{
  // Each nested description has its own length. Only optional trailing fields
  // may be added without changing this version; reset() supplies their defaults.
  OB_UNIS_VERSION(1);
public:
  ObAsyncIndexCompactionInfo() { reset(); }
  void reset();
  bool is_valid() const;
  bool has_inverted_info() const;
  bool has_ivf_info() const;
  bool has_deletion_info() const;
  int validate(const ObStorageSchema &storage_schema) const;
  int assign(const ObAsyncIndexCompactionInfo &other);
  TO_STRING_KV(K_(physical_index_type), K_(contain_deletion_info),
      K_(inverted_row_desc), K_(ivf_info), K_(deletion_info));

  // Payload discriminator, so decoding does not require an external schema.
  share::schema::ObIndexType physical_index_type_;
  // Incremental-major plans retain postings without applying the deletion bitmap.
  bool contain_deletion_info_;
  // Resolved while the logical schemas are available; -1 means no such role.
  blocksstable::ObInvIdxRowDesc inverted_row_desc_;
  ObAsyncIvfCompactionInfo ivf_info_;
  ObAsyncDeleteReadInfo deletion_info_;
private:
  DISALLOW_COPY_AND_ASSIGN(ObAsyncIndexCompactionInfo);
};

} // namespace storage
} // namespace oceanbase
#endif // OB_STORAGE_ASYNC_INDEX_COMPACTION_INFO_H_
