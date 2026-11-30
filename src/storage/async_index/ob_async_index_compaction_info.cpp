/**
 * Copyright (C) 2026 OceanBase
 * 本文件包含机密及专有信息，未经授权不得使用或披露。
 */

#define USING_LOG_PREFIX STORAGE_COMPACTION
#include "storage/async_index/ob_async_index_compaction_info.h"
#include "share/ob_index_builder_util.h"
#include "share/schema/ob_table_param.h"
#include "share/schema/ob_table_schema.h"
#include "share/vector_index/ob_vector_index_util.h"
#include "storage/ob_micro_block_format_version_helper.h"
#include "storage/ob_storage_schema.h"

namespace oceanbase
{
namespace storage
{
using namespace common;
using namespace share::schema;

OB_SERIALIZE_MEMBER(ObAsyncIvfCompactionInfo, index_table_id_, vector_dim_, dist_algorithm_, cluster_size_);

void ObAsyncIvfCompactionInfo::reset()
{
  index_table_id_ = OB_INVALID_ID;
  vector_dim_ = 0;
  dist_algorithm_ = share::VIDA_MAX;
  cluster_size_ = 0;
}

bool ObAsyncIvfCompactionInfo::is_valid() const
{
  return OB_INVALID_ID != index_table_id_ && index_table_id_ > 0
      && vector_dim_ > 0 && vector_dim_ <= INT32_MAX / static_cast<int64_t>(sizeof(float))
      && dist_algorithm_ >= share::VIDA_L2 && dist_algorithm_ < share::VIDA_MAX
      && cluster_size_ >= share::ObVectorIndexParam::MIN_DISK_BBQ_CLUSTER_SIZE
      && cluster_size_ <= share::ObVectorIndexParam::MAX_DISK_BBQ_CLUSTER_SIZE;
}

int ObAsyncIvfCompactionInfo::init(
    const ObTableSchema &index_schema,
    const ObTableSchema &data_schema)
{
  int ret = OB_SUCCESS;
  const ObColumnSchemaV2 *source_column = nullptr;
  share::ObVectorIndexParam vector_param;
  reset();
  if (index_schema.get_data_table_id() != data_schema.get_table_id()) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid IVF compaction schemas", K(ret), K(index_schema), K(data_schema));
  } else if (OB_FAIL(share::ObIndexBuilderUtil::get_async_ivf_source_column(
      data_schema, index_schema, source_column))) {
    LOG_WARN("failed to resolve IVF compaction source column", K(ret));
  } else if (OB_FAIL(share::ObVectorIndexUtil::get_vector_dim_from_extend_type_info(
      source_column->get_extended_type_info(), vector_dim_))) {
    LOG_WARN("failed to resolve IVF compaction vector dimension", K(ret));
  } else if (OB_FAIL(share::ObVectorIndexUtil::parser_params_from_string(
      index_schema.get_index_params(), share::ObVectorIndexType::VIT_IVF_INDEX,
      vector_param, true /* set_default */))) {
    LOG_WARN("failed to parse IVF compaction parameters", K(ret));
  } else if (share::ObVectorIndexAlgorithmType::VIAT_DISK_BBQ != vector_param.type_) {
    ret = OB_NOT_SUPPORTED;
    LOG_WARN("unsupported IVF compaction algorithm", K(ret), K(vector_param));
  } else {
    index_table_id_ = index_schema.get_table_id();
    dist_algorithm_ = vector_param.dist_algorithm_;
    cluster_size_ = vector_param.cluster_size_;
    if (!is_valid()) {
      ret = OB_SCHEMA_ERROR;
      LOG_WARN("invalid resolved IVF compaction parameters", K(ret), KPC(this));
    }
  }
  if (OB_FAIL(ret)) {
    reset();
  }
  return ret;
}

ObAsyncDeleteReadInfo::ObAsyncDeleteReadInfo()
{
  reset();
}

void ObAsyncDeleteReadInfo::reset()
{
  table_id_ = OB_INVALID_ID;
  tablet_id_.reset();
  schema_version_ = 0;
  micro_block_format_version_ = 0;
}

bool ObAsyncDeleteReadInfo::is_valid() const
{
  return OB_INVALID_ID != table_id_ && table_id_ > 0 && tablet_id_.is_valid()
      && schema_version_ > 0 && micro_block_format_version_ > 0
      && micro_block_format_version_ <= ObMicroBlockFormatVersionHelper::LATEST_VERSION;
}

int ObAsyncDeleteReadInfo::check_async_delete_scan_layout_(const ObTableSchema &schema)
{
  int ret = OB_SUCCESS;
  bool is_column_store = false;
  const ObColumnSchemaV2 *doc_id = schema.get_column_schema(OB_HIDDEN_PK_INCREMENT_COLUMN_ID);
  if (OB_FAIL(schema.get_is_column_store(is_column_store))) {
    LOG_WARN("failed to check deletion storage layout", KR(ret));
  } else if (!schema.is_async_delete_index() || schema.get_column_count() != 1
      || schema.get_rowkey_column_num() != 1 || OB_ISNULL(doc_id)
      || doc_id->get_rowkey_position() != 1 || doc_id->get_data_type() != ObUInt64Type
      || doc_id->get_collation_type() != CS_TYPE_BINARY
      || doc_id->get_order_in_rowkey() != ObOrderType::ASC
      || !doc_id->is_not_null_for_read() || !doc_id->is_not_null_for_write()
      || doc_id->is_hidden() || doc_id->is_generated_column()
      || is_column_store || schema.was_compaction_ttl()
      || schema.get_merge_engine_type() != ObMergeEngineType::OB_MERGE_ENGINE_PARTIAL_UPDATE) {
    ret = OB_SCHEMA_ERROR;
    LOG_WARN("deletion schema does not match fixed scan layout", KR(ret), K(schema));
  }
  return ret;
}

int ObAsyncDeleteReadInfo::init(const ObTableSchema &schema, const ObTabletID &tablet_id)
{
  int ret = OB_SUCCESS;
  reset();
  if (OB_UNLIKELY(!tablet_id.is_valid() || OB_INVALID_ID == schema.get_table_id()
      || 0 == schema.get_table_id() || schema.get_schema_version() <= 0)) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid deletion scan identity", KR(ret), K(tablet_id),
        "table_id", schema.get_table_id(), "schema_version", schema.get_schema_version());
  } else if (OB_FAIL(check_async_delete_scan_layout_(schema))) {
    LOG_WARN("invalid deletion scan layout", KR(ret), K(schema));
  } else {
    table_id_ = schema.get_table_id();
    tablet_id_ = tablet_id;
    schema_version_ = schema.get_schema_version();
    micro_block_format_version_ = schema.get_micro_block_format_version();
    if (!is_valid()) {
      ret = OB_SCHEMA_ERROR;
      LOG_WARN("invalid deletion scan identity or format", KR(ret), KPC(this));
    }
  }
  if (OB_FAIL(ret)) {
    reset();
  }
  return ret;
}

int ObAsyncDeleteReadInfo::build_async_delete_scan_schema_(
    const uint64_t tenant_id,
    const uint64_t table_id,
    const int64_t schema_version,
    const int64_t micro_block_format_version,
    ObTableSchema &schema)
{
  int ret = OB_SUCCESS;
  ObColumnSchemaV2 doc_id;
  schema.set_tenant_id(tenant_id);
  schema.set_table_id(table_id);
  // Database, parent and name only satisfy schema validation. Conversion does
  // not resolve the parent; the scan uses the persisted table and tablet IDs.
  schema.set_database_id(OB_SYS_DATABASE_ID);
  schema.set_data_table_id(table_id);
  schema.set_schema_version(schema_version);
  schema.set_table_type(USER_INDEX);
  schema.set_index_type(INDEX_TYPE_ASYNC_DELETE_INDEX_LOCAL);
  schema.set_merge_engine_type(ObMergeEngineType::OB_MERGE_ENGINE_PARTIAL_UPDATE);
  schema.set_micro_block_format_version(micro_block_format_version);
  schema.set_rowkey_column_num(1);
  schema.set_index_column_num(1);
  schema.set_max_used_column_id(OB_HIDDEN_PK_INCREMENT_COLUMN_ID);
  doc_id.set_tenant_id(tenant_id);
  doc_id.set_table_id(table_id);
  doc_id.set_column_id(OB_HIDDEN_PK_INCREMENT_COLUMN_ID);
  doc_id.set_data_type(ObUInt64Type);
  doc_id.set_charset_type(CHARSET_BINARY);
  doc_id.set_collation_type(CS_TYPE_BINARY);
  doc_id.set_accuracy(ObAccuracy::MAX_ACCURACY[ObUInt64Type]);
  doc_id.set_nullable(false);
  doc_id.set_is_hidden(false);
  doc_id.set_rowkey_position(1);
  doc_id.set_index_position(1);
  doc_id.set_order_in_rowkey(ObOrderType::ASC);
  if (OB_FAIL(schema.set_table_name("async_delete_compaction_scan"))) {
    LOG_WARN("failed to set deletion scan schema name", KR(ret));
  } else if (OB_FAIL(doc_id.set_column_name(OB_HIDDEN_PK_INCREMENT_COLUMN_NAME))) {
    LOG_WARN("failed to set deletion doc id column name", KR(ret));
  } else if (OB_FAIL(schema.add_column(doc_id))) {
    LOG_WARN("failed to build fixed deletion schema", KR(ret));
  }
  return ret;
}

int ObAsyncDeleteReadInfo::build_table_param(ObTableParam &table_param) const
{
  int ret = OB_SUCCESS;
  table_param.reset();
  if (OB_UNLIKELY(!is_valid())) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("deletion scan information is invalid", KR(ret), KPC(this));
  } else {
    // Match the fixed Delete DDL layout. The hidden transaction column and its
    // multi-version offsets are supplied by ObTableParam::convert().
    ObTableSchema schema;
    ObSEArray<uint64_t, 2> output_columns;
    if (OB_FAIL(build_async_delete_scan_schema_(MTL_ID(), table_id_, schema_version_,
        micro_block_format_version_, schema))) {
      LOG_WARN("failed to build deletion scan schema", KR(ret), KPC(this));
    } else if (OB_FAIL(output_columns.push_back(OB_HIDDEN_PK_INCREMENT_COLUMN_ID))) {
      LOG_WARN("failed to append deletion doc id", KR(ret));
    } else if (OB_FAIL(output_columns.push_back(OB_HIDDEN_TRANS_VERSION_COLUMN_ID))) {
      LOG_WARN("failed to append deletion transaction version", KR(ret));
    } else if (OB_FAIL(table_param.convert(schema, output_columns,
        sql::ObStoragePushdownFlag(), nullptr, true /*force_mysql_mode*/))) {
      LOG_WARN("failed to build deletion scan parameters", KR(ret), KPC(this));
    }
  }
  if (OB_FAIL(ret)) {
    table_param.reset();
  }
  return ret;
}

OB_DEF_SERIALIZE(ObAsyncDeleteReadInfo)
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(!is_valid())) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid deletion read description", KR(ret), KPC(this));
  } else {
    LST_DO_CODE(OB_UNIS_ENCODE, table_id_, tablet_id_, schema_version_, micro_block_format_version_);
  }
  return ret;
}

OB_DEF_DESERIALIZE(ObAsyncDeleteReadInfo)
{
  int ret = OB_SUCCESS;
  reset();
  LST_DO_CODE(OB_UNIS_DECODE, table_id_, tablet_id_, schema_version_, micro_block_format_version_);
  if (OB_SUCC(ret) && !is_valid()) {
    ret = OB_DESERIALIZE_ERROR;
    LOG_WARN("invalid deserialized deletion read description", KR(ret), K(data_len), K(pos), KPC(this));
  }
  if (OB_FAIL(ret)) {
    reset();
  }
  return ret;
}

OB_DEF_SERIALIZE_SIZE(ObAsyncDeleteReadInfo)
{
  int64_t len = 0;
  LST_DO_CODE(OB_UNIS_ADD_LEN, table_id_, tablet_id_, schema_version_, micro_block_format_version_);
  return len;
}

void ObAsyncIndexCompactionInfo::reset()
{
  physical_index_type_ = INDEX_TYPE_IS_NOT;
  contain_deletion_info_ = false;
  inverted_row_desc_.reset();
  ivf_info_.reset();
  deletion_info_.reset();
}

bool ObAsyncIndexCompactionInfo::has_inverted_info() const
{
  return is_async_inverted_storage_index(physical_index_type_);
}

bool ObAsyncIndexCompactionInfo::has_ivf_info() const
{
  return is_async_ivf_index(physical_index_type_);
}

bool ObAsyncIndexCompactionInfo::has_deletion_info() const
{
  return contain_deletion_info_ && (has_inverted_info() || has_ivf_info());
}

bool ObAsyncIndexCompactionInfo::is_valid() const
{
  return (has_inverted_info() || has_ivf_info())
      && (!contain_deletion_info_ || deletion_info_.is_valid())
      && (!has_inverted_info()
          || (inverted_row_desc_.is_valid()
              && inverted_row_desc_.index_type_ > blocksstable::INV_IDX_TYPE_INVALID
              && inverted_row_desc_.index_type_ < blocksstable::INV_IDX_TYPE_MAX))
      && (!has_ivf_info() || ivf_info_.is_valid());
}

int ObAsyncIndexCompactionInfo::validate(const ObStorageSchema &storage_schema) const
{
  int ret = OB_SUCCESS;
  if (!is_valid() || !storage_schema.is_valid()
      || physical_index_type_ != storage_schema.get_index_type()) {
    ret = OB_SCHEMA_ERROR;
    LOG_WARN("async execution description does not match storage schema", KR(ret),
        KPC(this), K(storage_schema));
  }
  return ret;
}

int ObAsyncIndexCompactionInfo::assign(const ObAsyncIndexCompactionInfo &other)
{
  int ret = OB_SUCCESS;
  if (this != &other) {
    reset();
    if (OB_UNLIKELY(!other.is_valid())) {
      ret = OB_INVALID_ARGUMENT;
      LOG_WARN("source async execution description is invalid", KR(ret), K(other));
    } else {
      physical_index_type_ = other.physical_index_type_;
      contain_deletion_info_ = other.contain_deletion_info_;
      if (has_deletion_info()) {
        deletion_info_ = other.deletion_info_;
      }
      inverted_row_desc_ = other.inverted_row_desc_;
      ivf_info_ = other.ivf_info_;
    }
  }
  return ret;
}

OB_DEF_SERIALIZE(ObAsyncIndexCompactionInfo)
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(!is_valid())) {
    ret = OB_INVALID_ARGUMENT;
    LOG_WARN("invalid async index execution description", KR(ret), KPC(this));
  } else {
    LST_DO_CODE(OB_UNIS_ENCODE, physical_index_type_, contain_deletion_info_);
    if (has_inverted_info()) {
      OB_UNIS_ENCODE(inverted_row_desc_);
    } else if (has_ivf_info()) {
      OB_UNIS_ENCODE(ivf_info_);
    }
    if (has_deletion_info()) {
      OB_UNIS_ENCODE(deletion_info_);
    }
  }
  return ret;
}

OB_DEF_DESERIALIZE(ObAsyncIndexCompactionInfo)
{
  int ret = OB_SUCCESS;
  reset();
  LST_DO_CODE(OB_UNIS_DECODE, physical_index_type_, contain_deletion_info_);
  if (OB_SUCC(ret) && has_inverted_info()) {
    OB_UNIS_DECODE(inverted_row_desc_);
  } else if (OB_SUCC(ret) && has_ivf_info()) {
    OB_UNIS_DECODE(ivf_info_);
  }
  if (OB_SUCC(ret) && has_deletion_info()
      && OB_FAIL(deletion_info_.deserialize(buf, data_len, pos))) {
    LOG_WARN("failed to deserialize async plan deletion description", KR(ret));
  }
  if (OB_SUCC(ret) && !is_valid()) {
    ret = OB_DESERIALIZE_ERROR;
    LOG_WARN("invalid deserialized async index execution description", KR(ret), K(data_len), K(pos), KPC(this));
  }
  if (OB_FAIL(ret)) {
    reset();
  }
  return ret;
}

OB_DEF_SERIALIZE_SIZE(ObAsyncIndexCompactionInfo)
{
  int64_t len = 0;
  LST_DO_CODE(OB_UNIS_ADD_LEN, physical_index_type_, contain_deletion_info_);
  if (has_inverted_info()) {
    OB_UNIS_ADD_LEN(inverted_row_desc_);
  } else if (has_ivf_info()) {
    OB_UNIS_ADD_LEN(ivf_info_);
  }
  if (has_deletion_info()) {
    OB_UNIS_ADD_LEN(deletion_info_);
  }
  return len;
}

} // namespace storage
} // namespace oceanbase
