/**
 * Copyright (C) 2026 OceanBase
 * 本文件包含机密及专有信息，未经授权不得使用或披露。
 */

#include <gtest/gtest.h>
#include <vector>
#include "storage/async_index/ob_async_index_compaction_info.h"
#include "storage/compaction/ob_medium_compaction_info.h"
#include "share/schema/ob_table_param.h"
#include "share/schema/ob_table_schema.h"
#include "share/ob_cluster_version.h"
#include "share/ob_server_struct.h"
#include "share/rc/ob_tenant_base.h"
#include "share/search_index/ob_search_index_encoder.h"
#include "share/vector_index/ob_vector_index_common_define.h"
#include "share/vector_index/ob_vector_index_util.h"
#include "sql/engine/basic/ob_pushdown_filter.h"
#include "storage/compaction/ob_medium_compaction_info_mds_helper.h"
#include "storage/ob_micro_block_format_version_helper.h"

namespace oceanbase
{
namespace unittest
{
using namespace common;
using namespace storage;
using namespace compaction;
using namespace share::schema;
using namespace blocksstable;

class TestAsyncIndexCompactionInfo : public ::testing::Test
{
public:
  TestAsyncIndexCompactionInfo() : tenant_(OB_SYS_TENANT_ID), previous_tenant_(nullptr) {}

  static void SetUpTestCase()
  {
    // ObTableParam::convert initializes read-info wire compatibility from the
    // tenant data version. Use its unittest override without a running tenant.
    ObClusterVersion::get_instance().update_cluster_version(DATA_CURRENT_VERSION);
    ObClusterVersion::get_instance().update_data_version(DATA_CURRENT_VERSION);
  }

  void SetUp() override
  {
    saved_mode_ = GCTX.startup_mode_;
    GCTX.startup_mode_ = share::ObServerMode::SHARED_STORAGE_MODE;
    // Schema conversion requires a valid tenant identity, but no tenant services
    // or background threads are needed for the fixed Delete read layout.
    previous_tenant_ = share::ObTenantEnv::get_tenant();
    share::ObTenantEnv::set_tenant(&tenant_);
  }

  void TearDown() override
  {
    share::ObTenantEnv::set_tenant(previous_tenant_);
    GCTX.startup_mode_ = saved_mode_;
  }

protected:
  void prepare_schema(const ObIndexType type, ObTableSchema &schema, const bool nested = false)
  {
    const bool search = is_async_search_data_index(type);
    const bool text = is_async_search_text_index(type);
    const bool phrase = is_async_search_text_match_phrase_index(type);
    const int64_t rowkey_count = text || search ? 4 : is_async_fts_index(type) ? 2 : 1;
    const int64_t column_count = text ? (phrase ? 7 : 6) : search ? (nested ? 5 : 4)
        : is_async_fts_index(type) ? (nested ? 5 : 4) : is_async_ivf_index(type) ? 2 : 1;
    ASSERT_EQ(OB_SUCCESS, schema.set_table_name("async_compaction_wire_test"));
    schema.set_tenant_id(1);
    schema.set_tablegroup_id(1);
    schema.set_database_id(1);
    schema.set_table_id(is_async_delete_index(type) ? 9001 : 7777);
    schema.set_rowkey_column_num(rowkey_count);
    schema.set_max_used_column_id(OB_APP_MIN_COLUMN_ID + column_count);
    schema.set_block_size(16 * 1024);
    schema.set_compress_func_name("none");
    schema.set_row_store_type(FLAT_ROW_STORE);
    schema.set_pctfree(10);
    schema.set_table_type(USER_INDEX);
    schema.set_index_type(type);
    schema.set_index_status(INDEX_STATUS_AVAILABLE);
    schema.set_schema_version(100);
    schema.set_data_table_id(9000);
    schema.set_merge_engine_type(ObMergeEngineType::OB_MERGE_ENGINE_PARTIAL_UPDATE);
    for (int64_t i = 0; i < column_count; ++i) {
      ObColumnSchemaV2 column;
      column.set_table_id(schema.get_table_id());
      column.set_column_id(is_async_delete_index(type) ? OB_HIDDEN_PK_INCREMENT_COLUMN_ID : OB_APP_MIN_COLUMN_ID + i);
      char name[32];
      snprintf(name, sizeof(name), "column_%ld", i);
      ASSERT_EQ(OB_SUCCESS, column.set_column_name(name));
      const bool binary = (text && i == 6) || (search && i == 4)
          || (is_async_fts_index(type) && i == 4) || (is_async_ivf_index(type) && i == 1);
      column.set_data_type(binary ? ObVarcharType : ObUInt64Type);
      column.set_collation_type(CS_TYPE_BINARY);
      column.set_data_length(100);
      column.set_rowkey_position(i < rowkey_count ? i + 1 : 0);
      if (is_async_delete_index(type)) {
        ASSERT_EQ(OB_SUCCESS, column.set_column_name(OB_HIDDEN_PK_INCREMENT_COLUMN_NAME));
        column.set_nullable(false);
        column.set_accuracy(ObAccuracy::MAX_ACCURACY[ObUInt64Type]);
      }
      ASSERT_EQ(OB_SUCCESS, schema.add_column(column));
    }
  }

  void prepare_deletion(ObAsyncDeleteReadInfo &info)
  {
    ObTableSchema schema;
    ASSERT_NO_FATAL_FAILURE(prepare_schema(INDEX_TYPE_ASYNC_DELETE_INDEX_LOCAL, schema));
    ASSERT_EQ(OB_SUCCESS, info.init(schema, ObTabletID(90001)));
    ASSERT_TRUE(info.is_valid());
  }

  void prepare_info(const ObIndexType type, ObStorageSchema &storage_schema,
      ObAsyncIndexCompactionInfo &info, const bool nested = false, const bool with_deletion = true)
  {
    ObTableSchema schema;
    ASSERT_NO_FATAL_FAILURE(prepare_schema(type, schema, nested));
    ASSERT_EQ(OB_SUCCESS, storage_schema.init(allocator_, schema, lib::Worker::CompatMode::MYSQL));
    info.physical_index_type_ = type;
    ObSEArray<ObColDesc, 16> columns;
    ASSERT_EQ(OB_SUCCESS, storage_schema.get_multi_version_column_descs(columns));
    if (info.has_inverted_info()) {
      ObInvIdxRowDesc row_desc;
      if (is_async_search_text_index(type)) {
        ASSERT_EQ(OB_SUCCESS, row_desc.init_search_text(schema));
      } else if (is_async_search_data_index(type)) {
        ASSERT_EQ(OB_SUCCESS, row_desc.init_search(nested, storage_schema.get_rowkey_column_num(), columns.count()));
      } else {
        row_desc.index_type_ = INV_IDX_TYPE_FTS;
        row_desc.doc_id_col_idx_ = 1;
        row_desc.token_freq_col_idx_ = 4;
        row_desc.doc_length_col_idx_ = 5;
        row_desc.pos_list_col_idx_ = nested ? 6 : -1;
      }
      info.inverted_row_desc_ = row_desc;
    } else if (info.has_ivf_info()) {
      info.ivf_info_.index_table_id_ = schema.get_table_id();
      info.ivf_info_.vector_dim_ = 128;
      info.ivf_info_.dist_algorithm_ = share::VIDA_COS;
      info.ivf_info_.cluster_size_ = 1024;
    }
    info.contain_deletion_info_ = with_deletion;
    if (with_deletion) {
      ASSERT_NO_FATAL_FAILURE(prepare_deletion(info.deletion_info_));
    }
    ASSERT_TRUE(info.is_valid());
    ASSERT_EQ(OB_SUCCESS, info.validate(storage_schema));
  }

  void prepare_medium(const ObIndexType type, const bool incremental, ObMediumCompactionInfo &info)
  {
    ASSERT_NO_FATAL_FAILURE(prepare_info(type, info.storage_schema_, info.async_index_compaction_info_, false, !incremental));
    info.compaction_type_ = incremental ? ObMediumCompactionInfo::INC_MAJOR_COMPACTION
        : ObMediumCompactionInfo::MEDIUM_COMPACTION;
    info.medium_snapshot_ = 200;
    info.last_medium_snapshot_ = 100;
    info.merge_base_version_ = incremental ? 100 : 0;
    info.data_version_ = DATA_CURRENT_VERSION;
    info.contain_async_index_compaction_info_ = true;
    ASSERT_TRUE(info.is_valid());
  }

  void expect_same_desc(const ObInvIdxRowDesc &expected, const ObInvIdxRowDesc &actual)
  {
    EXPECT_EQ(expected.index_type_, actual.index_type_);
    EXPECT_EQ(expected.doc_id_col_idx_, actual.doc_id_col_idx_);
    EXPECT_EQ(expected.token_freq_col_idx_, actual.token_freq_col_idx_);
    EXPECT_EQ(expected.doc_length_col_idx_, actual.doc_length_col_idx_);
    EXPECT_EQ(expected.pos_list_col_idx_, actual.pos_list_col_idx_);
    EXPECT_EQ(expected.nested_key_col_idx_, actual.nested_key_col_idx_);
  }

  template <typename T>
  void expect_header_failure_requires_caller_cleanup(const T &source, T &restored)
  {
    std::vector<char> buffer(source.get_serialize_size(), 0);
    int64_t pos = 0;
    ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), pos));
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, 2));
    ASSERT_TRUE(restored.is_valid());
    pos = 0;
    EXPECT_EQ(OB_NOT_SUPPORTED, restored.deserialize(buffer.data(), buffer.size(), pos));
    // The public UNIS wrapper rejects the version before touching the body.
    EXPECT_TRUE(restored.is_valid());
    restored.reset();
    EXPECT_FALSE(restored.is_valid());
  }

  template <typename T>
  void expect_optional_tail_is_skipped(const T &source)
  {
    std::vector<char> buffer(source.get_serialize_size() + 32, 0);
    int64_t size = 0;
    ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), size));
    int64_t pos = 0, version = 0, body_size = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &version));
    const int64_t length_offset = pos;
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &body_size));
    const int64_t length_bytes = pos - length_offset;
    ASSERT_EQ(serialization::OB_SERIALIZE_SIZE_NEED_BYTES, length_bytes);
    const int64_t old_size = size;
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), size, 42));
    const int64_t next_record = size;
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::encode_fixed_bytes_i64(buffer.data() + length_offset,
        length_bytes, pos, body_size + size - old_size));
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), size, 99));
    T restored;
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, restored.deserialize(buffer.data(), size, pos));
    EXPECT_TRUE(restored.is_valid());
    EXPECT_EQ(next_record, pos);
    int64_t marker = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &marker));
    EXPECT_EQ(99, marker);
    EXPECT_EQ(size, pos);
  }

  share::ObServerMode saved_mode_;
  share::ObTenantBase tenant_;
  share::ObTenantBase *previous_tenant_;
  ObArenaAllocator allocator_;
};

// Exercise both FT layouts, scalar/nested Search DATA, both Search TEXT kinds,
// and IVF. A copied description must remain valid after its source is reset.
TEST_F(TestAsyncIndexCompactionInfo, all_physical_kinds_roundtrip_and_copy)
{
  const ObIndexType types[] = {INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL,
      INDEX_TYPE_ASYNC_SEARCH_DATA_INDEX_LOCAL, INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_INDEX_LOCAL,
      INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_PHRASE_INDEX_LOCAL, INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL};
  for (const ObIndexType type : types) {
    for (int layout = 0; layout < (is_async_fts_index(type) || is_async_search_data_index(type) ? 2 : 1); ++layout) {
      const bool nested_or_phrase = 1 == layout;
      SCOPED_TRACE(type);
      SCOPED_TRACE(nested_or_phrase);
      ObStorageSchema storage_schema;
      ObAsyncIndexCompactionInfo source;
      ASSERT_NO_FATAL_FAILURE(prepare_info(type, storage_schema, source, nested_or_phrase));
      const ObInvIdxRowDesc expected = source.inverted_row_desc_;
      const int64_t size = source.get_serialize_size();
      std::vector<char> buffer(size + 16, 0);
      int64_t pos = 3; // A description need not start at the beginning of its container.
      ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), pos));
      ASSERT_EQ(size + 3, pos);
      ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, 42));
      const int64_t total_size = pos;
      ObAsyncIndexCompactionInfo decoded;
      pos = 3;
      ASSERT_EQ(OB_SUCCESS, decoded.deserialize(buffer.data(), total_size, pos));
      EXPECT_EQ(size + 3, pos);
      EXPECT_EQ(OB_SUCCESS, decoded.validate(storage_schema));
      int64_t marker = 0;
      ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), total_size, pos, &marker));
      EXPECT_EQ(42, marker);
      ObAsyncIndexCompactionInfo copied;
      ASSERT_EQ(OB_SUCCESS, copied.assign(decoded));
      EXPECT_TRUE(copied.has_deletion_info());
      source.reset();
      decoded.reset();
      MEMSET(buffer.data(), 0, buffer.size());
      ASSERT_EQ(OB_SUCCESS, copied.validate(storage_schema));
      if (copied.has_inverted_info()) {
        ASSERT_NO_FATAL_FAILURE(expect_same_desc(expected, copied.inverted_row_desc_));
      } else {
        EXPECT_EQ(7777, copied.ivf_info_.index_table_id_);
        EXPECT_EQ(128, copied.ivf_info_.vector_dim_);
        EXPECT_EQ(share::VIDA_COS, copied.ivf_info_.dist_algorithm_);
        EXPECT_EQ(1024, copied.ivf_info_.cluster_size_);
      }
      // No schema service is initialized in this test process.
      ObTableParam table_param(allocator_);
      ASSERT_EQ(OB_SUCCESS, copied.deletion_info_.build_table_param(table_param));
      EXPECT_EQ(ObTabletID(90001), copied.deletion_info_.tablet_id_);
      EXPECT_EQ(100, copied.deletion_info_.schema_version_);
      EXPECT_EQ(9001, table_param.get_table_id());
      ASSERT_EQ(2, table_param.get_output_projector().count());
      const auto &columns = table_param.get_read_info().get_columns_desc();
      EXPECT_EQ(OB_HIDDEN_PK_INCREMENT_COLUMN_ID, columns.at(table_param.get_output_projector().at(0)).col_id_);
      EXPECT_EQ(OB_HIDDEN_TRANS_VERSION_COLUMN_ID,
          columns.at(table_param.get_output_projector().at(1)).col_id_);
      EXPECT_EQ(table_param.get_output_projector().at(1), table_param.get_read_info().get_trans_col_index());
    }
  }
}

TEST_F(TestAsyncIndexCompactionInfo, required_fields_and_physical_type_must_match)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo info;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, schema, info));
  info.physical_index_type_ = INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_INDEX_LOCAL;
  EXPECT_EQ(OB_SCHEMA_ERROR, info.validate(schema));
  info.physical_index_type_ = INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL;
  info.inverted_row_desc_.doc_id_col_idx_ = -1;
  EXPECT_FALSE(info.is_valid());
  info.inverted_row_desc_.doc_id_col_idx_ = 1;
  info.deletion_info_.tablet_id_.reset();
  EXPECT_FALSE(info.is_valid());
  info.deletion_info_.tablet_id_ = ObTabletID(90001);
  info.deletion_info_.schema_version_ = 0;
  EXPECT_FALSE(info.is_valid());
  info.deletion_info_.schema_version_ = 100;
  EXPECT_TRUE(info.is_valid());
  // Delete and Search DEF use the ordinary plan, not an inverted/IVF payload.
  for (const auto type : {INDEX_TYPE_IS_NOT, INDEX_TYPE_ASYNC_DELETE_INDEX_LOCAL,
                         INDEX_TYPE_ASYNC_SEARCH_DEF_INDEX_LOCAL}) {
    info.physical_index_type_ = type;
    EXPECT_FALSE(info.has_deletion_info());
    EXPECT_FALSE(info.is_valid());
  }
}

TEST_F(TestAsyncIndexCompactionInfo, truncated_frames_are_rejected_after_caller_reset)
{
  for (const auto type : {INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_PHRASE_INDEX_LOCAL,
                         INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL}) {
    ObStorageSchema schema;
    ObAsyncIndexCompactionInfo source, decoded;
    ASSERT_NO_FATAL_FAILURE(prepare_info(type, schema, source));
    const int64_t size = source.get_serialize_size();
    // Keep the backing allocation complete while varying the declared buffer length.
    std::vector<char> buffer(size, 0);
    int64_t pos = 0;
    ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), size, pos));
    for (int64_t length = 0; length < size; ++length) {
      SCOPED_TRACE(length);
      // UNIS rejects incomplete headers before entering deserialize_(). The caller
      // clears a reused destination and must not consume it after any failure.
      ASSERT_EQ(OB_SUCCESS, decoded.assign(source));
      decoded.reset();
      pos = 0;
      EXPECT_NE(OB_SUCCESS, decoded.deserialize(buffer.data(), length, pos));
      EXPECT_FALSE(decoded.is_valid());
      EXPECT_FALSE(decoded.deletion_info_.is_valid());
      EXPECT_FALSE(decoded.inverted_row_desc_.is_valid());
      EXPECT_FALSE(decoded.ivf_info_.is_valid());
    }
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, decoded.deserialize(buffer.data(), size, pos));
    EXPECT_TRUE(decoded.is_valid());
  }
}

TEST_F(TestAsyncIndexCompactionInfo, malformed_body_cannot_consume_following_record)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, schema, source));
  std::vector<char> buffer(source.get_serialize_size() + 64, 0);
  int64_t pos = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, 1));
  const int64_t body_size = serialization::encoded_length_vi64(source.physical_index_type_);
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, body_size));
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, source.physical_index_type_));
  const int64_t next_record = pos;
  ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), pos));
  const int64_t total = pos;
  ObAsyncIndexCompactionInfo decoded;
  ASSERT_EQ(OB_SUCCESS, decoded.assign(source));
  pos = 0;
  EXPECT_NE(OB_SUCCESS, decoded.deserialize(buffer.data(), total, pos));
  EXPECT_EQ(pos, next_record);
  EXPECT_FALSE(decoded.is_valid());
  pos = next_record;
  ASSERT_EQ(OB_SUCCESS, decoded.deserialize(buffer.data(), total, pos));
  EXPECT_EQ(total, pos);
  EXPECT_TRUE(decoded.is_valid());
}

TEST_F(TestAsyncIndexCompactionInfo, rejects_invalid_body_length_and_unsupported_version)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, schema, source));
  char buffer[32] = {};
  for (const int64_t length : {int64_t(0), int64_t(-1), INT64_MAX}) {
    int64_t size = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer, sizeof(buffer), size, 1));
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer, sizeof(buffer), size, length));
    ObAsyncIndexCompactionInfo decoded;
    int64_t pos = 0;
    EXPECT_EQ(length < 0 ? OB_ERR_UNEXPECTED : OB_DESERIALIZE_ERROR,
        decoded.deserialize(buffer, size, pos));
    EXPECT_FALSE(decoded.is_valid());
  }
  int64_t size = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer, sizeof(buffer), size, 2));
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer, sizeof(buffer), size, 1));
  buffer[size++] = 0;
  ObAsyncIndexCompactionInfo decoded;
  int64_t pos = 0;
  EXPECT_EQ(OB_NOT_SUPPORTED, decoded.deserialize(buffer, size, pos));
  EXPECT_FALSE(decoded.is_valid());
}

TEST_F(TestAsyncIndexCompactionInfo, header_failure_and_body_failure_have_distinct_cleanup_contracts)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source, restored;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, schema, source));
  ASSERT_EQ(OB_SUCCESS, restored.assign(source));
  ASSERT_NO_FATAL_FAILURE(expect_header_failure_requires_caller_cleanup(source, restored));
  ObAsyncDeleteReadInfo deletion = source.deletion_info_;
  ASSERT_NO_FATAL_FAILURE(expect_header_failure_requires_caller_cleanup(source.deletion_info_, deletion));
}

TEST_F(TestAsyncIndexCompactionInfo, same_version_optional_tails_preserve_following_records)
{
  for (const ObIndexType type : {INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL}) {
    ObStorageSchema schema;
    ObAsyncIndexCompactionInfo source;
    ASSERT_NO_FATAL_FAILURE(prepare_info(type, schema, source));
    ASSERT_NO_FATAL_FAILURE(expect_optional_tail_is_skipped(source));
    ASSERT_NO_FATAL_FAILURE(expect_optional_tail_is_skipped(source.deletion_info_));
  }
}

// The previous writer used compact vi64 lengths for these two frames. Keep a
// concrete old-format fixture and verify the new fixed-width lengths remain
// readable by the previous decode_vi64 header reader.
TEST_F(TestAsyncIndexCompactionInfo, compact_and_unis_length_headers_are_mutually_readable)
{
  for (const ObIndexType type : {INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL}) {
    ObStorageSchema schema;
    ObAsyncIndexCompactionInfo source, restored;
    ASSERT_NO_FATAL_FAILURE(prepare_info(type, schema, source));
    const ObAsyncDeleteReadInfo &deletion = source.deletion_info_;
    const int64_t deletion_body_size = serialization::encoded_length(deletion.table_id_)
        + serialization::encoded_length(deletion.tablet_id_)
        + serialization::encoded_length(deletion.schema_version_)
        + serialization::encoded_length(deletion.micro_block_format_version_);
    const int64_t compact_deletion_size = serialization::encoded_length_vi64(1)
        + serialization::encoded_length_vi64(deletion_body_size) + deletion_body_size;
    const int64_t family_size = source.has_inverted_info()
        ? source.inverted_row_desc_.get_serialize_size() : source.ivf_info_.get_serialize_size();
    const int64_t body_size = serialization::encoded_length(source.physical_index_type_)
        + serialization::encoded_length(source.contain_deletion_info_) + family_size + compact_deletion_size;
    std::vector<char> compact(source.get_serialize_size(), 0);
    int64_t size = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(compact.data(), compact.size(), size, 1));
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(compact.data(), compact.size(), size, body_size));
    ASSERT_EQ(OB_SUCCESS, serialization::encode(compact.data(), compact.size(), size, source.physical_index_type_));
    ASSERT_EQ(OB_SUCCESS, serialization::encode(compact.data(), compact.size(), size, source.contain_deletion_info_));
    if (source.has_inverted_info()) {
      ASSERT_EQ(OB_SUCCESS, source.inverted_row_desc_.serialize(compact.data(), compact.size(), size));
    } else {
      ASSERT_EQ(OB_SUCCESS, source.ivf_info_.serialize(compact.data(), compact.size(), size));
    }
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(compact.data(), compact.size(), size, 1));
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(compact.data(), compact.size(), size, deletion_body_size));
    ASSERT_EQ(OB_SUCCESS, serialization::encode(compact.data(), compact.size(), size, deletion.table_id_));
    ASSERT_EQ(OB_SUCCESS, serialization::encode(compact.data(), compact.size(), size, deletion.tablet_id_));
    ASSERT_EQ(OB_SUCCESS, serialization::encode(compact.data(), compact.size(), size, deletion.schema_version_));
    ASSERT_EQ(OB_SUCCESS, serialization::encode(compact.data(), compact.size(), size, deletion.micro_block_format_version_));
    int64_t pos = 0;
    ASSERT_EQ(OB_SUCCESS, restored.deserialize(compact.data(), size, pos));
    EXPECT_EQ(size, pos);
    EXPECT_EQ(OB_SUCCESS, restored.validate(schema));
    EXPECT_EQ(source.get_serialize_size() - 8, size);

    std::vector<char> standard(restored.get_serialize_size(), 0);
    size = 0;
    ASSERT_EQ(OB_SUCCESS, restored.serialize(standard.data(), standard.size(), size));
    int64_t version = 0, length = 0;
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(standard.data(), size, pos, &version));
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(standard.data(), size, pos, &length));
    EXPECT_EQ(1, version);
    EXPECT_EQ(size - pos, length);
    ObIndexType physical_type = INDEX_TYPE_IS_NOT;
    bool has_deletion = false;
    ASSERT_EQ(OB_SUCCESS, serialization::decode(standard.data(), size, pos, physical_type));
    ASSERT_EQ(OB_SUCCESS, serialization::decode(standard.data(), size, pos, has_deletion));
    EXPECT_EQ(type, physical_type);
    EXPECT_TRUE(has_deletion);
    pos += family_size; // Both generations already use the same nested family frame.
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(standard.data(), size, pos, &version));
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(standard.data(), size, pos, &length));
    EXPECT_EQ(1, version);
    EXPECT_EQ(deletion_body_size, length);
    ObAsyncDeleteReadInfo old_reader;
    ASSERT_EQ(OB_SUCCESS, serialization::decode(standard.data(), size, pos, old_reader.table_id_));
    ASSERT_EQ(OB_SUCCESS, serialization::decode(standard.data(), size, pos, old_reader.tablet_id_));
    ASSERT_EQ(OB_SUCCESS, serialization::decode(standard.data(), size, pos, old_reader.schema_version_));
    ASSERT_EQ(OB_SUCCESS, serialization::decode(standard.data(), size, pos, old_reader.micro_block_format_version_));
    EXPECT_TRUE(old_reader.is_valid());
    EXPECT_EQ(deletion.table_id_, old_reader.table_id_);
    EXPECT_EQ(deletion.tablet_id_, old_reader.tablet_id_);
    EXPECT_EQ(deletion.schema_version_, old_reader.schema_version_);
    EXPECT_EQ(deletion.micro_block_format_version_, old_reader.micro_block_format_version_);
    EXPECT_EQ(size, pos);
  }
}

TEST_F(TestAsyncIndexCompactionInfo, row_descriptor_writes_index_type_before_column_roles)
{
  for (const auto type : {INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, INDEX_TYPE_ASYNC_SEARCH_DATA_INDEX_LOCAL,
                         INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_PHRASE_INDEX_LOCAL}) {
    SCOPED_TRACE(type);
    ObStorageSchema schema;
    ObAsyncIndexCompactionInfo source;
    ASSERT_NO_FATAL_FAILURE(prepare_info(type, schema, source));
    const ObInvIdxRowDesc &desc = source.inverted_row_desc_;
    std::vector<char> buffer(desc.get_serialize_size(), 0);
    int64_t size = 0;
    ASSERT_EQ(OB_SUCCESS, desc.serialize(buffer.data(), buffer.size(), size));
    ASSERT_EQ(buffer.size(), size);
    int64_t pos = 0, version = 0, body_size = 0;
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &version));
    ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &body_size));
    ASSERT_EQ(size - pos, body_size);
    ObInvIdxType wire_type = INV_IDX_TYPE_INVALID;
    ASSERT_EQ(OB_SUCCESS, serialization::decode(buffer.data(), size, pos, wire_type));
    EXPECT_EQ(desc.index_type_, wire_type);
    const int16_t roles[] = {desc.doc_id_col_idx_, desc.token_freq_col_idx_, desc.doc_length_col_idx_,
        desc.pos_list_col_idx_, desc.nested_key_col_idx_};
    for (const int16_t expected : roles) {
      int16_t actual = -2;
      ASSERT_EQ(OB_SUCCESS, serialization::decode(buffer.data(), size, pos, actual));
      EXPECT_EQ(expected, actual);
    }
    EXPECT_EQ(size, pos);
    ObInvIdxRowDesc restored;
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, restored.deserialize(buffer.data(), size, pos));
    EXPECT_EQ(size, pos);
    ASSERT_NO_FATAL_FAILURE(expect_same_desc(desc, restored));
  }
}

TEST_F(TestAsyncIndexCompactionInfo, execution_info_rejects_unknown_inverted_index_type)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, schema, source));
  std::vector<char> buffer(source.get_serialize_size(), 0);
  int64_t size = 0;
  ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), size));
  int64_t pos = 0, version = 0, body_size = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &version));
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &body_size));
  ObIndexType physical_type = INDEX_TYPE_IS_NOT;
  bool contain_deletion_info = false;
  ASSERT_EQ(OB_SUCCESS, serialization::decode(buffer.data(), size, pos, physical_type));
  ASSERT_EQ(OB_SUCCESS, serialization::decode(buffer.data(), size, pos, contain_deletion_info));
  const int64_t row_desc_offset = pos;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &version));
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &body_size));
  const int64_t type_offset = pos;
  for (const int32_t unknown : {static_cast<int32_t>(INV_IDX_TYPE_INVALID),
                               static_cast<int32_t>(INV_IDX_TYPE_MAX), int32_t(127)}) {
    SCOPED_TRACE(unknown);
    ObAsyncIndexCompactionInfo invalid, decoded;
    ASSERT_EQ(OB_SUCCESS, invalid.assign(source));
    invalid.inverted_row_desc_.index_type_ = static_cast<ObInvIdxType>(unknown);
    EXPECT_FALSE(invalid.is_valid());
    EXPECT_EQ(OB_SCHEMA_ERROR, invalid.validate(schema));
    std::vector<char> rejected(buffer.size(), 0);
    int64_t write_pos = 0;
    EXPECT_EQ(OB_INVALID_ARGUMENT, invalid.serialize(rejected.data(), rejected.size(), write_pos));
    // The standard wrapper has reserved its frame before body validation fails.
    EXPECT_EQ(serialization::encoded_length_vi64(1)
        + serialization::OB_SERIALIZE_SIZE_NEED_BYTES, write_pos);
    ASSERT_EQ(OB_SUCCESS, decoded.assign(source));
    EXPECT_EQ(OB_INVALID_ARGUMENT, decoded.assign(invalid));
    EXPECT_FALSE(decoded.is_valid());

    ASSERT_EQ(serialization::encoded_length(source.inverted_row_desc_.index_type_),
        serialization::encoded_length(unknown));
    pos = type_offset;
    ASSERT_EQ(OB_SUCCESS, serialization::encode_vi32(buffer.data(), size, pos, unknown));
    // Column-only users retain the row descriptor's existing validity contract.
    ObInvIdxRowDesc row_desc;
    pos = row_desc_offset;
    ASSERT_EQ(OB_SUCCESS, row_desc.deserialize(buffer.data(), size, pos));
    EXPECT_TRUE(row_desc.is_valid());
    EXPECT_EQ(unknown, row_desc.index_type_);
    ASSERT_EQ(OB_SUCCESS, decoded.assign(source));
    pos = 0;
    EXPECT_EQ(OB_DESERIALIZE_ERROR, decoded.deserialize(buffer.data(), size, pos));
    EXPECT_FALSE(decoded.is_valid());
    EXPECT_FALSE(decoded.inverted_row_desc_.is_valid());
    EXPECT_EQ(INV_IDX_TYPE_INVALID, decoded.inverted_row_desc_.index_type_);
  }
}

TEST_F(TestAsyncIndexCompactionInfo, row_descriptor_requires_final_nested_key_field)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, schema, source));
  const ObInvIdxRowDesc &desc = source.inverted_row_desc_;
  std::vector<char> buffer(desc.get_serialize_size(), 0);
  int64_t size = 0;
  ASSERT_EQ(OB_SUCCESS, desc.serialize(buffer.data(), buffer.size(), size));
  int64_t pos = 0, version = 0, body_size = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &version));
  const int64_t length_offset = pos;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), size, pos, &body_size));
  const int64_t length_bytes = pos - length_offset;
  // Even an unused role must be encoded as -1, rather than an absent v1 field.
  ASSERT_EQ(-1, desc.nested_key_col_idx_);
  const int64_t last_field_size = serialization::encoded_length(desc.nested_key_col_idx_);
  int64_t header_pos = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::encode_fixed_bytes_i64(
      buffer.data() + length_offset, length_bytes, header_pos, body_size - last_field_size));
  ObInvIdxRowDesc decoded = desc;
  pos = 0;
  EXPECT_EQ(OB_DESERIALIZE_ERROR, decoded.deserialize(buffer.data(), size - last_field_size, pos));
  EXPECT_FALSE(decoded.is_valid());
}

TEST_F(TestAsyncIndexCompactionInfo, fixed_deletion_layout_matches_schema_conversion_after_source_release)
{
  for (int64_t format = 1; format <= ObMicroBlockFormatVersionHelper::LATEST_VERSION; ++format) {
    SCOPED_TRACE(format);
    ObTableParam original(allocator_);
    ObAsyncDeleteReadInfo saved;
    {
      ObTableSchema schema;
      ASSERT_NO_FATAL_FAILURE(prepare_schema(INDEX_TYPE_ASYNC_DELETE_INDEX_LOCAL, schema));
      schema.set_micro_block_format_version(format);
      ObSEArray<uint64_t, 2> output;
      ASSERT_EQ(OB_SUCCESS, output.push_back(OB_HIDDEN_PK_INCREMENT_COLUMN_ID));
      ASSERT_EQ(OB_SUCCESS, output.push_back(OB_HIDDEN_TRANS_VERSION_COLUMN_ID));
      ASSERT_EQ(OB_SUCCESS, original.convert(schema, output, sql::ObStoragePushdownFlag(), nullptr, true));
      ASSERT_EQ(OB_SUCCESS, saved.init(schema, ObTabletID(90001)));
    }
    std::vector<char> bytes(saved.get_serialize_size(), 0);
    int64_t pos = 0;
    ASSERT_EQ(OB_SUCCESS, saved.serialize(bytes.data(), bytes.size(), pos));
    ASSERT_EQ(bytes.size(), pos);
    ObAsyncDeleteReadInfo decoded;
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, decoded.deserialize(bytes.data(), bytes.size(), pos));
    ASSERT_EQ(bytes.size(), pos);
    const ObAsyncDeleteReadInfo copied = decoded;
    saved.reset();
    decoded.reset();
    MEMSET(bytes.data(), 0, bytes.size());
    ObTableParam rebuilt(allocator_);
    ASSERT_EQ(OB_SUCCESS, copied.build_table_param(rebuilt));
    EXPECT_EQ(original.get_table_id(), rebuilt.get_table_id());
    EXPECT_EQ(original.get_table_type(), rebuilt.get_table_type());
    EXPECT_EQ(original.get_merge_engine_type(), rebuilt.get_merge_engine_type());
    const auto &expected = original.get_read_info();
    const auto &actual = rebuilt.get_read_info();
    EXPECT_EQ(expected.get_schema_column_count(), actual.get_schema_column_count());
    EXPECT_EQ(expected.get_schema_rowkey_count(), actual.get_schema_rowkey_count());
    EXPECT_EQ(expected.get_rowkey_count(), actual.get_rowkey_count());
    EXPECT_EQ(expected.get_trans_col_index(), actual.get_trans_col_index());
    EXPECT_EQ(format, actual.get_micro_block_format_version());
    EXPECT_EQ(expected.is_delete_insert_table(), actual.is_delete_insert_table());
    ASSERT_EQ(expected.get_columns_desc().count(), actual.get_columns_desc().count());
    for (int64_t i = 0; i < expected.get_columns_desc().count(); ++i) {
      EXPECT_EQ(expected.get_columns_desc().at(i).col_id_, actual.get_columns_desc().at(i).col_id_);
      EXPECT_EQ(expected.get_columns_desc().at(i).col_type_, actual.get_columns_desc().at(i).col_type_);
      EXPECT_EQ(expected.get_columns_desc().at(i).col_order_, actual.get_columns_desc().at(i).col_order_);
      EXPECT_EQ(expected.get_columns_index().at(i), actual.get_columns_index().at(i));
      EXPECT_EQ(expected.get_memtable_columns_index().at(i), actual.get_memtable_columns_index().at(i));
    }
    ASSERT_NE(nullptr, expected.get_columns());
    ASSERT_NE(nullptr, actual.get_columns());
    ASSERT_EQ(expected.get_columns()->count(), actual.get_columns()->count());
    for (int64_t i = 0; i < expected.get_columns()->count(); ++i) {
      const auto *expected_column = expected.get_columns()->at(i);
      const auto *actual_column = actual.get_columns()->at(i);
      ASSERT_NE(nullptr, expected_column);
      ASSERT_NE(nullptr, actual_column);
      EXPECT_EQ(expected_column->get_accuracy(), actual_column->get_accuracy());
      EXPECT_EQ(expected_column->get_orig_default_value(), actual_column->get_orig_default_value());
      EXPECT_EQ(expected_column->get_cur_default_value(), actual_column->get_cur_default_value());
      EXPECT_EQ(expected_column->is_nullable_for_read(), actual_column->is_nullable_for_read());
      EXPECT_EQ(expected_column->is_nullable_for_write(), actual_column->is_nullable_for_write());
    }
    ASSERT_EQ(original.get_output_projector().count(), rebuilt.get_output_projector().count());
    for (int64_t i = 0; i < original.get_output_projector().count(); ++i) {
      EXPECT_EQ(original.get_output_projector().at(i), rebuilt.get_output_projector().at(i));
    }
  }
}

TEST_F(TestAsyncIndexCompactionInfo, changed_deletion_layout_is_rejected_before_persistence)
{
  for (int field = 0; field < 5; ++field) {
    SCOPED_TRACE(field);
    ObTableSchema schema;
    ASSERT_NO_FATAL_FAILURE(prepare_schema(INDEX_TYPE_ASYNC_DELETE_INDEX_LOCAL, schema));
    auto *column = schema.get_column_schema(OB_HIDDEN_PK_INCREMENT_COLUMN_ID);
    ASSERT_NE(nullptr, column);
    switch (field) {
      case 0: column->set_data_type(ObIntType); break;
      case 1: column->set_nullable(true); break;
      case 2: column->set_order_in_rowkey(ObOrderType::DESC); break;
      case 3: column->set_rowkey_position(0); break;
      case 4: schema.set_index_type(INDEX_TYPE_NORMAL_LOCAL); break;
    }
    ObAsyncDeleteReadInfo info;
    EXPECT_NE(OB_SUCCESS, info.init(schema, ObTabletID(90001)));
    EXPECT_FALSE(info.is_valid());
  }
}

TEST_F(TestAsyncIndexCompactionInfo, deletion_frame_requires_physical_format_and_resets_on_failure)
{
  ObAsyncDeleteReadInfo source, restored;
  ASSERT_NO_FATAL_FAILURE(prepare_deletion(source));
  std::vector<char> buffer(source.get_serialize_size(), 0);
  int64_t pos = 0;
  ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), pos));
  for (int64_t length = 0; length < buffer.size(); ++length) {
    restored.reset(); // Header failures do not enter the body's reset().
    pos = 0;
    EXPECT_NE(OB_SUCCESS, restored.deserialize(buffer.data(), length, pos));
    EXPECT_FALSE(restored.is_valid());
  }
  pos = 0;
  ASSERT_EQ(OB_SUCCESS, restored.deserialize(buffer.data(), buffer.size(), pos));
  EXPECT_EQ(source.micro_block_format_version_, restored.micro_block_format_version_);
  int64_t header_pos = 0, version = 0, body_size = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), buffer.size(), header_pos, &version));
  const int64_t length_offset = header_pos;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(buffer.data(), buffer.size(), header_pos, &body_size));
  const int64_t length_bytes = header_pos - length_offset;
  const int64_t removed = serialization::encoded_length_vi64(source.micro_block_format_version_);
  header_pos = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::encode_fixed_bytes_i64(
      buffer.data() + length_offset, length_bytes, header_pos, body_size - removed));
  // A complete frame lacking a mandatory body field must clear a previously valid object.
  restored = source;
  pos = 0;
  EXPECT_EQ(OB_DESERIALIZE_ERROR, restored.deserialize(buffer.data(), buffer.size() - removed, pos));
  EXPECT_EQ(buffer.size() - removed, pos);
  EXPECT_FALSE(restored.is_valid());
  restored.reset();
  ObTableParam invalid(allocator_);
  EXPECT_EQ(OB_INVALID_ARGUMENT, restored.build_table_param(invalid));
}

TEST_F(TestAsyncIndexCompactionInfo, scalar_deletion_description_copy_and_roundtrip)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source, copied;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, schema, source));
  ASSERT_EQ(OB_SUCCESS, copied.assign(source));
  EXPECT_EQ(source.deletion_info_.table_id_, copied.deletion_info_.table_id_);
  std::vector<char> buffer(source.get_serialize_size(), 0);
  int64_t pos = 0;
  ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), pos));
  pos = 0;
  ASSERT_EQ(OB_SUCCESS, copied.deserialize(buffer.data(), buffer.size(), pos));
  EXPECT_EQ(buffer.size(), pos);
  EXPECT_TRUE(copied.has_deletion_info());
  EXPECT_EQ(OB_SUCCESS, copied.validate(schema));
}

TEST_F(TestAsyncIndexCompactionInfo, ivf_parameters_roundtrip_all_distances_and_cluster_boundaries)
{
  for (int64_t distance = share::VIDA_L2; distance < share::VIDA_MAX; ++distance) {
    for (const int64_t cluster : {share::ObVectorIndexParam::MIN_DISK_BBQ_CLUSTER_SIZE,
                                 share::ObVectorIndexParam::MAX_DISK_BBQ_CLUSTER_SIZE}) {
      ObStorageSchema schema;
      ObAsyncIndexCompactionInfo source, decoded;
      ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL, schema, source));
      source.ivf_info_.dist_algorithm_ = static_cast<share::ObVectorIndexDistAlgorithm>(distance);
      source.ivf_info_.cluster_size_ = cluster;
      ASSERT_TRUE(source.is_valid());
      std::vector<char> buffer(source.get_serialize_size(), 0);
      int64_t pos = 0;
      ASSERT_EQ(OB_SUCCESS, source.serialize(buffer.data(), buffer.size(), pos));
      ASSERT_EQ(buffer.size(), pos);
      pos = 0;
      ASSERT_EQ(OB_SUCCESS, decoded.deserialize(buffer.data(), buffer.size(), pos));
      EXPECT_EQ(distance, decoded.ivf_info_.dist_algorithm_);
      EXPECT_EQ(cluster, decoded.ivf_info_.cluster_size_);
      EXPECT_EQ(128, decoded.ivf_info_.vector_dim_);
      EXPECT_FALSE(decoded.inverted_row_desc_.is_valid());
    }
  }
}

TEST_F(TestAsyncIndexCompactionInfo, ivf_invalid_parameters_are_rejected)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL, schema, source));
  const ObAsyncIvfCompactionInfo valid = source.ivf_info_;
  for (int field = 0; field < 7; ++field) {
    source.ivf_info_ = valid;
    switch (field) {
      case 0: source.ivf_info_.index_table_id_ = OB_INVALID_ID; break;
      case 1: source.ivf_info_.index_table_id_ = 0; break;
      case 2: source.ivf_info_.vector_dim_ = 0; break;
      case 3: source.ivf_info_.vector_dim_ = INT32_MAX; break;
      case 4: source.ivf_info_.dist_algorithm_ = share::VIDA_MAX; break;
      case 5: source.ivf_info_.cluster_size_ = share::ObVectorIndexParam::MIN_DISK_BBQ_CLUSTER_SIZE - 1; break;
      case 6: source.ivf_info_.cluster_size_ = share::ObVectorIndexParam::MAX_DISK_BBQ_CLUSTER_SIZE + 1; break;
    }
    EXPECT_FALSE(source.is_valid());
    char buffer[1024] = {};
    int64_t pos = 0;
    EXPECT_EQ(OB_INVALID_ARGUMENT, source.serialize(buffer, sizeof(buffer), pos));
    EXPECT_EQ(serialization::encoded_length_vi64(1)
        + serialization::OB_SERIALIZE_SIZE_NEED_BYTES, pos);
  }
}

TEST_F(TestAsyncIndexCompactionInfo, incomplete_ivf_frame_is_not_an_empty_execution_description)
{
  ObStorageSchema schema;
  ObAsyncIndexCompactionInfo source;
  ASSERT_NO_FATAL_FAILURE(prepare_info(INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL, schema, source));
  // Build a syntactically complete IVF frame with its mandatory cluster_size
  // missing. The following Delete frame must not be consumed as IVF data.
  std::vector<char> ivf(source.ivf_info_.get_serialize_size(), 0);
  int64_t size = 0;
  ASSERT_EQ(OB_SUCCESS, source.ivf_info_.serialize(ivf.data(), ivf.size(), size));
  int64_t pos = 0, version = 0, body = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(ivf.data(), size, pos, &version));
  const int64_t length_offset = pos;
  ASSERT_EQ(OB_SUCCESS, serialization::decode_vi64(ivf.data(), size, pos, &body));
  const int64_t length_bytes = pos - length_offset;
  const int64_t removed = serialization::encoded_length_vi64(source.ivf_info_.cluster_size_);
  int64_t header_pos = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::encode_fixed_bytes_i64(
      ivf.data() + length_offset, length_bytes, header_pos, body - removed));
  const int64_t short_size = size - removed;
  const int64_t outer_body = serialization::encoded_length_vi64(source.physical_index_type_)
      + serialization::encoded_length_bool(source.contain_deletion_info_)
      + short_size + source.deletion_info_.get_serialize_size();
  std::vector<char> buffer(source.get_serialize_size(), 0);
  pos = 0;
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, 1));
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, outer_body));
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), buffer.size(), pos, source.physical_index_type_));
  ASSERT_EQ(OB_SUCCESS, serialization::encode_bool(buffer.data(), buffer.size(), pos, source.contain_deletion_info_));
  MEMCPY(buffer.data() + pos, ivf.data(), short_size);
  pos += short_size;
  ASSERT_EQ(OB_SUCCESS, source.deletion_info_.serialize(buffer.data(), buffer.size(), pos));
  const int64_t encoded_size = pos;
  ObAsyncIndexCompactionInfo decoded;
  pos = 0;
  EXPECT_EQ(OB_DESERIALIZE_ERROR, decoded.deserialize(buffer.data(), encoded_size, pos));
  EXPECT_FALSE(decoded.is_valid());
  EXPECT_FALSE(decoded.deletion_info_.is_valid());
}

TEST_F(TestAsyncIndexCompactionInfo, medium_and_inc_major_tail_copy_and_record_boundaries)
{
  for (const bool incremental : {false, true}) {
    for (const auto type : {INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, INDEX_TYPE_ASYNC_SEARCH_DATA_INDEX_LOCAL,
                           INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_INDEX_LOCAL,
                           INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_PHRASE_INDEX_LOCAL, INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL}) {
      ObMediumCompactionInfo medium(allocator_);
      ASSERT_NO_FATAL_FAILURE(prepare_medium(type, incremental, medium));
      const int64_t size = medium.get_serialize_size();
      std::vector<char> buffer(size * 2, 0);
      int64_t pos = 0;
      ASSERT_EQ(OB_SUCCESS, medium.serialize(buffer.data(), buffer.size(), pos));
      ASSERT_EQ(size, pos);
      ASSERT_EQ(OB_SUCCESS, medium.serialize(buffer.data(), buffer.size(), pos));
      ASSERT_EQ(size * 2, pos);
      ObMediumCompactionInfo first, second, copied;
      pos = 0;
      ASSERT_EQ(OB_SUCCESS, first.deserialize(allocator_, buffer.data(), buffer.size(), pos));
      ASSERT_EQ(size, pos);
      ASSERT_EQ(OB_SUCCESS, second.deserialize(allocator_, buffer.data(), buffer.size(), pos));
      ASSERT_EQ(size * 2, pos);
      ASSERT_TRUE(first.contain_async_index_compaction_info_);
      ASSERT_EQ(OB_SUCCESS, copied.assign(allocator_, first));
      first.reset();
      second.reset();
      medium.reset();
      MEMSET(buffer.data(), 0, buffer.size());
      EXPECT_TRUE(copied.is_valid());
      EXPECT_EQ(incremental, copied.is_inc_major_compaction());
      EXPECT_EQ(incremental ? 100 : 0, copied.merge_base_version_);
      EXPECT_EQ(OB_SUCCESS, copied.async_index_compaction_info_.validate(copied.storage_schema_));
      EXPECT_EQ(!incremental, copied.async_index_compaction_info_.has_deletion_info());
      if (incremental) {
        EXPECT_FALSE(copied.async_index_compaction_info_.deletion_info_.is_valid());
      } else {
        ObTableParam table_param(allocator_);
        EXPECT_EQ(OB_SUCCESS, copied.async_index_compaction_info_.deletion_info_.build_table_param(table_param));
      }
    }
  }
}

TEST_F(TestAsyncIndexCompactionInfo, absent_deletion_payload_clears_previous_full_merge_description)
{
  for (const auto type : {INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL,
                         INDEX_TYPE_ASYNC_SEARCH_DATA_INDEX_LOCAL, INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL}) {
    ObStorageSchema full_schema, incremental_schema;
    ObAsyncIndexCompactionInfo full, incremental, reused;
    ASSERT_NO_FATAL_FAILURE(prepare_info(type, full_schema, full));
    ASSERT_NO_FATAL_FAILURE(prepare_info(type, incremental_schema, incremental, false, false));
    EXPECT_LT(incremental.get_serialize_size(), full.get_serialize_size());
    ASSERT_EQ(OB_SUCCESS, reused.assign(full));
    ASSERT_EQ(OB_SUCCESS, reused.assign(incremental));
    EXPECT_FALSE(reused.has_deletion_info());
    EXPECT_FALSE(reused.deletion_info_.is_valid());
    ASSERT_EQ(OB_SUCCESS, reused.assign(full));
    std::vector<char> buffer(incremental.get_serialize_size(), 0);
    int64_t pos = 0;
    ASSERT_EQ(OB_SUCCESS, incremental.serialize(buffer.data(), buffer.size(), pos));
    pos = 0;
    ASSERT_EQ(OB_SUCCESS, reused.deserialize(buffer.data(), buffer.size(), pos));
    EXPECT_EQ(buffer.size(), pos);
    EXPECT_FALSE(reused.has_deletion_info());
    EXPECT_FALSE(reused.deletion_info_.is_valid());
    EXPECT_EQ(OB_SUCCESS, reused.validate(incremental_schema));
  }
}

TEST_F(TestAsyncIndexCompactionInfo, medium_presence_requires_complete_description)
{
  ObMediumCompactionInfo medium(allocator_);
  ASSERT_NO_FATAL_FAILURE(prepare_medium(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, false, medium));
  std::vector<char> buffer(medium.get_serialize_size(), 0);
  int64_t pos = 0;
  ASSERT_EQ(OB_SUCCESS, medium.serialize(buffer.data(), buffer.size(), pos));
  const int64_t tail_begin = pos - medium.async_index_compaction_info_.get_serialize_size();
  for (int64_t length = tail_begin; length < buffer.size(); ++length) {
    ObMediumCompactionInfo restored;
    int64_t read_pos = 0;
    EXPECT_NE(OB_SUCCESS, restored.deserialize(allocator_, buffer.data(), length, read_pos));
    EXPECT_FALSE(restored.is_valid());
    EXPECT_FALSE(restored.contain_async_index_compaction_info_);
    EXPECT_FALSE(restored.async_index_compaction_info_.deletion_info_.is_valid());
  }
}

TEST_F(TestAsyncIndexCompactionInfo, ordinary_plan_without_payload_clears_previous_description)
{
  ObMediumCompactionInfo ordinary(allocator_), async(allocator_), reused;
  ObTableSchema schema;
  ASSERT_NO_FATAL_FAILURE(prepare_schema(INDEX_TYPE_ASYNC_DELETE_INDEX_LOCAL, schema));
  ASSERT_EQ(OB_SUCCESS, ordinary.storage_schema_.init(allocator_, schema, lib::Worker::CompatMode::MYSQL));
  ordinary.compaction_type_ = ObMediumCompactionInfo::MEDIUM_COMPACTION;
  ordinary.medium_snapshot_ = 200;
  ordinary.last_medium_snapshot_ = 100;
  ordinary.data_version_ = DATA_CURRENT_VERSION;
  ASSERT_TRUE(ordinary.is_valid());
  ASSERT_FALSE(ordinary.contain_async_index_compaction_info_);
  ASSERT_NO_FATAL_FAILURE(prepare_medium(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, false, async));
  ASSERT_EQ(OB_SUCCESS, reused.assign(allocator_, async));
  reused.reset();
  std::vector<char> buffer(ordinary.get_serialize_size(), 0);
  int64_t pos = 0;
  ASSERT_EQ(OB_SUCCESS, ordinary.serialize(buffer.data(), buffer.size(), pos));
  pos = 0;
  ASSERT_EQ(OB_SUCCESS, reused.deserialize(allocator_, buffer.data(), buffer.size(), pos));
  EXPECT_EQ(buffer.size(), pos);
  EXPECT_TRUE(reused.is_valid());
  EXPECT_FALSE(reused.contain_async_index_compaction_info_);
  EXPECT_FALSE(reused.async_index_compaction_info_.is_valid());
  EXPECT_FALSE(reused.async_index_compaction_info_.deletion_info_.is_valid());
}

TEST_F(TestAsyncIndexCompactionInfo, mds_batch_clears_decoded_items_when_later_description_header_fails)
{
  ObMediumCompactionInfo medium(allocator_);
  ASSERT_NO_FATAL_FAILURE(prepare_medium(INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL, false, medium));
  ObTabletMediumCompactionInfoMdsArg batch, restored;
  batch.ls_id_ = share::ObLSID(1001);
  ASSERT_EQ(OB_SUCCESS, batch.add_item(ObTabletID(200001), medium));
  ASSERT_EQ(OB_SUCCESS, batch.add_item(ObTabletID(200002), medium));
  std::vector<char> buffer(batch.get_serialize_size(), 0);
  int64_t size = 0;
  ASSERT_EQ(OB_SUCCESS, batch.serialize(buffer.data(), buffer.size(), size));
  int64_t pos = size - medium.async_index_compaction_info_.get_serialize_size();
  ASSERT_EQ(OB_SUCCESS, serialization::encode_vi64(buffer.data(), size, pos, 2));
  pos = 0;
  EXPECT_EQ(OB_NOT_SUPPORTED, restored.deserialize(buffer.data(), size, pos));
  EXPECT_EQ(size, pos);
  EXPECT_EQ(0, restored.get_tablet_count());
  EXPECT_FALSE(restored.is_valid());
}

TEST_F(TestAsyncIndexCompactionInfo, mds_batch_owns_each_tablets_execution_description)
{
  ObTabletMediumCompactionInfoMdsArg batch;
  batch.ls_id_ = share::ObLSID(1001);
  const ObIndexType types[] = {INDEX_TYPE_ASYNC_FTS_INDEX_LOCAL,
      INDEX_TYPE_ASYNC_SEARCH_TEXT_MATCH_PHRASE_INDEX_LOCAL, INDEX_TYPE_ASYNC_IVF_INDEX_LOCAL};
  for (int64_t i = 0; i < ARRAYSIZEOF(types); ++i) {
    ObMediumCompactionInfo medium(allocator_);
    ASSERT_NO_FATAL_FAILURE(prepare_medium(types[i], 0 != i, medium));
    if (medium.async_index_compaction_info_.has_deletion_info()) {
      medium.async_index_compaction_info_.deletion_info_.tablet_id_ = ObTabletID(90001 + i);
    }
    ASSERT_EQ(OB_SUCCESS, batch.add_item(ObTabletID(200001 + i), medium));
  }
  ASSERT_TRUE(batch.is_valid());
  std::vector<char> buffer(batch.get_serialize_size(), 0);
  int64_t pos = 0;
  ASSERT_EQ(OB_SUCCESS, batch.serialize(buffer.data(), buffer.size(), pos));
  ASSERT_EQ(buffer.size(), pos);
  ObTabletMediumCompactionInfoMdsArg restored;
  pos = 0;
  ASSERT_EQ(OB_SUCCESS, restored.deserialize(buffer.data(), buffer.size(), pos));
  EXPECT_EQ(buffer.size(), pos);
  batch.reset();
  MEMSET(buffer.data(), 0, buffer.size());
  ASSERT_EQ(ARRAYSIZEOF(types), restored.get_tablet_count());
  for (int64_t i = 0; i < restored.get_tablet_count(); ++i) {
    const auto &item = *restored.items_.at(i);
    EXPECT_EQ(ObTabletID(200001 + i), item.tablet_id_);
    EXPECT_EQ(types[i], item.medium_info_.async_index_compaction_info_.physical_index_type_);
    EXPECT_EQ(0 == i, item.medium_info_.async_index_compaction_info_.has_deletion_info());
    if (0 == i) {
      EXPECT_EQ(ObTabletID(90001 + i), item.medium_info_.async_index_compaction_info_.deletion_info_.tablet_id_);
      ObTableParam param(allocator_);
      ASSERT_EQ(OB_SUCCESS, item.medium_info_.async_index_compaction_info_.deletion_info_.build_table_param(param));
    } else {
      EXPECT_FALSE(item.medium_info_.async_index_compaction_info_.deletion_info_.is_valid());
    }
  }
}

} // namespace unittest
} // namespace oceanbase

int main(int argc, char **argv)
{
  oceanbase::common::ObLogger::get_logger().set_file_name("test_async_index_compaction_info.log");
  oceanbase::common::ObLogger::get_logger().set_log_level("WARN");
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
