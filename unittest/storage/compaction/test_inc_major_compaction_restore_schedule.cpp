/**
 * Copyright (C) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#include <gtest/gtest.h>
#include "storage/compaction/ob_medium_compaction_func.h"
#include "storage/compaction/ob_medium_compaction_mgr.h"

namespace oceanbase
{
namespace unittest
{
struct RestoreCompactionStatus
{
  int ret_ = common::OB_SUCCESS;
  int64_t report_scn_ = 0;
  share::ObTabletReplica::ScnStatus status_ = share::ObTabletReplica::SCN_STATUS_IDLE;
  int64_t calls_ = 0;
};

static RestoreCompactionStatus *restore_compaction_status = nullptr;
} // namespace unittest

namespace share
{
// Keep the production restore decision and status wrapper. Replace only the
// inner-table read, which must still gate a plan following an unverified Major.
int ObTabletMetaTableCompactionOperator::get_status(
    const ObTabletCompactionScnInfo &input_info,
    ObTabletCompactionScnInfo &ret_info)
{
  auto *status = unittest::restore_compaction_status;
  if (nullptr == status) {
    ADD_FAILURE() << "unexpected compaction status read";
    return common::OB_ERR_UNEXPECTED;
  }
  ++status->calls_;
  ret_info = input_info;
  ret_info.report_scn_ = status->report_scn_;
  ret_info.status_ = status->status_;
  return status->ret_;
}
} // namespace share

namespace unittest
{
using namespace common;
using namespace compaction;
using namespace share;

class TestIncMajorCompactionRestoreSchedule : public ::testing::Test
{
public:
  void SetUp() override { restore_compaction_status = &status_; }
  void TearDown() override { restore_compaction_status = nullptr; }

  void set_previous_round(const ObMediumCompactionInfo::ObCompactionType type)
  {
    ObExtraMediumInfo previous;
    previous.last_compaction_type_ = type;
    previous.last_medium_scn_ = 100;
    ObSEArray<ObMediumCompactionInfo *, 1> pending;
    ASSERT_EQ(OB_SUCCESS, medium_list_.init(allocator_, previous, pending));
  }

  int decide(const ObMediumCompactionInfo::ObCompactionType type,
      const int64_t frozen_snapshot, bool &schedule)
  {
    return ObMediumCompactionScheduleFunc::decide_standy_tenant_schedule(
        ObLSID(1001), ObTabletID(200001), type, 200 /*schedule_scn*/,
        frozen_snapshot, medium_list_, schedule);
  }

  ObArenaAllocator allocator_;
  ObMediumCompactionInfoList medium_list_;
  RestoreCompactionStatus status_;
};

TEST_F(TestIncMajorCompactionRestoreSchedule, replayed_inc_major_is_admitted_without_schema_or_inner_table_read)
{
  ASSERT_NO_FATAL_FAILURE(set_previous_round(ObMediumCompactionInfo::MEDIUM_COMPACTION));
  for (const auto type : {ObMediumCompactionInfo::MEDIUM_COMPACTION,
                         ObMediumCompactionInfo::INC_MAJOR_COMPACTION}) {
    bool schedule = false;
    ASSERT_EQ(OB_SUCCESS, decide(type, 100 /*frozen_snapshot*/, schedule));
    EXPECT_TRUE(schedule);
  }
  EXPECT_EQ(0, status_.calls_);
}

TEST_F(TestIncMajorCompactionRestoreSchedule, inc_major_waits_for_previous_major_report)
{
  ASSERT_NO_FATAL_FAILURE(set_previous_round(ObMediumCompactionInfo::MAJOR_COMPACTION));
  for (const auto type : {ObMediumCompactionInfo::MEDIUM_COMPACTION,
                         ObMediumCompactionInfo::INC_MAJOR_COMPACTION}) {
    bool schedule = true;
    status_.report_scn_ = 99;
    ASSERT_EQ(OB_SUCCESS, decide(type, 100, schedule));
    EXPECT_FALSE(schedule);
    status_.report_scn_ = 100;
    ASSERT_EQ(OB_SUCCESS, decide(type, 100, schedule));
    EXPECT_TRUE(schedule);
  }
  EXPECT_EQ(4, status_.calls_);
}

TEST_F(TestIncMajorCompactionRestoreSchedule, inc_major_keeps_previous_major_checksum_and_read_failures)
{
  ASSERT_NO_FATAL_FAILURE(set_previous_round(ObMediumCompactionInfo::MAJOR_COMPACTION));
  bool schedule = true;
  status_.report_scn_ = 100;
  status_.status_ = ObTabletReplica::SCN_STATUS_ERROR;
  ASSERT_EQ(OB_SUCCESS, decide(ObMediumCompactionInfo::INC_MAJOR_COMPACTION, 100, schedule));
  EXPECT_FALSE(schedule);
  status_.ret_ = OB_TIMEOUT;
  ASSERT_EQ(OB_TIMEOUT, decide(ObMediumCompactionInfo::INC_MAJOR_COMPACTION, 100, schedule));
  EXPECT_FALSE(schedule);
  EXPECT_EQ(2, status_.calls_);
}

TEST_F(TestIncMajorCompactionRestoreSchedule, already_broadcast_snapshot_needs_no_previous_major_lookup)
{
  ASSERT_NO_FATAL_FAILURE(set_previous_round(ObMediumCompactionInfo::MAJOR_COMPACTION));
  bool schedule = false;
  ASSERT_EQ(OB_SUCCESS, decide(ObMediumCompactionInfo::INC_MAJOR_COMPACTION, 200, schedule));
  EXPECT_TRUE(schedule);
  EXPECT_EQ(0, status_.calls_);
}

TEST_F(TestIncMajorCompactionRestoreSchedule, previous_inc_major_does_not_require_major_report)
{
  ASSERT_NO_FATAL_FAILURE(set_previous_round(ObMediumCompactionInfo::INC_MAJOR_COMPACTION));
  status_.ret_ = OB_TABLE_NOT_EXIST;
  for (const auto type : {ObMediumCompactionInfo::MEDIUM_COMPACTION,
                         ObMediumCompactionInfo::INC_MAJOR_COMPACTION}) {
    bool schedule = false;
    ASSERT_EQ(OB_SUCCESS, decide(type, 100, schedule));
    EXPECT_TRUE(schedule);
  }
  EXPECT_EQ(0, status_.calls_);
}

TEST_F(TestIncMajorCompactionRestoreSchedule, major_still_requires_tenant_broadcast_snapshot)
{
  ASSERT_NO_FATAL_FAILURE(set_previous_round(ObMediumCompactionInfo::MEDIUM_COMPACTION));
  bool schedule = true;
  EXPECT_EQ(OB_ERR_UNEXPECTED, decide(ObMediumCompactionInfo::MAJOR_COMPACTION, 199, schedule));
  EXPECT_FALSE(schedule);
  EXPECT_EQ(OB_SUCCESS, decide(ObMediumCompactionInfo::MAJOR_COMPACTION, 200, schedule));
  EXPECT_TRUE(schedule);
  EXPECT_EQ(0, status_.calls_);
}

TEST_F(TestIncMajorCompactionRestoreSchedule, no_plan_is_not_admitted)
{
  ASSERT_NO_FATAL_FAILURE(set_previous_round(ObMediumCompactionInfo::MEDIUM_COMPACTION));
  bool schedule = true;
  EXPECT_EQ(OB_SUCCESS, decide(ObMediumCompactionInfo::COMPACTION_TYPE_MAX, 200, schedule));
  EXPECT_FALSE(schedule);
  EXPECT_EQ(0, status_.calls_);
}

} // namespace unittest
} // namespace oceanbase

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
