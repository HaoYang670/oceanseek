/**
 * Copyright (c) 2021 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */

#define USING_LOG_PREFIX RS
#include <gmock/gmock.h>
#define private public
#include "observer/net/ob_shared_storage_net_throt_service.h"
namespace oceanbase
{
using namespace common;
using namespace obrpc;

namespace rootserver
{
class TestSSNTService : public testing::Test
{
public:
  TestSSNTService()
  {}
  virtual ~TestSSNTService()
  {}
  virtual void SetUp(){};
  virtual void TearDown(){};
  virtual void TestBody(){};
};

TEST_F(TestSSNTService, obw_floor_prevents_starvation_under_saturation)
{
  constexpr int64_t MiB = 1024L * 1024L;
  constexpr int64_t bucket_limit = 1024L * MiB;
  constexpr int64_t expected_floor = bucket_limit / 16 / 3;
  constexpr int64_t expected_busy = (bucket_limit - expected_floor) / 2;
  const ObTrafficControl::ObStorageKey key(2, 1002, ObStorageInfoType::ALL_ZONE_STORAGE);

  ObSharedStorageNetThrotManager manager;
  ObSSNTValue late_writer;
  ObSSNTValue busy_writer1;
  ObSSNTValue busy_writer2;
  late_writer.predicted_resource_.obw_ = 2 * MiB;
  busy_writer1.predicted_resource_.obw_ = 640 * MiB;
  busy_writer2.predicted_resource_.obw_ = 630 * MiB;
  late_writer.predicted_resource_.ibw_ = 2 * MiB;
  busy_writer1.predicted_resource_.ibw_ = 640 * MiB;
  busy_writer2.predicted_resource_.ibw_ = 630 * MiB;

  ObQuotaPlanMap plan;
  ASSERT_EQ(OB_SUCCESS, plan.create(4, "TestSSNT"));
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(1, 1), key), &late_writer));
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(2, 1), key), &busy_writer1));
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(3, 1), key), &busy_writer2));

  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::obw_, &plan));
  EXPECT_EQ(expected_floor, late_writer.assigned_resource_.obw_);
  EXPECT_EQ(expected_busy, busy_writer1.assigned_resource_.obw_);
  EXPECT_EQ(expected_busy, busy_writer2.assigned_resource_.obw_);
  EXPECT_LE(late_writer.assigned_resource_.obw_ + busy_writer1.assigned_resource_.obw_
                + busy_writer2.assigned_resource_.obw_,
      bucket_limit);
  // Floor must not mutate predicted_resource_.
  EXPECT_EQ(2 * MiB, late_writer.predicted_resource_.obw_);

  // Read bandwidth (ibw) keeps existing behavior without the write floor.
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::ibw_, &plan));
  EXPECT_EQ(2 * MiB, late_writer.assigned_resource_.ibw_);
  EXPECT_EQ(511 * MiB, busy_writer1.assigned_resource_.ibw_);
  EXPECT_EQ(511 * MiB, busy_writer2.assigned_resource_.ibw_);
}

TEST_F(TestSSNTService, obw_floor_continuous_and_cascading_edges)
{
  constexpr int64_t MiB = 1024L * 1024L;
  constexpr int64_t bucket_limit = 1024L * MiB;
  constexpr int64_t floor_3 = bucket_limit / 16 / 3;
  const ObTrafficControl::ObStorageKey key(2, 1002, ObStorageInfoType::ALL_ZONE_STORAGE);

  ObSharedStorageNetThrotManager manager;
  ObSSNTValue n1;
  ObSSNTValue n2;
  ObSSNTValue n3;
  ObQuotaPlanMap plan;
  ASSERT_EQ(OB_SUCCESS, plan.create(4, "TestSSNT"));
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(1, 1), key), &n1));
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(2, 1), key), &n2));
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(3, 1), key), &n3));

  // Monotonic / continuous across total <= B and total > B (no cliff at total == B).
  int64_t prev_n1 = INT64_MAX;
  const int64_t busy_loads[] = {450 * MiB, 480 * MiB, 482 * MiB, 483 * MiB, 510 * MiB, 640 * MiB};
  for (int64_t load : busy_loads) {
    n1.predicted_resource_.obw_ = 2 * MiB;
    n2.predicted_resource_.obw_ = load;
    n3.predicted_resource_.obw_ = load;
    ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::obw_, &plan));
    EXPECT_GE(n1.assigned_resource_.obw_, floor_3) << "load=" << load;
    EXPECT_LE(n1.assigned_resource_.obw_, prev_n1) << "load=" << load;
    EXPECT_LE(n1.assigned_resource_.obw_ + n2.assigned_resource_.obw_ + n3.assigned_resource_.obw_, bucket_limit);
    prev_n1 = n1.assigned_resource_.obw_;
  }
  EXPECT_EQ(floor_3, n1.assigned_resource_.obw_);

  // Cascading floor: pinning n1 drops n2 below floor_3, so both n1 and n2 get floor_3.
  n1.predicted_resource_.obw_ = 2 * MiB;
  n2.predicted_resource_.obw_ = 16 * MiB;
  n3.predicted_resource_.obw_ = 986 * MiB;
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::obw_, &plan));
  EXPECT_EQ(floor_3, n1.assigned_resource_.obw_);
  EXPECT_EQ(floor_3, n2.assigned_resource_.obw_);
  EXPECT_EQ(bucket_limit - 2 * floor_3, n3.assigned_resource_.obw_);

  // Stale endpoint (-1 predicted) retains its old assigned quota; floor uses remaining B.
  ObSSNTValue stale;
  stale.predicted_resource_.obw_ = -1;
  stale.assigned_resource_.obw_ = 100 * MiB;
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(4, 1), key), &stale));
  n1.predicted_resource_.obw_ = 2 * MiB;
  n2.predicted_resource_.obw_ = 640 * MiB;
  n3.predicted_resource_.obw_ = 630 * MiB;
  constexpr int64_t rem_budget = bucket_limit - 100 * MiB;
  constexpr int64_t floor_after_stale = rem_budget / 16 / 3;
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::obw_, &plan));
  EXPECT_EQ(100 * MiB, stale.assigned_resource_.obw_);
  EXPECT_EQ(floor_after_stale, n1.assigned_resource_.obw_);
  EXPECT_EQ((rem_budget - floor_after_stale) / 2, n2.assigned_resource_.obw_);
  EXPECT_EQ((rem_budget - floor_after_stale) / 2, n3.assigned_resource_.obw_);
  EXPECT_LE(stale.assigned_resource_.obw_ + n1.assigned_resource_.obw_ + n2.assigned_resource_.obw_
                + n3.assigned_resource_.obw_,
      bucket_limit);

  // Missing prediction with no prior assigned quota (-1 / -1) must be excluded
  // from valid_count so it neither dilutes the floor nor leaks budget.
  ObSSNTValue uninitialized;
  uninitialized.predicted_resource_.obw_ = -1;
  uninitialized.assigned_resource_.obw_ = -1;
  ASSERT_EQ(OB_SUCCESS, plan.set_refactored(ObSSNTKey(ObAddr(5, 1), key), &uninitialized));
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::obw_, &plan));
  EXPECT_EQ(-1, uninitialized.assigned_resource_.obw_);
  EXPECT_EQ(100 * MiB, stale.assigned_resource_.obw_);
  EXPECT_EQ(floor_after_stale, n1.assigned_resource_.obw_);
  EXPECT_EQ((rem_budget - floor_after_stale) / 2, n2.assigned_resource_.obw_);
  EXPECT_EQ((rem_budget - floor_after_stale) / 2, n3.assigned_resource_.obw_);

  // Unlimited bucket (INT64_MAX) must not overflow.
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(INT64_MAX, &ObSSNTResource::obw_, &plan));
  EXPECT_GT(n1.assigned_resource_.obw_, 0);
  EXPECT_EQ(100 * MiB, stale.assigned_resource_.obw_);
  EXPECT_EQ(-1, uninitialized.assigned_resource_.obw_);

  // Sum of predictions exceeding INT64_MAX must saturate safely without signed overflow
  // and still pin the low-demand node to min_bw_floor.
  n1.predicted_resource_.obw_ = 2 * MiB;
  n2.predicted_resource_.obw_ = INT64_MAX / 2 + 1024;
  n3.predicted_resource_.obw_ = INT64_MAX / 2 + 1024;
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::obw_, &plan));
  EXPECT_EQ(floor_after_stale, n1.assigned_resource_.obw_);
  EXPECT_EQ((rem_budget - floor_after_stale) / 2, n2.assigned_resource_.obw_);
  EXPECT_EQ((rem_budget - floor_after_stale) / 2, n3.assigned_resource_.obw_);
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(INT64_MAX, &ObSSNTResource::obw_, &plan));
  const int64_t max_rem_budget = INT64_MAX - 100 * MiB;
  const int64_t max_floor = max_rem_budget / 16 / 3;
  EXPECT_EQ(max_floor, n1.assigned_resource_.obw_);
  EXPECT_EQ((max_rem_budget - max_floor) / 2, n2.assigned_resource_.obw_);
  EXPECT_EQ((max_rem_budget - max_floor) / 2, n3.assigned_resource_.obw_);

  // 9-node cluster on a 1 GiB/s bucket: floor = B / 16 / 9 (~7.11 MiB/s).
  ObQuotaPlanMap plan_9;
  ASSERT_EQ(OB_SUCCESS, plan_9.create(16, "TestSSNT9"));
  ObSSNTValue nodes_9[9];
  nodes_9[0].predicted_resource_.obw_ = 2 * MiB;
  for (int i = 1; i < 9; ++i) {
    nodes_9[i].predicted_resource_.obw_ = 200 * MiB;
  }
  for (int i = 0; i < 9; ++i) {
    ASSERT_EQ(OB_SUCCESS, plan_9.set_refactored(ObSSNTKey(ObAddr(10 + i, 1), key), &nodes_9[i]));
  }
  constexpr int64_t floor_9 = bucket_limit / 16 / 9;
  constexpr int64_t busy_9 = (bucket_limit - floor_9) / 8;
  ASSERT_EQ(OB_SUCCESS, manager.cal_bw_quota(bucket_limit, &ObSSNTResource::obw_, &plan_9));
  EXPECT_EQ(floor_9, nodes_9[0].assigned_resource_.obw_);
  int64_t total_9 = nodes_9[0].assigned_resource_.obw_;
  for (int i = 1; i < 9; ++i) {
    EXPECT_EQ(busy_9, nodes_9[i].assigned_resource_.obw_);
    total_9 += nodes_9[i].assigned_resource_.obw_;
  }
  EXPECT_LE(total_9, bucket_limit);
}

TEST_F(TestSSNTService, SSNT_service_test)
{
  int ret = OB_SUCCESS;
  ObSharedStorageNetThrotManager ssntm;
  ret = ssntm.init();
  EXPECT_EQ(ret, OB_SUCCESS);
  // register service
  int64_t time = ObTimeUtil::current_time();
  int64_t expire_time = time + 10 * 3L * 1000L * 1000L;

  ObAddr addr1(1, 1);
  common::ObSEArray<ObTrafficControl::ObStorageKey, 1> storage_ids_1;
  storage_ids_1.push_back(ObTrafficControl::ObStorageKey(1, 1, ObStorageInfoType::ALL_ZONE_STORAGE));
  storage_ids_1.push_back(ObTrafficControl::ObStorageKey(1, 2, ObStorageInfoType::ALL_ZONE_STORAGE));
  storage_ids_1.push_back(ObTrafficControl::ObStorageKey(2, 1, ObStorageInfoType::ALL_ZONE_STORAGE));
  storage_ids_1.push_back(ObTrafficControl::ObStorageKey(2, 2, ObStorageInfoType::ALL_ZONE_STORAGE));
  ObSSNTEndpointArg arg1(addr1, storage_ids_1, expire_time);
  ret = ssntm.register_endpoint(arg1);
  // register_endpoint second time
  ret = ssntm.register_endpoint(arg1);
  EXPECT_EQ(ret, OB_SUCCESS);
  // get endpoint value
  ObEndpointInfos infos;
  ret = ssntm.endpoint_infos_map_.get_refactored(addr1, infos);
  LOG_WARN("register endpoint1", K(addr1), K(infos));
  EXPECT_EQ(ret, OB_SUCCESS);
  EXPECT_EQ(infos.expire_time_, expire_time);
  ObSharedDeviceResourceArray predicted_resource;
  ObTrafficControl::ObStorageKey key[4];
  key[0] = ObTrafficControl::ObTrafficControl::ObStorageKey(1, 1, ObStorageInfoType::ALL_ZONE_STORAGE);
  key[1] = ObTrafficControl::ObTrafficControl::ObStorageKey(1, 2, ObStorageInfoType::ALL_ZONE_STORAGE);
  key[2] = ObTrafficControl::ObTrafficControl::ObStorageKey(2, 1, ObStorageInfoType::ALL_ZONE_STORAGE);
  key[3] = ObTrafficControl::ObTrafficControl::ObStorageKey(2, 2, ObStorageInfoType::ALL_ZONE_STORAGE);

  for (int i = 0; i < ResourceType::ResourceTypeCnt; ++i) {
    for (int j = 0; j < 4; ++j) {
      ObSharedDeviceResource rsc(key[j], static_cast<obrpc::ResourceType>(i), (i + 1) * 10 * (j + 1));
      predicted_resource.array_.push_back(rsc);
    }
  }

  ret = ssntm.register_or_update_predict_resource(addr1, &predicted_resource, expire_time);
  EXPECT_EQ(ret, OB_SUCCESS);
  ObQuotaPlanMap *quota_ptr1 = nullptr;
  ObQuotaPlanMap *quota_ptr2 = nullptr;
  ret = ssntm.bucket_throt_map_.get_refactored(
      ObTrafficControl::ObStorageKey(1, 1, ObStorageInfoType::ALL_ZONE_STORAGE), quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.bucket_throt_map_.get_refactored(
      ObTrafficControl::ObStorageKey(1, 2, ObStorageInfoType::ALL_ZONE_STORAGE), quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  int64_t max_iops = 1000;
  int64_t max_bandwidth = 1000;
  ObSSNTKey ssntkey[6];
  ObSSNTValue *ssntvalue[6];
  ssntkey[0] = ObSSNTKey(addr1, key[0]);
  ssntkey[1] = ObSSNTKey(addr1, key[1]);
  ssntkey[2] = ObSSNTKey(addr1, key[2]);
  ssntkey[3] = ObSSNTKey(addr1, key[3]);

  ret = ssntm.cal_iops_quota(max_iops, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_iops_quota(max_iops, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::obw_, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::obw_, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::ibw_, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::ibw_, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_iops_quota(max_bandwidth, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_iops_quota(max_bandwidth, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);

  quota_ptr1->get_refactored(ssntkey[0], ssntvalue[0]);
  quota_ptr2->get_refactored(ssntkey[1], ssntvalue[2]);

  EXPECT_EQ(ssntvalue[0]->assigned_resource_.ops_, 490);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.ips_, 510);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.iops_, 1000);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.obw_, 1000);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.ibw_, 1000);
  // for (int i = 0; i < 2; ++i) {
  //   LOG_WARN("key1 assigned_resource", K(ssntkey[i]), K(*(ssntvalue[i])));
  // }

  // for (auto it = ssntm.bucket_throt_map_.begin(); it != ssntm.bucket_throt_map_.end(); ++it) {
  //   for (auto it2 = it->second->begin(); it2 != it->second->end(); ++it2) {
  //     LOG_WARN("bucket_throt_map_ have", K(it->first), K(it2->first), K(*(it2->second)));
  //   }
  // }
  LOG_WARN("before clear", K(ssntm.endpoint_infos_map_.size()), K(ssntm.bucket_throt_map_.size()));

  ObAddr addr2(2, 2);
  common::ObSEArray<ObTrafficControl::ObStorageKey, 1> storage_ids_2;
  storage_ids_2.push_back(ObTrafficControl::ObStorageKey(1, 1, ObStorageInfoType::ALL_ZONE_STORAGE));
  storage_ids_2.push_back(ObTrafficControl::ObStorageKey(1, 2, ObStorageInfoType::ALL_ZONE_STORAGE));
  storage_ids_2.push_back(ObTrafficControl::ObStorageKey(2, 1, ObStorageInfoType::ALL_ZONE_STORAGE));
  storage_ids_2.push_back(ObTrafficControl::ObStorageKey(2, 2, ObStorageInfoType::ALL_ZONE_STORAGE));
  ObSSNTEndpointArg arg2(addr2, storage_ids_2, expire_time);
  ret = ssntm.register_endpoint(arg2);
  ObSharedDeviceResourceArray predicted_resource_2;
  ObTrafficControl::ObStorageKey key2 = ObTrafficControl::ObTrafficControl::ObStorageKey(1, 1, ObStorageInfoType::ALL_ZONE_STORAGE);
  ObTrafficControl::ObStorageKey key2_2 = ObTrafficControl::ObTrafficControl::ObStorageKey(1, 2, ObStorageInfoType::ALL_ZONE_STORAGE);
  for (int i = 0; i < ResourceType::ResourceTypeCnt; ++i) {
    ObSharedDeviceResource rsc;
    ObSharedDeviceResource rsc2;
    if (ResourceType::ResourceTypeCnt == 2) {
      rsc = ObSharedDeviceResource(key2, static_cast<obrpc::ResourceType>(i), 2000);
      rsc2 = ObSharedDeviceResource(key2_2, static_cast<obrpc::ResourceType>(i), 200);
    } else {
      rsc = ObSharedDeviceResource(key2, static_cast<obrpc::ResourceType>(i), 1000);
      rsc2 = ObSharedDeviceResource(key2_2, static_cast<obrpc::ResourceType>(i), 10);
    }
    predicted_resource_2.array_.push_back(rsc);
    predicted_resource_2.array_.push_back(rsc2);
  }
  ret = ssntm.register_or_update_predict_resource(addr2, &predicted_resource_2, expire_time);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.bucket_throt_map_.get_refactored(
      ObTrafficControl::ObStorageKey(1, 1, ObStorageInfoType::ALL_ZONE_STORAGE), quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.bucket_throt_map_.get_refactored(
      ObTrafficControl::ObStorageKey(1, 2, ObStorageInfoType::ALL_ZONE_STORAGE), quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_iops_quota(max_iops, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_iops_quota(max_iops, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::obw_, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::obw_, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::ibw_, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_bw_quota(max_bandwidth, &ObSSNTResource::ibw_, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_iops_quota(max_bandwidth, quota_ptr1);
  EXPECT_EQ(ret, OB_SUCCESS);
  ret = ssntm.cal_iops_quota(max_bandwidth, quota_ptr2);
  EXPECT_EQ(ret, OB_SUCCESS);

  ssntkey[4] = ObSSNTKey(addr2, key2);
  ssntkey[5] = ObSSNTKey(addr2, key2_2);

  // quota_ptr1 (1, 1), quota_ptr2 (1, 2)
  quota_ptr1->get_refactored(ssntkey[0], ssntvalue[0]);
  quota_ptr2->get_refactored(ssntkey[1], ssntvalue[1]);
  quota_ptr1->get_refactored(ssntkey[2], ssntvalue[2]);
  quota_ptr2->get_refactored(ssntkey[3], ssntvalue[3]);
  quota_ptr1->get_refactored(ssntkey[4], ssntvalue[4]);
  quota_ptr2->get_refactored(ssntkey[5], ssntvalue[5]);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.ops_, 250);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.ips_, 270);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.iops_, 520);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.obw_, 535);
  EXPECT_EQ(ssntvalue[0]->assigned_resource_.ibw_, 545);

  EXPECT_EQ(ssntvalue[1]->assigned_resource_.ops_, 250);
  EXPECT_EQ(ssntvalue[1]->assigned_resource_.ips_, 270);
  EXPECT_EQ(ssntvalue[1]->assigned_resource_.iops_, 520);
  EXPECT_EQ(ssntvalue[1]->assigned_resource_.obw_, 535);
  EXPECT_EQ(ssntvalue[1]->assigned_resource_.ibw_, 545);

  for (int i = 0; i < 2; ++i) {
    LOG_WARN("key2 assigned_resource", K(ssntkey[i]), K(*(ssntvalue[i])));
  }

  // test for clear expired endpoint
  LOG_WARN("before clear", K(ssntm.endpoint_infos_map_.size()), K(ssntm.bucket_throt_map_.size()));
  sleep(40);
  ssntm.clear_expired_infos();
  LOG_WARN("after clear", K(ssntm.endpoint_infos_map_.size()), K(ssntm.bucket_throt_map_.size()));
  ssntm.destroy();
}

}  // namespace rootserver
}  // namespace oceanbase

int main(int argc, char **argv)
{
  oceanbase::common::ObLogger::get_logger().set_log_level("INFO");
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
#undef private