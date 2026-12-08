/** Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#include "sql/session/ob_sirius_session_state.h"
#include "sql/session/ob_sql_session_info.h"
#include <atomic>
#include <mutex>

namespace oceanbase
{
namespace sql
{
using namespace common;
namespace
{
struct SnapshotOwnerSlot
{
  const ObSQLSessionInfo *owner = nullptr;
  int64_t created = 0;
  uint64_t tenant = 0;
  uint64_t user = 0;
  std::shared_ptr<void> state;
  bool matches(const ObSQLSessionInfo &s) const
  {
    return owner == &s && created == s.get_sess_create_time() &&
        tenant == s.get_effective_tenant_id() && user == s.get_user_id();
  }
};

struct SiriusSessionResources
{
  std::mutex lock;
  std::atomic<unsigned> active{0};
  SnapshotOwnerSlot slots[64]; // The bridge also limits the total number of live relations.
};

SiriusSessionResources &session_resources()
{
  // Session pools may be destroyed during static shutdown. The lock and empty
  // slot storage must outlive them; each session releases its own resources.
  alignas(SiriusSessionResources) static unsigned char storage[sizeof(SiriusSessionResources)];
  static auto *resources = new (storage) SiriusSessionResources;
  return *resources;
}
}

std::shared_ptr<void> ObSiriusSessionState::get(const ObSQLSessionInfo &owner)
{
  auto &resources = session_resources();
  if (resources.active.load() != 0) {
    std::lock_guard<std::mutex> guard(resources.lock);
    for (const auto &slot : resources.slots) {
      if (slot.matches(owner)) { return slot.state; }
    }
  }
  return {};
}

int ObSiriusSessionState::attach(const ObSQLSessionInfo &owner, const std::shared_ptr<void> &candidate,
                                 std::shared_ptr<void> &actual)
{
  if (!candidate) { return OB_INVALID_ARGUMENT; }
  auto &resources = session_resources();
  std::lock_guard<std::mutex> guard(resources.lock);
  SnapshotOwnerSlot *empty = nullptr;
  for (auto &slot : resources.slots) {
    if (slot.owner == &owner) {
      if (!slot.matches(owner)) { return OB_STATE_NOT_MATCH; }
      actual = slot.state;
      return OB_SUCCESS;
    }
    if (!empty && !slot.owner) { empty = &slot; }
  }
  if (!empty) { return OB_SIZE_OVERFLOW; }
  empty->owner = &owner;
  empty->created = owner.get_sess_create_time();
  empty->tenant = owner.get_effective_tenant_id();
  empty->user = owner.get_user_id();
  actual = empty->state = candidate;
  ++resources.active;
  return OB_SUCCESS;
}

void ObSiriusSessionState::clear(const ObSQLSessionInfo &owner)
{
  auto &resources = session_resources();
  if (resources.active.load() == 0) { return; }
  std::shared_ptr<void> retired;
  {
    std::lock_guard<std::mutex> guard(resources.lock);
    for (auto &slot : resources.slots) {
      if (slot.owner == &owner) {
        retired = std::move(slot.state);
        slot.owner = nullptr;
        --resources.active;
        break;
      }
    }
  }
  // GPU destruction can synchronize a stream. Do it outside the global lock.
}
} // namespace sql
} // namespace oceanbase
