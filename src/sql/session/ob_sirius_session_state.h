/** Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include <memory>

namespace oceanbase
{
namespace sql
{
class ObSQLSessionInfo;

// Nonserialized resources of one live connection. An active statement holds
// its reference until it finishes, even if a disconnect removes ownership.
struct ObSiriusSessionState
{
  static std::shared_ptr<void> get(const ObSQLSessionInfo &owner);
  static int attach(const ObSQLSessionInfo &owner, const std::shared_ptr<void> &candidate,
                    std::shared_ptr<void> &actual);
  static void clear(const ObSQLSessionInfo &owner);
};
} // namespace sql
} // namespace oceanbase
