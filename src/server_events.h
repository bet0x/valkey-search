/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef THIRD_PARTY_SRC_SERVER_EVENT_SUBSCRIPTION_H_
#define THIRD_PARTY_SRC_SERVER_EVENT_SUBSCRIPTION_H_

#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::server_events {

void SubscribeToServerEvents();
void SubscribeToMultiMasterFlush(ValkeyModuleCtx *ctx);
}

#endif  // THIRD_PARTY_SRC_SERVER_EVENT_SUBSCRIPTION_H_
