/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <string>

#include "absl/status/status.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "src/commands/commands.h"
#include "src/commands/ft_create_parser.h"
#include "src/schema_manager.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

// Propagate FT._MMINDEX <op> <clock> <origin> <args>: an FT.CREATE (args: the
// arguments after the command name) or an FT.DROPINDEX (args: the index name)
// of this node of a multi-master server, with its stamp.
void ReplicateMMIndex(ValkeyModuleCtx *ctx, absl::string_view op,
                      const SchemaManager::MMStamp &stamp,
                      ValkeyModuleString **args, int nargs) {
  std::string clock = absl::StrCat(stamp.clock);
  ValkeyModule_Replicate(ctx, kMMIndexCommand.data(), "bbbv", op.data(),
                         op.size(), clock.data(), clock.size(),
                         stamp.origin.data(), stamp.origin.size(), args,
                         static_cast<size_t>(nargs));
}

// FT._MMINDEX CREATE <clock> <origin> <index> <FT.CREATE arguments>
// FT._MMINDEX DROP <clock> <origin> <index>
// Applies an FT.CREATE or an FT.DROPINDEX of a multi-master node with the
// stamp of the node where it started: of the definitions and drops of one name,
// the highest stamp wins on each node. Only from a peer, a primary or a load.
absl::Status FTMMIndexCmd(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                          int argc) {
  if (argc < 5) {
    return absl::InvalidArgumentError(vmsdk::WrongArity(kMMIndexCommand));
  }
  const int flags = ValkeyModule_GetContextFlags(ctx);
  if (!(flags &
        (VALKEYMODULE_CTX_FLAGS_REPLICATED | VALKEYMODULE_CTX_FLAGS_LOADING |
         VALKEYMODULE_CTX_FLAGS_ASYNC_LOADING))) {
    return absl::InvalidArgumentError(
        absl::StrCat(kMMIndexCommand,
                     " is only for the replication of a multi-master node"));
  }
  auto op = vmsdk::ToStringView(argv[1]);
  unsigned long long clock = 0;
  if (ValkeyModule_StringToULongLong(argv[2], &clock) != VALKEYMODULE_OK ||
      clock == 0) {
    return absl::InvalidArgumentError("Invalid multi-master clock");
  }
  SchemaManager::MMStamp stamp{clock,
                               std::string(vmsdk::ToStringView(argv[3]))};
  const int db_num = ValkeyModule_GetSelectedDb(ctx);
  if (absl::EqualsIgnoreCase(op, kMMIndexCreate)) {
    VMSDK_ASSIGN_OR_RETURN(auto index_schema_proto,
                           ParseFTCreateArgs(ctx, argv + 4, argc - 4));
    index_schema_proto.set_db_num(db_num);
    index_schema_proto.set_mm_clock(stamp.clock);
    index_schema_proto.set_mm_origin(stamp.origin);
    VMSDK_RETURN_IF_ERROR(
        SchemaManager::Instance().ApplyMMCreate(ctx, index_schema_proto));
  } else if (absl::EqualsIgnoreCase(op, kMMIndexDrop) && argc == 5) {
    VMSDK_RETURN_IF_ERROR(SchemaManager::Instance().ApplyMMDrop(
        db_num, vmsdk::ToStringView(argv[4]), stamp));
  } else {
    return absl::InvalidArgumentError(
        absl::StrCat("Unknown ", kMMIndexCommand, " operation"));
  }
  ValkeyModule_ReplicateVerbatim(ctx);
  ValkeyModule_ReplyWithSimpleString(ctx, "OK");
  return absl::OkStatus();
}

}  // namespace valkey_search
