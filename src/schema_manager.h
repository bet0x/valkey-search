/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_SCHEMA_MANAGER_H_
#define VALKEYSEARCH_SRC_SCHEMA_MANAGER_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/index_schema.pb.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

namespace coordinator {
class ObjName;
}

constexpr absl::string_view kSchemaManagerMetadataTypeName{"vs_index_schema"};
// Enum for attribute metrics
enum class AttributeType : std::uint8_t { ALL, TEXT, TAG, NUMERIC, VECTOR };

class SchemaManager {
 public:
  SchemaManager(ValkeyModuleCtx *ctx,
                absl::AnyInvocable<void()> server_events_subscriber_callback,
                vmsdk::ThreadPool *mutations_thread_pool,
                bool coordinator_enabled);
  ~SchemaManager() = default;
  SchemaManager(const SchemaManager &) = delete;
  SchemaManager &operator=(const SchemaManager &) = delete;

  absl::StatusOr<valkey_search::coordinator::IndexFingerprintVersion>
  CreateIndexSchema(ValkeyModuleCtx *ctx,
                    const data_model::IndexSchema &index_schema_proto)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status ImportIndexSchema(std::shared_ptr<IndexSchema> index_schema)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status RemoveIndexSchema(int db_num, absl::string_view name)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::StatusOr<std::shared_ptr<IndexSchema>> GetIndexSchema(
      int db_num, absl::string_view name) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::flat_hash_set<std::string> GetIndexSchemasInDB(int db_num) const;
  // TODO Investigate storing aggregated counters to optimize stats
  // generation.
  uint64_t GetNumberOfIndexSchemas() const;
  uint64_t GetNumberOfAttributes() const;
  uint64_t GetNumberOfTextAttributes() const;
  uint64_t GetNumberOfTagAttributes() const;
  uint64_t GetNumberOfNumericAttributes() const;
  uint64_t GetNumberOfVectorAttributes() const;
  uint64_t GetAttributeCountByType(AttributeType type) const;
  uint64_t GetCorpusNumTextItems() const;

  uint64_t GetTotalIndexedDocuments() const;

  bool IsIndexingInProgress() const;
  IndexSchema::Stats::ResultCnt<uint64_t> AccumulateIndexSchemaResults(
      absl::AnyInvocable<const IndexSchema::Stats::ResultCnt<
          std::atomic<uint64_t>> &(const IndexSchema::Stats &) const>
          get_result_cnt_func) const;

  // An empty dbnum means every database was flushed.
  void OnFlushDBEnded(ValkeyModuleCtx *ctx, std::optional<int> dbnum);
  void OnSwapDB(ValkeyModuleSwapDbInfo *swap_db_info);

  void OnLoadingEnded(ValkeyModuleCtx *ctx)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  void OnReplicationLoadStart(ValkeyModuleCtx *ctx);
  void OnLoadingFailed(ValkeyModuleCtx *ctx)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  void PerformBackfill(ValkeyModuleCtx *ctx, uint32_t batch_size)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  void OnFlushEndDBCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                            uint64_t subevent, void *data)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  void OnLoadingCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                         uint64_t subevent, void *data);

  void OnServerCronCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                            uint64_t subevent, void *data);
  // pthread_atfork prepare hook: applies every index's multi/exec queue so the
  // snapshot does not copy an index that is missing a small group (#1651).
  static void AtFork() ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  void OnShutdownCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                          uint64_t subevent, void *data)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  void PopulateFingerprintVersionFromMetadata(int db_num,
                                              absl::string_view name,
                                              uint64_t fingerprint,
                                              uint32_t version);

  static void InitInstance(std::unique_ptr<SchemaManager> instance);
  static SchemaManager &Instance();

  absl::Status LoadIndex(ValkeyModuleCtx *ctx,
                         std::unique_ptr<data_model::RDBSection> section,
                         SupplementalContentIter &&supplemental_iter);
  absl::Status SaveIndexes(ValkeyModuleCtx *ctx, SafeRDB *rdb, int when);
  static absl::StatusOr<uint64_t> ComputeFingerprint(
      const google::protobuf::Any &metadata);
  static absl::Status ValidateMetadata(absl::string_view encoded_id,
                                       const google::protobuf::Any &metadata);
  absl::StatusOr<vmsdk::ValkeyVersion> GetMinVersion() const;

  absl::Status ShowIndexSchemas(ValkeyModuleCtx *ctx,
                                vmsdk::ArgsIterator &itr) const;

  // Multi-master: the write clock and origin ID of an FT.CREATE or an
  // FT.DROPINDEX. The higher clock wins, the higher origin ID wins a tie.
  struct MMStamp {
    uint64_t clock{0};
    std::string origin;
    bool operator<(const MMStamp &other) const {
      return std::tie(clock, origin) < std::tie(other.clock, other.origin);
    }
  };
  static std::optional<MMStamp> LocalMMStamp(ValkeyModuleCtx *ctx);
  absl::Status ApplyMMCreate(ValkeyModuleCtx *ctx,
                             const data_model::IndexSchema &index_schema_proto)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status ApplyMMDrop(int db_num, absl::string_view name,
                           const MMStamp &stamp)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  void RecordMMDrop(int db_num, absl::string_view name, const MMStamp &stamp)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  void ClearMMDrop(int db_num, absl::string_view name)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  void OnMultiMasterFlush(ValkeyModuleCtx *ctx, uint64_t subevent,
                          const ValkeyModuleMultiMasterFlushInfo *info)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

 private:
  absl::Status RemoveAll()
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  absl::AnyInvocable<void()> server_events_subscriber_callback_;
  bool is_subscribed_to_server_events_ = false;
  vmsdk::ThreadPool *mutations_thread_pool_;
  vmsdk::UniqueValkeyDetachedThreadSafeContext detached_ctx_;

  absl::Status OnMetadataCallback(const coordinator::ObjName &obj_name,
                                  const google::protobuf::Any *metadata,
                                  uint64_t fingerprint, uint32_t version)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  absl::Status CreateIndexSchemaInternal(
      ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  absl::StatusOr<std::shared_ptr<IndexSchema>> RemoveIndexSchemaInternal(
      int db_num, absl::string_view name)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  void FlushDBIndexSchemas(ValkeyModuleCtx *ctx, int db_num, bool flush_all)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  void SubscribeToServerEventsIfNeeded();

  // GetIndexSchemasInDBInternal returns a set of strings representing the
  // names of the index schemas in the given DB. Note that the set of strings
  // is created through copying out the state at the time of the call. Due to
  // this copy - this should not be used in performance critical paths like
  // FT.SEARCH.
  absl::flat_hash_set<std::string> GetIndexSchemasInDBInternal(int db_num) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  mutable absl::Mutex db_to_index_schemas_mutex_;
  absl::flat_hash_map<
      uint32_t, absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>
      db_to_index_schemas_ ABSL_GUARDED_BY(db_to_index_schemas_mutex_);

  // Staged changes to index schemas, to be applied on loading ended.
  vmsdk::MainThreadAccessGuard<absl::flat_hash_map<
      uint32_t, absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>>
      staged_db_to_index_schemas_;
  absl::StatusOr<std::shared_ptr<IndexSchema>> LookupInternal(
      int db_num, absl::string_view name) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  vmsdk::MainThreadAccessGuard<bool> staging_indices_due_to_repl_load_ = false;
  // The replication load merges into the local data (multi-master).
  vmsdk::MainThreadAccessGuard<bool> merge_load_ = false;
  // The server of the merge load sends a keyspace notification for each key
  // that the merge changes (VALKEYMODULE_CTX_FLAGS_MERGING).
  vmsdk::MainThreadAccessGuard<bool> merge_notifies_ = false;
  // The merge load failed.
  vmsdk::MainThreadAccessGuard<bool> merge_load_failed_ = false;

  using MMKey = std::pair<uint32_t, std::string>;
  absl::flat_hash_set<MMKey> ApplyMergeLoad(ValkeyModuleCtx *ctx)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  // Multi-master: the FT.DROPINDEX of each dropped name, until an FT.CREATE
  // with a higher stamp.
  absl::flat_hash_map<MMKey, MMStamp> mm_dropped_
      ABSL_GUARDED_BY(db_to_index_schemas_mutex_);
  vmsdk::MainThreadAccessGuard<absl::flat_hash_map<MMKey, MMStamp>>
      staged_mm_dropped_;
  // Multi-master: the clock of the newest flush of each database (-1: all).
  absl::flat_hash_map<int32_t, uint64_t> mm_flushed_
      ABSL_GUARDED_BY(db_to_index_schemas_mutex_);
  vmsdk::MainThreadAccessGuard<absl::flat_hash_map<int32_t, uint64_t>>
      staged_mm_flushed_;
  // A multi-master flush is in progress (between its start and end events).
  vmsdk::MainThreadAccessGuard<bool> mm_flush_in_progress_ = false;
  uint64_t MMFlushClock(int db_num) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  void ApplyMMFlush(ValkeyModuleCtx *ctx, int32_t db_num, uint64_t clock)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  absl::Status LoadMMDropped(ValkeyModuleCtx *ctx,
                             std::unique_ptr<data_model::RDBSection> section,
                             SupplementalContentIter &&supplemental_iter)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status SaveMMDropped(ValkeyModuleCtx *ctx, SafeRDB *rdb, int when)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  int MMDroppedSectionCount() const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  bool coordinator_enabled_;
};

}  // namespace valkey_search

#endif  // VALKEYSEARCH_SRC_SCHEMA_MANAGER_H_
