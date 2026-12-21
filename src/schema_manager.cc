/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/schema_manager.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "highwayhash/arch_specific.h"
#include "highwayhash/hh_types.h"
#include "highwayhash/highwayhash.h"
#include "src/coordinator/metadata_manager.h"
#include "src/cursor.h"
#include "src/index_schema.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_base.h"
#include "src/metrics.h"
#include "src/rdb_section.pb.h"
#include "src/rdb_serialization.h"
#include "src/valkey_search.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

constexpr absl::string_view kMaxIndexesConfig{"max-indexes"};
constexpr uint32_t kMaxIndexes{10000000};
constexpr uint32_t kMaxIndexesDefault{1000};

constexpr absl::string_view kIndexSchemaBackfillBatchSizeConfig(
    "backfill-batch-size");
constexpr uint32_t kIndexSchemaBackfillBatchSize{10240};

namespace options {

/// Register the "--max-indexes" flag. Controls the max number of indexes we can
/// have.
static auto max_indexes =
    vmsdk::config::NumberBuilder(kMaxIndexesConfig,   // name
                                 kMaxIndexesDefault,  // default size
                                 1,                   // min size
                                 kMaxIndexes)         // max size
        .WithValidationCallback(CHECK_RANGE(1, kMaxIndexes, kMaxIndexesConfig))
        .Build();

vmsdk::config::Number &GetMaxIndexes() {
  return dynamic_cast<vmsdk::config::Number &>(*max_indexes);
}

/// Register the "--backfill-batch-size" flag. Controls the max number of
/// indexes we can have.
static auto backfill_batch_size =
    vmsdk::config::NumberBuilder(kIndexSchemaBackfillBatchSizeConfig,
                                 kIndexSchemaBackfillBatchSize, 1,
                                 std::numeric_limits<int32_t>::max())
        .WithValidationCallback(
            CHECK_RANGE(1, std::numeric_limits<int32_t>::max(),
                        kIndexSchemaBackfillBatchSizeConfig))
        .Build();

vmsdk::config::Number &GetBackfillBatchSize() {
  return dynamic_cast<vmsdk::config::Number &>(*backfill_batch_size);
}

}  // namespace options

// Randomly generated 32 bit key for fingerprinting the metadata.
static constexpr highwayhash::HHKey kHashKey{
    0x9736bad976c904ea, 0x08f963a1a52eece9, 0x1ea3f3f773f3b510,
    0x9290a6b4e4db3d51};

static absl::NoDestructor<std::unique_ptr<SchemaManager>>
    schema_manager_instance;

SchemaManager &SchemaManager::Instance() { return **schema_manager_instance; }
void SchemaManager::InitInstance(std::unique_ptr<SchemaManager> instance) {
  *schema_manager_instance = std::move(instance);
}

SchemaManager::SchemaManager(
    ValkeyModuleCtx *ctx,
    absl::AnyInvocable<void()> server_events_subscriber_callback,
    vmsdk::ThreadPool *mutations_thread_pool, bool coordinator_enabled)
    : server_events_subscriber_callback_(
          std::move(server_events_subscriber_callback)),
      mutations_thread_pool_(mutations_thread_pool),
      detached_ctx_(vmsdk::MakeUniqueValkeyDetachedThreadSafeContext(ctx)),
      coordinator_enabled_(coordinator_enabled) {
  RegisterRDBCallback(
      data_model::RDB_SECTION_INDEX_SCHEMA,
      RDBSectionCallbacks{
          .load = [this](ValkeyModuleCtx *ctx,
                         std::unique_ptr<data_model::RDBSection> section,
                         SupplementalContentIter &&iter) -> absl::Status {
            return LoadIndex(ctx, std::move(section), std::move(iter));
          },

          .save = [this](ValkeyModuleCtx *ctx, SafeRDB *rdb, int when)
              -> absl::Status { return SaveIndexes(ctx, rdb, when); },

          .section_count = [this](ValkeyModuleCtx *ctx, int when) -> int {
            return this->GetNumberOfIndexSchemas();
          },
          .minimum_semantic_version =
              [this](ValkeyModuleCtx *ctx, int when) {
                return this->GetMinVersion();
              }});
  RegisterRDBCallback(
      data_model::RDB_SECTION_MM_DROPPED_INDEXES,
      RDBSectionCallbacks{
          .load = [this](ValkeyModuleCtx *ctx,
                         std::unique_ptr<data_model::RDBSection> section,
                         SupplementalContentIter &&iter) -> absl::Status {
            return LoadMMDropped(ctx, std::move(section), std::move(iter));
          },
          .save = [this](ValkeyModuleCtx *ctx, SafeRDB *rdb, int when)
              -> absl::Status { return SaveMMDropped(ctx, rdb, when); },
          .section_count = [this](ValkeyModuleCtx *ctx, int when) -> int {
            return MMDroppedSectionCount();
          },
          .minimum_semantic_version = [](ValkeyModuleCtx *ctx, int when)
              -> absl::StatusOr<vmsdk::ValkeyVersion> {
            return vmsdk::ValkeyVersion(0);
          }});
  if (coordinator_enabled) {
    coordinator::MetadataManager::Instance().RegisterType(
        kSchemaManagerMetadataTypeName, ComputeFingerprint,
        [this](const coordinator::ObjName &obj_name,
               const google::protobuf::Any *metadata, uint64_t fingerprint,
               uint32_t version) -> absl::Status {
          return this->OnMetadataCallback(obj_name, metadata, fingerprint,
                                          version);
        },
        [this](auto) { return this->GetMinVersion(); }, ValidateMetadata);
  }
}

absl::Status GenerateIndexAlreadyExistsError(int db_num,
                                             absl::string_view name) {
  return absl::AlreadyExistsError(
      absl::StrFormat("Index %s in database %d already exists.", name, db_num));
}

absl::StatusOr<std::shared_ptr<IndexSchema>> SchemaManager::LookupInternal(
    int db_num, absl::string_view name) const {
  auto db_itr = db_to_index_schemas_.find(db_num);
  if (db_itr == db_to_index_schemas_.end()) {
    return absl::NotFoundError(absl::StrCat(
        "Index schema not found: ", vmsdk::config::RedactIfNeeded(name)));
  }
  auto name_itr = db_itr->second.find(name);
  if (name_itr == db_itr->second.end()) {
    return absl::NotFoundError(absl::StrCat(
        "Index schema not found: ", vmsdk::config::RedactIfNeeded(name)));
  }
  return name_itr->second;
}

void SchemaManager::SubscribeToServerEventsIfNeeded() {
  if (!is_subscribed_to_server_events_) {
    server_events_subscriber_callback_();
    is_subscribed_to_server_events_ = true;
  }
}

absl::Status SchemaManager::ImportIndexSchema(
    std::shared_ptr<IndexSchema> index_schema) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);

  int db_num = index_schema->GetDBNum();
  const std::string &name = index_schema->GetName();
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    return GenerateIndexAlreadyExistsError(db_num, name);
  }

  db_to_index_schemas_[db_num][name] = std::move(index_schema);

  // We delay subscription to the server events until the first index schema
  // is added.
  SubscribeToServerEventsIfNeeded();
  return absl::OkStatus();
}

namespace {

// Two prefix lists can match a common key iff some prefix of one is a prefix
// of the other. The empty prefix matches every key, so a list containing it
// intersects everything.
bool KeyPrefixesIntersect(const std::vector<std::string> &a,
                          const std::vector<std::string> &b) {
  for (const auto &pa : a) {
    for (const auto &pb : b) {
      if (absl::StartsWith(pa, pb) || absl::StartsWith(pb, pa)) {
        return true;
      }
    }
  }
  return false;
}

// IndexSchema normalizes an empty prefix list to a single empty prefix,
// meaning "every key". Apply the same rule when reading a proto that has not
// been turned into an IndexSchema yet, so both sides compare alike.
std::vector<std::string> NormalizedKeyPrefixes(
    const data_model::IndexSchema &proto) {
  std::vector<std::string> prefixes(proto.subscribed_key_prefixes().begin(),
                                    proto.subscribed_key_prefixes().end());
  if (prefixes.empty()) {
    prefixes.emplace_back("");
  }
  return prefixes;
}

// A HASH vector attribute is identified by the hash field name, and the bytes
// held in that field are interpreted according to the index's declared TYPE.
// Two indexes that read the same field as different types therefore disagree
// about what the very same bytes mean -- the 16 bits of a FLOAT16 element and
// of a BFLOAT16 element are unrelated values -- so at most one of them can be
// right. Reject the schema instead of letting both exist.
//
// Both directions are checked: the new schema against every existing schema
// whose key prefixes overlap, and the new schema against itself, since one
// FT.CREATE can name the same identifier twice under two aliases.
//
// Only HASH is checked: a JSON attribute is identified by a path into the
// document and is parsed from text per index, so two JSON indexes reading the
// same path at different types each convert independently.
absl::Status ValidateNoConflictingVectorFieldTypes(
    const data_model::IndexSchema &new_proto,
    const absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>
        &existing_schemas) {
  if (new_proto.attribute_data_type() !=
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH) {
    return absl::OkStatus();
  }

  absl::flat_hash_map<absl::string_view, data_model::VectorDataType>
      new_vector_fields;
  for (const auto &attribute : new_proto.attributes()) {
    if (!attribute.index().has_vector_index()) {
      continue;
    }
    const data_model::VectorDataType type =
        attribute.index().vector_index().vector_data_type();
    // Two aliases in one schema may name the same identifier. That reaches the
    // same impossible state as two indexes do, without a second index for the
    // loop below to compare against, so catch it while building the map rather
    // than letting the later write win.
    const auto [it, inserted] =
        new_vector_fields.emplace(attribute.identifier(), type);
    if (!inserted && it->second != type) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Field `", attribute.identifier(), "` is declared as both ",
          indexes::LookupKeyByValue(*indexes::kVectorDataTypeByStr, it->second),
          " and ",
          indexes::LookupKeyByValue(*indexes::kVectorDataTypeByStr, type),
          " by this index. The same hash field cannot be indexed as two "
          "different vector data types, because the stored bytes can only be "
          "interpreted as one of them."));
    }
  }
  if (new_vector_fields.empty()) {
    return absl::OkStatus();
  }

  const std::vector<std::string> new_prefixes =
      NormalizedKeyPrefixes(new_proto);

  for (const auto &[existing_name, existing_schema] : existing_schemas) {
    if (existing_schema->GetAttributeDataType().ToProto() !=
        data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH) {
      continue;
    }
    if (!KeyPrefixesIntersect(new_prefixes,
                              existing_schema->GetKeyPrefixes())) {
      continue;
    }
    for (const auto &[_, existing_attribute] :
         existing_schema->GetAttributes()) {
      const auto *existing_vector = dynamic_cast<const indexes::VectorBase *>(
          existing_attribute.GetIndex().get());
      if (existing_vector == nullptr) {
        continue;
      }
      auto it = new_vector_fields.find(existing_attribute.GetIdentifier());
      if (it == new_vector_fields.end()) {
        continue;
      }
      const data_model::VectorDataType existing_type =
          existing_vector->GetVectorDataType();
      if (existing_type == it->second) {
        continue;
      }
      return absl::InvalidArgumentError(absl::StrCat(
          "Field `", existing_attribute.GetIdentifier(),
          "` is already indexed as ",
          indexes::LookupKeyByValue(*indexes::kVectorDataTypeByStr,
                                    existing_type),
          " by index `", existing_name,
          "`, whose key prefixes overlap this one. The same hash field cannot "
          "be indexed as two different vector data types, because the stored "
          "bytes can only be interpreted as one of them."));
    }
  }
  return absl::OkStatus();
}

}  // namespace

absl::Status SchemaManager::CreateIndexSchemaInternal(
    ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto) {
  int db_num = static_cast<int>(index_schema_proto.db_num());
  const std::string &name = index_schema_proto.name();
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    return GenerateIndexAlreadyExistsError(db_num, index_schema_proto.name());
  }

  // Run unconditionally: the schema is also checked against itself, and a
  // self-conflicting schema can be the first index in the database, where
  // there is no map entry to find.
  static const absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>
      kNoExistingSchemas;
  auto db_entry = db_to_index_schemas_.find(db_num);
  VMSDK_RETURN_IF_ERROR(ValidateNoConflictingVectorFieldTypes(
      index_schema_proto, db_entry != db_to_index_schemas_.end()
                              ? db_entry->second
                              : kNoExistingSchemas));

  VMSDK_ASSIGN_OR_RETURN(
      auto index_schema,
      IndexSchema::Create(ctx, index_schema_proto, mutations_thread_pool_,
                          false, false));

  db_to_index_schemas_[db_num][name] = std::move(index_schema);

  // We delay subscription to the server events until the first index schema
  // is added.
  SubscribeToServerEventsIfNeeded();

  return absl::OkStatus();
}

absl::StatusOr<coordinator::IndexFingerprintVersion>
SchemaManager::CreateIndexSchema(
    ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto) {
  const auto max_indexes = options::GetMaxIndexes().GetValue();

  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(
      SchemaManager::Instance().GetNumberOfIndexSchemas() + 1, std::nullopt,
      max_indexes))
      << "Maximum number of indexes reached (" << max_indexes
      << "). Cannot create additional indexes.";

  if (coordinator_enabled_) {
    // In coordinated mode, use the metadata_manager as the source of truth.
    // It will callback into us with the update.
    if (coordinator::MetadataManager::Instance()
            .GetEntryContent(kSchemaManagerMetadataTypeName,
                             coordinator::ObjName(index_schema_proto.db_num(),
                                                  index_schema_proto.name()))
            .ok()) {
      return GenerateIndexAlreadyExistsError(
          static_cast<int>(index_schema_proto.db_num()),
          index_schema_proto.name());
    }
    auto any_proto = std::make_unique<google::protobuf::Any>();
    any_proto->PackFrom(index_schema_proto);
    return coordinator::MetadataManager::Instance().CreateEntry(
        kSchemaManagerMetadataTypeName,
        coordinator::ObjName(index_schema_proto.db_num(),
                             index_schema_proto.name()),
        std::move(any_proto));
  }

  // In non-coordinated mode, apply the update inline.
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  VMSDK_RETURN_IF_ERROR(CreateIndexSchemaInternal(ctx, index_schema_proto));
  // return dummy value in non-cluster mode
  coordinator::IndexFingerprintVersion index_fingerprint_version;
  index_fingerprint_version.set_fingerprint(0);
  index_fingerprint_version.set_version(0);
  return index_fingerprint_version;
}

absl::StatusOr<std::shared_ptr<IndexSchema>> SchemaManager::GetIndexSchema(
    int db_num, absl::string_view name) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto existing_entry = LookupInternal(db_num, name);
  if (!existing_entry.ok()) {
    return GenerateIndexNotFoundError(db_num, name);
  }
  return existing_entry.value();
}

absl::StatusOr<std::shared_ptr<IndexSchema>>
SchemaManager::RemoveIndexSchemaInternal(int db_num, absl::string_view name) {
  auto existing_entry = LookupInternal(db_num, name);
  if (!existing_entry.ok()) {
    return GenerateIndexNotFoundError(db_num, name);
  }
  auto result = std::move(db_to_index_schemas_[db_num][name]);
  db_to_index_schemas_[db_num].erase(name);
  if (db_to_index_schemas_[db_num].empty()) {
    db_to_index_schemas_.erase(db_num);
  }
  // Mark the index schema as lame duck. Otherwise, if there is a large
  // backlog of mutations, they can keep the index schema alive and cause
  // unnecessary CPU and memory usage.
  result->MarkAsDestructing();
  // Cursors hold this index's saved query output, which is of no use once the
  // index is gone. This is the single choke point for every removal path
  // (FT.DROPINDEX, FLUSHDB, replica full sync, RDB load, metadata updates).
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().EraseIndex(db_num, name);
  }
  return result;
}

absl::Status SchemaManager::RemoveIndexSchema(int db_num,
                                              const absl::string_view name) {
  if (coordinator_enabled_) {
    // In coordinated mode, use the metadata_manager as the source of truth.
    // It will callback into us with the update.
    auto status = coordinator::MetadataManager::Instance().DeleteEntry(
        kSchemaManagerMetadataTypeName, coordinator::ObjName(db_num, name));
    if (status.ok()) {
      return status;
    } else if (absl::IsNotFound(status)) {
      return GenerateIndexNotFoundError(db_num, name);
    } else {
      return absl::InternalError(status.message());
    }
  }

  // In non-coordinated mode, apply the update inline.
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto old_schema = RemoveIndexSchemaInternal(db_num, name);
  if (!old_schema.ok()) {
    return old_schema.status();
  }
  ValkeySearch::Instance().ScheduleUtilityTask(
      [s = std::move(old_schema.value())]() mutable { s.reset(); });
  return absl::OkStatus();
}

absl::flat_hash_set<std::string> SchemaManager::GetIndexSchemasInDBInternal(
    int db_num) const {
  // Copy out the state at the time of the call. Due to the copy - this
  // should not be used in performance critical paths like FT.SEARCH.
  absl::flat_hash_set<std::string> names;
  auto db_itr = db_to_index_schemas_.find(db_num);
  if (db_itr == db_to_index_schemas_.end()) {
    return names;
  }
  for (const auto &[name, entry] : db_itr->second) {
    names.insert(name);
  }
  return names;
}

absl::flat_hash_set<std::string> SchemaManager::GetIndexSchemasInDB(
    int db_num) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  return GetIndexSchemasInDBInternal(db_num);
}

absl::Status SchemaManager::ValidateMetadata(
    absl::string_view encoded_id, const google::protobuf::Any &metadata) {
  data_model::IndexSchema schema;
  if (!metadata.UnpackTo(&schema)) {
    return absl::InvalidArgumentError("Unable to unpack index schema");
  }
  // Compare against the id this schema would be stored under, not the decoded
  // id: decoding is ambiguous for db-0 names that start with a {<digits>} tag.
  if (coordinator::ObjName(schema.db_num(), schema.name()).Encode() !=
      encoded_id) {
    return absl::InvalidArgumentError(
        absl::StrCat("index schema ", schema.db_num(), "/",
                     vmsdk::config::RedactIfNeeded(schema.name()),
                     " does not match its id"));
  }
  return absl::OkStatus();
}

absl::StatusOr<uint64_t> SchemaManager::ComputeFingerprint(
    const google::protobuf::Any &metadata) {
  auto unpacked = std::make_unique<data_model::IndexSchema>();
  if (!metadata.UnpackTo(unpacked.get())) {
    return absl::InternalError(
        "Unable to unpack metadata for index schema fingerprint "
        "calculation");
  }

  // Note that serialization is non-deterministic.
  // https://protobuf.dev/programming-guides/serialization-not-canonical/
  // However, it should be good enough for us assuming the same version of
  // the module is deployed fleet wide. When different versions are
  // deployed, metadata with the latest encoding version is guaranteed to be
  // prioritized by the metadata manager
  std::string serialized_entry;
  if (!unpacked->SerializeToString(&serialized_entry)) {
    return absl::InternalError(
        "Unable to serialize metadata for index schema fingerprint "
        "calculation");
  }
  uint64_t entry_fingerprint;
  highwayhash::HHStateT<HH_TARGET> state(kHashKey);
  highwayhash::HighwayHashT(&state, serialized_entry.data(),
                            serialized_entry.size(), &entry_fingerprint);
  return entry_fingerprint;
}

absl::Status SchemaManager::OnMetadataCallback(
    const coordinator::ObjName &obj_name, const google::protobuf::Any *metadata,
    uint64_t fingerprint, uint32_t version) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto old_schema =
      RemoveIndexSchemaInternal(obj_name.GetDbNum(), obj_name.GetName());
  if (!old_schema.ok() && !absl::IsNotFound(old_schema.status())) {
    return old_schema.status();
  }
  absl::Status result = absl::OkStatus();
  if (metadata == nullptr) {
    // Nothing to create — just clean up the old schema below.
  } else {
    auto proposed_schema = std::make_unique<data_model::IndexSchema>();
    if (!metadata->UnpackTo(proposed_schema.get())) {
      result = absl::InternalError(absl::StrCat(
          "Unable to unpack metadata for index schema ", obj_name));
    } else {
      auto create_status =
          CreateIndexSchemaInternal(detached_ctx_.get(), *proposed_schema);
      if (!create_status.ok()) {
        result = create_status;
      } else {
        auto created_schema =
            LookupInternal(obj_name.GetDbNum(), obj_name.GetName()).value();
        CHECK(created_schema != nullptr);
        created_schema->SetFingerprint(fingerprint);
        created_schema->SetVersion(version);
      }
    }
  }
  if (old_schema.ok()) {
    ValkeySearch::Instance().ScheduleUtilityTask(
        [s = std::move(old_schema.value())]() mutable { s.reset(); });
  }
  return result;
}

uint64_t SchemaManager::GetNumberOfIndexSchemas() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto num_schemas = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    num_schemas += schema_map.size();
  }
  return num_schemas;
}

uint64_t SchemaManager::GetNumberOfAttributes() const {
  return GetAttributeCountByType(AttributeType::ALL);
}

uint64_t SchemaManager::GetAttributeCountByType(AttributeType type) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  uint64_t count = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      switch (type) {
        case AttributeType::ALL:
          count += schema->GetAttributeCount();
          break;
        case AttributeType::TEXT:
          count += schema->GetTextAttributeCount();
          break;
        case AttributeType::TAG:
          count += schema->GetTagAttributeCount();
          break;
        case AttributeType::NUMERIC:
          count += schema->GetNumericAttributeCount();
          break;
        case AttributeType::VECTOR:
          count += schema->GetVectorAttributeCount();
          break;
      }
    }
  }
  return count;
}

uint64_t SchemaManager::GetNumberOfTextAttributes() const {
  return GetAttributeCountByType(AttributeType::TEXT);
}

uint64_t SchemaManager::GetNumberOfTagAttributes() const {
  return GetAttributeCountByType(AttributeType::TAG);
}

uint64_t SchemaManager::GetNumberOfNumericAttributes() const {
  return GetAttributeCountByType(AttributeType::NUMERIC);
}

uint64_t SchemaManager::GetNumberOfVectorAttributes() const {
  return GetAttributeCountByType(AttributeType::VECTOR);
}

uint64_t SchemaManager::GetCorpusNumTextItems() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  uint64_t count = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      count += schema->GetTextItemCount();
    }
  }
  return count;
}

uint64_t SchemaManager::GetTotalIndexedDocuments() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto num_hash_keys = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      num_hash_keys += schema->GetStats().document_cnt;
    }
  }
  return num_hash_keys;
}
bool SchemaManager::IsIndexingInProgress() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      if (schema->IsBackfillInProgress()) {
        return true;
      }
    }
  }
  return false;
}
IndexSchema::Stats::ResultCnt<uint64_t>
SchemaManager::AccumulateIndexSchemaResults(
    absl::AnyInvocable<const IndexSchema::Stats::ResultCnt<
        std::atomic<uint64_t>> &(const IndexSchema::Stats &) const>
        get_result_cnt_func) const {
  IndexSchema::Stats::ResultCnt<uint64_t> total_cnt;
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      auto &result_cnt = get_result_cnt_func(schema->GetStats());
      total_cnt.failure_cnt += result_cnt.failure_cnt;
      total_cnt.success_cnt += result_cnt.success_cnt;
      total_cnt.skipped_cnt += result_cnt.skipped_cnt;
    }
  }
  return total_cnt;
}

// The FLUSHDB events of a multi-master flush of a peer come inside its
// MULTIMASTER_FLUSH events, which already dropped the older definitions (see
// OnMultiMasterFlush): a newer definition stays.
void SchemaManager::OnFlushDBEnded(ValkeyModuleCtx *ctx,
                                   std::optional<int> dbnum) {
  if (mm_flush_in_progress_.Get()) {
    return;
  }
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (dbnum.has_value()) {
    FlushDBIndexSchemas(ctx, *dbnum, /*flush_all=*/false);
    return;
  }
  // Snapshot the DB numbers: removing a DB's last index erases its map entry,
  // and the coordinated mode recreate inserts into it.
  std::vector<uint32_t> db_nums;
  db_nums.reserve(db_to_index_schemas_.size());
  for (const auto &[db_num, _] : db_to_index_schemas_) {
    db_nums.push_back(db_num);
  }
  for (auto db_num : db_nums) {
    FlushDBIndexSchemas(ctx, static_cast<int>(db_num), /*flush_all=*/true);
  }
}

void SchemaManager::FlushDBIndexSchemas(ValkeyModuleCtx *ctx, int db_num,
                                        bool flush_all) {
  if (!db_to_index_schemas_.contains(db_num)) {
    return;
  }
  const char *flush_cmd = flush_all ? "FLUSHALL" : "FLUSHDB";

  auto to_delete = GetIndexSchemasInDBInternal(db_num);
  VMSDK_LOG(NOTICE, ctx) << "Deleting index schema on " << flush_cmd
                         << " of DB " << db_num;
  absl::once_flag log_recreate_once;
  for (const auto &name : to_delete) {
    VMSDK_LOG(DEBUG, ctx) << "Deleting index schema "
                          << vmsdk::config::RedactIfNeeded(name) << " on "
                          << flush_cmd << " of DB " << db_num;
    auto old_schema = RemoveIndexSchemaInternal(db_num, name);
    if (!old_schema.ok()) {
      VMSDK_LOG(WARNING, ctx) << "Unable to delete index schema "
                              << vmsdk::config::RedactIfNeeded(name) << " on "
                              << flush_cmd << " of DB " << db_num;
      continue;
    }
    if (coordinator_enabled_) {
      // In coordinated mode - we recreate the indices, since they are a
      // cluster-level construct, not a node-level construct. To delete,
      // FT.DROPINDEX must be done explicitly.
      absl::call_once(log_recreate_once, [&]() {
        VMSDK_LOG(NOTICE, ctx) << "Recreating index schema on " << flush_cmd
                               << " of DB " << db_num;
      });
      auto to_add = old_schema.value()->ToProto();
      VMSDK_LOG(DEBUG, ctx)
          << "Recreating index schema " << vmsdk::config::RedactIfNeeded(name)
          << " on " << flush_cmd << " of DB " << db_num;
      auto add_status = CreateIndexSchemaInternal(ctx, *to_add);
      if (!add_status.ok()) {
        VMSDK_LOG(WARNING, ctx) << "Unable to recreate index schema "
                                << vmsdk::config::RedactIfNeeded(name) << " on "
                                << flush_cmd << " of DB " << db_num;
      }
    }
    // Move expensive destruction (radix trees, posting lists, per-key indexes)
    // off the main thread. MarkAsDestructing() was already called in
    // RemoveIndexSchemaInternal.
    ValkeySearch::Instance().ScheduleUtilityTask(
        [s = std::move(old_schema.value())]() mutable { s.reset(); });
  }
}

void SchemaManager::OnSwapDB(ValkeyModuleSwapDbInfo *swap_db_info) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (swap_db_info->dbnum_first == swap_db_info->dbnum_second) {
    for (auto &schema : db_to_index_schemas_[swap_db_info->dbnum_first]) {
      schema.second->OnSwapDB(swap_db_info);
    }
    return;
  }
  db_to_index_schemas_.insert(
      {swap_db_info->dbnum_first,
       absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>()});
  db_to_index_schemas_.insert(
      {swap_db_info->dbnum_second,
       absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>()});
  std::swap(db_to_index_schemas_[swap_db_info->dbnum_first],
            db_to_index_schemas_[swap_db_info->dbnum_second]);
  // Cursors follow their index schema to its new database.
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().SwapDb(swap_db_info->dbnum_first,
                                   swap_db_info->dbnum_second);
  }
  for (auto &schema : db_to_index_schemas_[swap_db_info->dbnum_first]) {
    schema.second->OnSwapDB(swap_db_info);
  }
  for (auto &schema : db_to_index_schemas_[swap_db_info->dbnum_second]) {
    schema.second->OnSwapDB(swap_db_info);
  }
}

namespace {

// A multi-master server that sends a keyspace notification for each key that
// a merge changes has the MERGING flag.
bool ServerSendsMergeNotifications() {
  return ValkeyModule_GetContextFlagsAll != nullptr &&
         (ValkeyModule_GetContextFlagsAll() & VALKEYMODULE_CTX_FLAGS_MERGING) !=
             0;
}

}  // namespace

void SchemaManager::OnReplicationLoadStart(ValkeyModuleCtx *ctx) {
  // Only in replication do we stage the changes first, before applying
  // them.
  //
  // Note that we do staging for all replication - even if it isn't diskless. It
  // is effectively the same performance since for disk-based sync, we will
  // first have flushed the DB, so there should be no additional memory
  // pressure, and the final swap from the staging schema set to the live schema
  // set is very cheap.
  VMSDK_LOG(NOTICE, ctx) << "Staging indices during RDB load due to "
                            "replication, will apply on loading finished";
  staging_indices_due_to_repl_load_ = true;
  merge_load_ = (ValkeyModule_GetContextFlags(ctx) &
                 VALKEYMODULE_CTX_FLAGS_MERGE_LOADING) != 0;
  merge_notifies_ = merge_load_.Get() && ServerSendsMergeNotifications();
  merge_load_failed_ = false;
  if (merge_notifies_.Get()) {
    VMSDK_LOG(NOTICE, ctx)
        << "The replication load merges into the local data and the server "
           "notifies each key that the merge changes, local indices stay";
  } else if (merge_load_.Get()) {
    VMSDK_LOG(NOTICE, ctx) << "The replication load merges into the local "
                              "data, indices will be built again at its end";
  }
}

namespace {

SchemaManager::MMStamp StampOf(const IndexSchema &schema) {
  return SchemaManager::MMStamp{schema.GetMMClock(), schema.GetMMOrigin()};
}

SchemaManager::MMStamp StampOf(const data_model::IndexSchema &proto) {
  return SchemaManager::MMStamp{proto.mm_clock(), proto.mm_origin()};
}

}  // namespace

// A multi-master full sync merges the loaded data into the local data, so the
// loaded index content does not match the keys (the load keeps only the
// definitions). For each index name, the definition or the drop with the
// highest stamp wins (a local definition wins a tie), on each node the same.
// If the server notifies each key that the merge changes, a local index whose
// definition wins stays as it is and gets these notifications. Each other
// definition that wins is built again from the keys (a backfill, as
// FT.CREATE; it runs from the cron, after the end of the merge): a new or
// changed definition, a local index that is still in backfill, a database with
// a newer flush from the peer, and all after a failed load or from a server
// without the notifications. Return the names of the indexes that stay.
absl::flat_hash_set<SchemaManager::MMKey> SchemaManager::ApplyMergeLoad(
    ValkeyModuleCtx *ctx) {
  struct Choice {
    MMStamp stamp;
    std::unique_ptr<data_model::IndexSchema> definition;
    bool loaded{false};
  };
  absl::flat_hash_map<MMKey, Choice> winners;
  auto offer = [&winners](MMKey key, MMStamp stamp,
                          std::unique_ptr<data_model::IndexSchema> definition,
                          bool loaded) {
    auto it = winners.find(key);
    if (it != winners.end() && !(it->second.stamp < stamp)) {
      return;
    }
    winners[key] = Choice{std::move(stamp), std::move(definition), loaded};
  };
  std::vector<MMKey> local_names;
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : inner_map) {
      local_names.emplace_back(db_num, name);
      offer(MMKey(db_num, name), StampOf(*schema), schema->ToProto(), false);
    }
  }
  for (const auto &[key, stamp] : mm_dropped_) {
    offer(key, stamp, nullptr, false);
  }
  auto staged = std::move(staged_db_to_index_schemas_.Get());
  staged_db_to_index_schemas_ = absl::flat_hash_map<
      uint32_t,
      absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>();
  for (auto &[db_num, inner_map] : staged) {
    for (auto &[name, schema] : inner_map) {
      offer(MMKey(db_num, name), StampOf(*schema), schema->ToProto(), true);
      schema->MarkAsDestructing();
      ValkeySearch::Instance().ScheduleUtilityTask(
          [s = std::move(schema)]() mutable { s.reset(); });
    }
  }
  auto staged_dropped = std::move(staged_mm_dropped_.Get());
  staged_mm_dropped_ = absl::flat_hash_map<MMKey, MMStamp>();
  for (const auto &[key, stamp] : staged_dropped) {
    offer(key, stamp, nullptr, true);
  }
  auto staged_flushed = std::move(staged_mm_flushed_.Get());
  staged_mm_flushed_ = absl::flat_hash_map<int32_t, uint64_t>();
  absl::flat_hash_set<int32_t> flush_raised;
  for (const auto &[db_num, clock] : staged_flushed) {
    auto &flushed = mm_flushed_[db_num];
    if (clock > flushed) {
      flush_raised.insert(db_num);
    }
    flushed = std::max(flushed, clock);
  }
  absl::flat_hash_set<MMKey> kept;
  if (merge_notifies_.Get() && !merge_load_failed_.Get() &&
      !flush_raised.contains(-1)) {
    for (const auto &[key, choice] : winners) {
      if (choice.loaded || choice.definition == nullptr ||
          flush_raised.contains(static_cast<int32_t>(key.first)) ||
          choice.stamp.clock <= MMFlushClock(static_cast<int>(key.first))) {
        continue;
      }
      auto schema = LookupInternal(key.first, key.second);
      if (schema.ok() && !schema.value()->IsBackfillInProgress()) {
        kept.insert(key);
      }
    }
  }
  for (const auto &[db_num, name] : local_names) {
    if (kept.contains(MMKey(db_num, name))) {
      continue;
    }
    auto old_schema = RemoveIndexSchemaInternal(db_num, name);
    if (old_schema.ok()) {
      ValkeySearch::Instance().ScheduleUtilityTask(
          [s = std::move(old_schema.value())]() mutable { s.reset(); });
    }
  }
  mm_dropped_.clear();
  size_t built = 0, loaded = 0, dropped = 0, flushed = 0;
  for (auto &[key, choice] : winners) {
    if (kept.contains(key)) {
      continue;
    }
    if (choice.stamp.clock <= MMFlushClock(static_cast<int>(key.first))) {
      ++flushed;
      continue;
    }
    if (choice.definition == nullptr) {
      mm_dropped_[key] = choice.stamp;
      ++dropped;
      continue;
    }
    auto status = CreateIndexSchemaInternal(ctx, *choice.definition);
    if (!status.ok()) {
      VMSDK_LOG(WARNING, ctx)
          << "Unable to build index schema "
          << vmsdk::config::RedactIfNeeded(choice.definition->name())
          << " again after a merge: " << status.message();
      continue;
    }
    ++built;
    if (choice.loaded) {
      ++loaded;
    }
  }
  Metrics::GetStats().mm_merge_indexes_kept_cnt += kept.size();
  Metrics::GetStats().mm_merge_indexes_rebuilt_cnt += built;
  VMSDK_LOG(NOTICE, ctx) << "Merge load: " << kept.size()
                         << " index schemas stay, " << built
                         << " index schemas are built again (" << loaded
                         << " with the definition of the peer), " << dropped
                         << " dropped names, " << flushed
                         << " names older than a flush";
  staging_indices_due_to_repl_load_ = false;
  merge_load_ = false;
  merge_notifies_ = false;
  merge_load_failed_ = false;
  return kept;
}

void SchemaManager::OnLoadingEnded(ValkeyModuleCtx *ctx) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  absl::flat_hash_set<MMKey> kept;
  if (staging_indices_due_to_repl_load_.Get() && merge_load_.Get()) {
    kept = ApplyMergeLoad(ctx);
  } else if (staging_indices_due_to_repl_load_.Get()) {
    // Perform swap of staged schemas to main schemas. Note that no merge
    // occurs here, since for RDB load we are guaranteed that the new state
    // is not applied incrementally.
    VMSDK_LOG(NOTICE, ctx)
        << "Applying staged indices at the end of RDB loading";
    auto status = RemoveAll();
    if (!status.ok()) {
      VMSDK_LOG(WARNING, ctx) << "Failed to remove contents of existing "
                                 "schemas on loading end.";
    }
    db_to_index_schemas_ = staged_db_to_index_schemas_.Get();
    staged_db_to_index_schemas_ = absl::flat_hash_map<
        uint32_t,
        absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>();
    mm_dropped_ = std::move(staged_mm_dropped_.Get());
    staged_mm_dropped_ = absl::flat_hash_map<MMKey, MMStamp>();
    mm_flushed_ = std::move(staged_mm_flushed_.Get());
    staged_mm_flushed_ = absl::flat_hash_map<int32_t, uint64_t>();
    staging_indices_due_to_repl_load_ = false;
  }

  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : inner_map) {
      if (!kept.contains(MMKey(db_num, name))) {
        schema->OnLoadingEnded(ctx);
      }
    }
  }
}

void SchemaManager::PerformBackfill(ValkeyModuleCtx *ctx, uint32_t batch_size) {
  // TODO: Address fairness of index backfill/mutation
  // processing.
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  uint32_t remaining_count = batch_size;
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : inner_map) {
      remaining_count -= schema->PerformBackfill(ctx, remaining_count);
    }
  }
}

absl::Status SchemaManager::SaveIndexes(ValkeyModuleCtx *ctx, SafeRDB *rdb,
                                        int when) {
  if (when == VALKEYMODULE_AUX_BEFORE_RDB) {
    return absl::OkStatus();
  }
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (db_to_index_schemas_.empty()) {
    // Auxsave2 will ensure nothing is written to the aux section if we
    // write nothing.
    ValkeyModule_Log(ctx, VALKEYMODULE_LOGLEVEL_NOTICE,
                     "Skipping aux metadata for SchemaManager since there "
                     "is no content");
    return absl::OkStatus();
  }

  ValkeyModule_Log(ctx, VALKEYMODULE_LOGLEVEL_NOTICE,
                   "Saving aux metadata for SchemaManager to aux RDB");
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : inner_map) {
      VMSDK_RETURN_IF_ERROR(schema->RDBSave(rdb));
    }
  }
  return absl::OkStatus();
}

// The stamp of an FT.CREATE or an FT.DROPINDEX that starts on this node of a
// multi-master server, else nullopt (other servers, the coordinator, and the
// writes that a node applies for a peer, a primary or a load: these carry the
// stamp of their origin).
std::optional<SchemaManager::MMStamp> SchemaManager::LocalMMStamp(
    ValkeyModuleCtx *ctx) {
  if (ValkeyModule_MultiMasterWriteClock == nullptr ||
      options::GetUseCoordinator().GetValue()) {
    return std::nullopt;
  }
  uint64_t clock = 0;
  ValkeyModuleString *origin = nullptr;
  if (ValkeyModule_MultiMasterWriteClock(ctx, &clock, &origin) !=
      VALKEYMODULE_OK) {
    return std::nullopt;
  }
  MMStamp stamp{clock, std::string(vmsdk::ToStringView(origin))};
  ValkeyModule_FreeString(ctx, origin);
  return stamp;
}

// An FT.CREATE of a peer (or of the AOF or a primary) with its stamp: it
// replaces a definition of the name with a lower stamp, and is ignored if the
// definition or the drop of the name has a higher stamp.
absl::Status SchemaManager::ApplyMMCreate(
    ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  int db_num = static_cast<int>(index_schema_proto.db_num());
  const std::string &name = index_schema_proto.name();
  MMKey key(db_num, name);
  MMStamp stamp = StampOf(index_schema_proto);
  if (stamp.clock <= MMFlushClock(db_num)) {
    return absl::OkStatus();
  }
  auto dropped = mm_dropped_.find(key);
  if (dropped != mm_dropped_.end() && !(dropped->second < stamp)) {
    return absl::OkStatus();
  }
  auto existing = LookupInternal(db_num, name);
  if (existing.ok() && !(StampOf(*existing.value()) < stamp)) {
    return absl::OkStatus();
  }
  if (existing.ok()) {
    auto old_schema = RemoveIndexSchemaInternal(db_num, name);
    if (old_schema.ok()) {
      ValkeySearch::Instance().ScheduleUtilityTask(
          [s = std::move(old_schema.value())]() mutable { s.reset(); });
    }
  }
  mm_dropped_.erase(key);
  return CreateIndexSchemaInternal(ctx, index_schema_proto);
}

// An FT.DROPINDEX of a peer (or of the AOF or a primary) with its stamp: it
// drops a definition of the name with a lower stamp, and is kept so that an
// older FT.CREATE that comes later does not create the index again.
absl::Status SchemaManager::ApplyMMDrop(int db_num, absl::string_view name,
                                        const MMStamp &stamp) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto existing = LookupInternal(db_num, name);
  if (existing.ok()) {
    if (!(StampOf(*existing.value()) < stamp)) {
      return absl::OkStatus();
    }
    auto old_schema = RemoveIndexSchemaInternal(db_num, name);
    if (old_schema.ok()) {
      ValkeySearch::Instance().ScheduleUtilityTask(
          [s = std::move(old_schema.value())]() mutable { s.reset(); });
    }
  }
  MMKey key(db_num, std::string(name));
  auto dropped = mm_dropped_.find(key);
  if (dropped == mm_dropped_.end() || dropped->second < stamp) {
    mm_dropped_[key] = stamp;
  }
  return absl::OkStatus();
}

void SchemaManager::RecordMMDrop(int db_num, absl::string_view name,
                                 const MMStamp &stamp) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  mm_dropped_[MMKey(db_num, std::string(name))] = stamp;
}

void SchemaManager::ClearMMDrop(int db_num, absl::string_view name) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  mm_dropped_.erase(MMKey(db_num, std::string(name)));
}

// The clock of the newest flush of a database (a FLUSHDB of it or a FLUSHALL),
// 0 if none.
uint64_t SchemaManager::MMFlushClock(int db_num) const {
  uint64_t clock = 0;
  for (int32_t key : {static_cast<int32_t>(db_num), int32_t{-1}}) {
    auto it = mm_flushed_.find(key);
    if (it != mm_flushed_.end()) {
      clock = std::max(clock, it->second);
    }
  }
  return clock;
}

// Keep a flush of a database (-1: all) with its clock, drop each index
// definition of the database with a clock that is not higher, and remove the
// drop records that the flush covers.
void SchemaManager::ApplyMMFlush(ValkeyModuleCtx *ctx, int32_t db_num,
                                 uint64_t clock) {
  auto &flushed = mm_flushed_[db_num];
  flushed = std::max(flushed, clock);
  std::vector<MMKey> to_drop;
  for (const auto &[db, inner_map] : db_to_index_schemas_) {
    if (db_num != -1 && static_cast<int32_t>(db) != db_num) {
      continue;
    }
    for (const auto &[name, schema] : inner_map) {
      if (schema->GetMMClock() <= clock) {
        to_drop.emplace_back(db, name);
      }
    }
  }
  for (const auto &[db, name] : to_drop) {
    auto old_schema = RemoveIndexSchemaInternal(db, name);
    if (old_schema.ok()) {
      ValkeySearch::Instance().ScheduleUtilityTask(
          [s = std::move(old_schema.value())]() mutable { s.reset(); });
    }
  }
  absl::erase_if(mm_dropped_, [db_num, clock](const auto &entry) {
    return (db_num == -1 ||
            static_cast<int32_t>(entry.first.first) == db_num) &&
           entry.second.clock <= clock;
  });
  if (!to_drop.empty()) {
    VMSDK_LOG(NOTICE, ctx) << "Multi-master flush of DB " << db_num
                           << " with clock " << clock << ": dropped "
                           << to_drop.size() << " older index schemas";
  }
}

// A FLUSHALL or FLUSHDB of a multi-master server with its clock: a flush of a
// peer, or of this node after its FLUSHDB events. As for the keys, each index
// definition of the database with a clock that is not higher is dropped on each
// node, and the flush is kept (RDB section of the drop records), so that an
// older definition from a peer, the AOF or a merge does not come back. A newer
// definition stays: the flush removes its older keys with a del for each key,
// and its FLUSHDB events (between the start and the end) do not drop it.
void SchemaManager::OnMultiMasterFlush(
    ValkeyModuleCtx *ctx, uint64_t subevent,
    const ValkeyModuleMultiMasterFlushInfo *info) {
  if (subevent == VALKEYMODULE_SUBEVENT_MULTIMASTER_FLUSH_END) {
    mm_flush_in_progress_ = false;
    return;
  }
  if (subevent != VALKEYMODULE_SUBEVENT_MULTIMASTER_FLUSH_START ||
      info == nullptr || info->clock == 0) {
    return;
  }
  mm_flush_in_progress_ = true;
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  ApplyMMFlush(ctx, info->dbnum, info->clock);
}

int SchemaManager::MMDroppedSectionCount() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  return mm_dropped_.empty() && mm_flushed_.empty() ? 0 : 1;
}

absl::Status SchemaManager::SaveMMDropped(ValkeyModuleCtx *ctx, SafeRDB *rdb,
                                          int when) {
  if (when == VALKEYMODULE_AUX_BEFORE_RDB) {
    return absl::OkStatus();
  }
  data_model::RDBSection section;
  section.set_type(data_model::RDB_SECTION_MM_DROPPED_INDEXES);
  section.set_supplemental_count(0);
  {
    absl::MutexLock lock(&db_to_index_schemas_mutex_);
    auto *entries = section.mutable_mm_dropped_indexes_contents();
    for (const auto &[key, stamp] : mm_dropped_) {
      auto *entry = entries->add_entries();
      entry->set_db_num(key.first);
      entry->set_name(key.second);
      entry->set_mm_clock(stamp.clock);
      entry->set_mm_origin(stamp.origin);
    }
    for (const auto &[db_num, clock] : mm_flushed_) {
      auto *flush = entries->add_flushes();
      flush->set_db_num(db_num);
      flush->set_mm_clock(clock);
    }
  }
  return rdb->SaveStringBuffer(section.SerializeAsString());
}

absl::Status SchemaManager::LoadMMDropped(
    ValkeyModuleCtx *ctx, std::unique_ptr<data_model::RDBSection> section,
    SupplementalContentIter &&supplemental_iter) {
  SubscribeToServerEventsIfNeeded();
  absl::flat_hash_map<MMKey, MMStamp> loaded;
  for (const auto &entry : section->mm_dropped_indexes_contents().entries()) {
    loaded[MMKey(entry.db_num(), entry.name())] =
        MMStamp{entry.mm_clock(), entry.mm_origin()};
  }
  absl::flat_hash_map<int32_t, uint64_t> loaded_flushed;
  for (const auto &flush : section->mm_dropped_indexes_contents().flushes()) {
    auto &clock = loaded_flushed[flush.db_num()];
    clock = std::max(clock, flush.mm_clock());
  }
  if (staging_indices_due_to_repl_load_.Get()) {
    staged_mm_dropped_ = std::move(loaded);
    staged_mm_flushed_ = std::move(loaded_flushed);
    return absl::OkStatus();
  }
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  for (auto &[key, stamp] : loaded) {
    mm_dropped_[key] = std::move(stamp);
  }
  for (const auto &[db_num, clock] : loaded_flushed) {
    auto &flushed = mm_flushed_[db_num];
    flushed = std::max(flushed, clock);
  }
  return absl::OkStatus();
}

absl::Status SchemaManager::RemoveAll() {
  std::vector<std::pair<int, std::string>> to_delete;
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, _] : inner_map) {
      to_delete.push_back(std::make_pair(db_num, name));
    }
  }
  for (const auto &[db_num, name] : to_delete) {
    auto status = RemoveIndexSchemaInternal(db_num, name);
    if (!status.ok()) {
      return status.status();
    }
  }
  return absl::OkStatus();
}

absl::Status SchemaManager::LoadIndex(
    ValkeyModuleCtx *ctx, std::unique_ptr<data_model::RDBSection> section,
    SupplementalContentIter &&supplemental_iter) {
  // If not subscribed, we need to subscribe now so that we can get the loading
  // ended callback.
  SubscribeToServerEventsIfNeeded();

  if (section->type() != data_model::RDB_SECTION_INDEX_SCHEMA) {
    return absl::InternalError(
        "Unexpected RDB section type passed to SchemaManager");
  }

  // Load the index schema into memory
  auto index_schema_pb = std::unique_ptr<data_model::IndexSchema>(
      section->release_index_schema_contents());
  bool definition_only =
      staging_indices_due_to_repl_load_.Get() && merge_load_.Get();
  VMSDK_ASSIGN_OR_RETURN(
      auto index_schema,
      IndexSchema::LoadFromRDB(ctx, mutations_thread_pool_,
                               std::move(index_schema_pb),
                               std::move(supplemental_iter), definition_only),
      _ << "Failed to load index schema from RDB!");
  int db_num = index_schema->GetDBNum();
  const std::string &name = index_schema->GetName();

  // In diskless load scenarios, we stage the index to allow serving from
  // the existing index schemas. The loading ended callback will swap these
  // atomically.
  if (staging_indices_due_to_repl_load_.Get()) {
    VMSDK_LOG(NOTICE, ctx) << "Staging index from RDB: "
                           << vmsdk::config::RedactIfNeeded(name) << " (in db "
                           << db_num << ")";
    staged_db_to_index_schemas_.Get()[db_num][name] = std::move(index_schema);

    // Increment completed index counter for restore progress tracking
    Metrics::GetStats().rdb_restore_completed_indexes++;

    return absl::OkStatus();
  }

  // If not staging, we first attempt to remove any existing indices, in
  // case we are loading on top of an existing index schema set. This
  // happens for example when a module triggers RDB load on a running
  // server. In this case, we may have existing indices when we load the DB.
  VMSDK_LOG(NOTICE, detached_ctx_.get())
      << "Loading index from RDB: " << vmsdk::config::RedactIfNeeded(name)
      << " (in db " << db_num << ")";
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto remove_existing_status = RemoveIndexSchemaInternal(db_num, name);
  if (remove_existing_status.ok()) {
    ValkeyModule_Log(detached_ctx_.get(), VALKEYMODULE_LOGLEVEL_NOTICE,
                     "Deleted existing index from RDB for: %s (in db %d)",
                     vmsdk::config::RedactIfNeeded(name).data(), db_num);
  } else if (!absl::IsNotFound(remove_existing_status.status())) {
    ValkeyModule_Log(detached_ctx_.get(), VALKEYMODULE_LOGLEVEL_WARNING,
                     "Failed to delete existing index from RDB for: %s (in db "
                     "%d)",
                     vmsdk::config::RedactIfNeeded(name).data(), db_num);
  }

  db_to_index_schemas_[db_num][name] = std::move(index_schema);

  // Increment completed index counter for restore progress tracking
  Metrics::GetStats().rdb_restore_completed_indexes++;

  return absl::OkStatus();
}

void SchemaManager::OnFlushEndDBCallback(ValkeyModuleCtx *ctx,
                                         [[maybe_unused]] ValkeyModuleEvent eid,
                                         [[maybe_unused]] uint64_t subevent,
                                         void *data) {
  auto *flush_info = static_cast<ValkeyModuleFlushInfo *>(data);
  if (flush_info == nullptr) {
    VMSDK_LOG(WARNING, ctx)
        << "FLUSHDB event without flush info, assuming all databases";
  }
  // The engine reports dbnum -1 when every database was flushed.
  std::optional<int> dbnum;
  if (flush_info != nullptr && flush_info->dbnum != -1) {
    dbnum = flush_info->dbnum;
  }
  SchemaManager::Instance().OnFlushDBEnded(ctx, dbnum);
}

void SchemaManager::OnLoadingCallback(ValkeyModuleCtx *ctx,
                                      [[maybe_unused]] ValkeyModuleEvent eid,
                                      uint64_t subevent,
                                      [[maybe_unused]] void *data) {
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_ENDED) {
    SchemaManager::Instance().OnLoadingEnded(ctx);
  }
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_REPL_START) {
    SchemaManager::Instance().OnReplicationLoadStart(ctx);
  }
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_FAILED) {
    SchemaManager::Instance().OnLoadingFailed(ctx);
  }
}

// A failed merge load keeps the keys that it merged, so the indices are built
// again as after a merge load that ended, all of them (the state of the merge
// is not known). Other failed loads are unchanged.
void SchemaManager::OnLoadingFailed(ValkeyModuleCtx *ctx) {
  if (staging_indices_due_to_repl_load_.Get() && merge_load_.Get()) {
    merge_load_failed_ = true;
    OnLoadingEnded(ctx);
  }
}

void SchemaManager::OnServerCronCallback(ValkeyModuleCtx *ctx,
                                         [[maybe_unused]] ValkeyModuleEvent eid,
                                         [[maybe_unused]] uint64_t subevent,
                                         [[maybe_unused]] void *data) {
  SchemaManager::Instance().PerformBackfill(
      ctx, options::GetBackfillBatchSize().GetValue());
}

void SchemaManager::AtFork() {
  // The queue is main-thread state, so a fork from another thread (popen)
  // skips it; the manager may not exist yet for an early fork.
  if (!vmsdk::IsMainThread() || *schema_manager_instance == nullptr) {
    return;
  }
  auto &manager = Instance();
  // Copy the schemas out so ProcessMultiQueue, which waits on the writer pool,
  // does not run under db_to_index_schemas_mutex_.
  std::vector<std::shared_ptr<IndexSchema>> schemas;
  {
    absl::MutexLock lock(&manager.db_to_index_schemas_mutex_);
    for (const auto &[db_num, schema_map] : manager.db_to_index_schemas_) {
      for (const auto &[name, schema] : schema_map) {
        schemas.push_back(schema);
      }
    }
  }
  for (const auto &schema : schemas) {
    schema->ProcessMultiQueue();
  }
}

void SchemaManager::OnShutdownCallback(ValkeyModuleCtx *ctx,
                                       [[maybe_unused]] ValkeyModuleEvent eid,
                                       [[maybe_unused]] uint64_t subevent,
                                       [[maybe_unused]] void *data) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (db_to_index_schemas_.empty()) {
    return;
  }
  VMSDK_LOG(NOTICE, ctx) << "Deleting all index schemas on SHUTDOWN event";
  auto status = RemoveAll();
  if (!status.ok()) {
    VMSDK_LOG(WARNING, ctx)
        << "Failed to delete all index schemas on SHUTDOWN event: "
        << status.message();
  }
}

void SchemaManager::PopulateFingerprintVersionFromMetadata(
    int db_num, absl::string_view name, uint64_t fingerprint,
    uint32_t version) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    existing_entry.value()->SetFingerprint(fingerprint);
    existing_entry.value()->SetVersion(version);
  }
}

absl::StatusOr<vmsdk::ValkeyVersion> SchemaManager::GetMinVersion() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  vmsdk::ValkeyVersion min_version(0);
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      auto any_proto = std::make_unique<google::protobuf::Any>();
      auto proto = schema->ToProto();
      any_proto->PackFrom(*proto);

      VMSDK_ASSIGN_OR_RETURN(auto this_version,
                             IndexSchema::GetMinVersion(*any_proto));
      min_version = std::max(min_version, this_version);
    }
  }
  return min_version;
}

absl::Status SchemaManager::ShowIndexSchemas(ValkeyModuleCtx *ctx,
                                             vmsdk::ArgsIterator &itr) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  ValkeyModule_ReplyWithArray(ctx, db_to_index_schemas_.size());
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, db_num);
    ValkeyModule_ReplyWithArray(ctx, inner_map.size());
    for (const auto &[name, schema] : inner_map) {
      auto proto = schema->ToProto()->DebugString();
      VMSDK_LOG(DEBUG, ctx) << "Index Schema in DB " << db_num << ": "
                            << vmsdk::config::RedactIfNeeded(name) << " "
                            << vmsdk::config::RedactIfNeeded(proto);
      ValkeyModule_ReplyWithStringBuffer(ctx, proto.data(), proto.size());
    }
  }
  return absl::OkStatus();
}

static vmsdk::info_field::Integer number_of_indexes(
    "index_stats", "number_of_indexes",
    vmsdk::info_field::IntegerBuilder().App().Computed([]() -> long long {
      // Consider indexes pending RDB load. The residual is only meaningful
      // while a load is actually in progress. RDB sections can include
      // non-index sections, so this residual must not affect the at-rest
      // count.
      auto &stats = Metrics::GetStats();
      uint64_t pending = 0;
      if (stats.rdb_restore_in_progress.load()) {
        uint64_t total = stats.rdb_restore_total_indexes.load();
        uint64_t completed = stats.rdb_restore_completed_indexes.load();
        // Unsigned subtraction: guard rather than let it wrap.
        pending = total > completed ? total - completed : 0;
      }
      return SchemaManager::Instance().GetNumberOfIndexSchemas() + pending;
    }));
static vmsdk::info_field::Integer mm_merge_indexes_kept(
    "index_stats", "mm_merge_indexes_kept",
    vmsdk::info_field::IntegerBuilder().App().Computed([]() -> long long {
      return Metrics::GetStats().mm_merge_indexes_kept_cnt;
    }));
static vmsdk::info_field::Integer mm_merge_indexes_rebuilt(
    "index_stats", "mm_merge_indexes_rebuilt",
    vmsdk::info_field::IntegerBuilder().App().Computed([]() -> long long {
      return Metrics::GetStats().mm_merge_indexes_rebuilt_cnt;
    }));
static vmsdk::info_field::Integer number_of_attributes(
    "index_stats", "number_of_attributes",
    vmsdk::info_field::IntegerBuilder().App().Computed([] {
      return SchemaManager::Instance().GetNumberOfAttributes();
    }));
static vmsdk::info_field::Integer number_of_text_attributes(
    "index_stats", "number_of_text_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfTextAttributes();
    }));
static vmsdk::info_field::Integer number_of_tag_attributes(
    "index_stats", "number_of_tag_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfTagAttributes();
    }));
static vmsdk::info_field::Integer number_of_numeric_attributes(
    "index_stats", "number_of_numeric_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfNumericAttributes();
    }));
static vmsdk::info_field::Integer number_of_vector_attributes(
    "index_stats", "number_of_vector_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfVectorAttributes();
    }));
static vmsdk::info_field::Integer corpus_num_text_items(
    "index_stats", "corpus_num_text_items",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetCorpusNumTextItems();
    }));

static vmsdk::info_field::Integer total_indexed_documents(
    "index_stats", "total_indexed_documents",
    vmsdk::info_field::IntegerBuilder().App().Computed([] {
      return SchemaManager::Instance().GetTotalIndexedDocuments();
    }));
static vmsdk::info_field::Integer total_active_write_threads(
    "index_stats", "total_active_write_threads",
    vmsdk::info_field::IntegerBuilder().App().Computed([] {
      auto &valkey_search = valkey_search::ValkeySearch::Instance();
      auto writer_thread_pool = valkey_search.GetWriterThreadPool();
      if (writer_thread_pool) {
        return writer_thread_pool->IsSuspended() ? 0
                                                 : writer_thread_pool->Size();
      }
      return (unsigned long)0;
    }));

}  // namespace valkey_search
