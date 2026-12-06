#include "unleash/fastpath/snapshotstore.h"
#include "unleash/utils/murmur3hash.h"
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <map>
#include <mutex>

namespace unleash::fastpath {

namespace {

const std::string kRequestIdProperty = "request_id";
const char kPublisherIdField[] = "publisher_id";
const char kCampaignIdField[] = "campaign_id";

[[nodiscard]] TargetingSlot targetingSlotForContextName(std::string_view contextName) {
    if (contextName == kPublisherIdField) {
        return TargetingSlot::PublisherId;
    }
    if (contextName == kCampaignIdField) {
        return TargetingSlot::CampaignId;
    }
    return TargetingSlot::Unknown;
}

[[nodiscard]] std::string_view targetingValue(TargetingSlot slot, std::string_view publisherId,
                                              std::string_view campaignId, bool includePublisher,
                                              bool includeCampaign) {
    switch (slot) {
        case TargetingSlot::PublisherId:
            return includePublisher ? publisherId : std::string_view{};
        case TargetingSlot::CampaignId:
            return includeCampaign ? campaignId : std::string_view{};
        default:
            return {};
    }
}

[[nodiscard]] std::string_view contextFieldView(const Context &context, const std::string &field) {
    if (field == "environment") {
        return context.environment;
    }
    if (field == "appName") {
        return context.appName;
    }
    if (field == "userId") {
        return context.userId;
    }
    if (field == "sessionId") {
        return context.sessionId;
    }
    if (field == "remoteAddress") {
        return context.remoteAddress;
    }
    if (field == "currentTime") {
        return context.currentTime;
    }
    if (field == kPublisherIdField || field == kCampaignIdField) {
        const auto it = context.properties.find(field);
        if (it != context.properties.end()) {
            return it->second;
        }
        return {};
    }
    const auto it = context.properties.find(field);
    if (it != context.properties.end()) {
        return it->second;
    }
    return {};
}

[[nodiscard]] bool valueInConstraintSet(const ValueSet &values, std::string_view value) {
    if (values.size() == 1) {
        return *values.begin() == value;
    }
    for (const auto &candidate : values) {
        if (candidate == value) {
            return true;
        }
    }
    return false;
}

[[nodiscard]] bool meetsInConstraint(const InConstraint &constraint, const Context &context) {
    if (constraint.values.empty()) {
        return true;
    }
    const std::string_view value = contextFieldView(context, constraint.contextName);
    if (value.empty()) {
        return false;
    }
    return valueInConstraintSet(constraint.values, value);
}

[[nodiscard]] bool meetsAllConstraints(const StrategyRule &rule, const Context &context) {
    for (const auto &constraint : rule.constraints) {
        if (!meetsInConstraint(constraint, context)) {
            return false;
        }
    }
    return true;
}

void mergeInConstraint(InConstraint &target, const nlohmann::json &constraint) {
    if (!constraint.contains("values")) {
        return;
    }
    for (const auto &item : constraint["values"]) {
        target.values.insert(item.get<std::string>());
    }
}

using SegmentsMap = std::map<int, nlohmann::json>;

bool appendSegmentConstraints(const nlohmann::json &segmentIds, const SegmentsMap &segmentsMap,
                              std::vector<nlohmann::json> &constraintsOut) {
    for (const auto &segmentId : segmentIds) {
        const auto segmentIt = segmentsMap.find(segmentId.get<int>());
        if (segmentIt == segmentsMap.end()) {
            return false;
        }
        for (const auto &constraint : segmentIt->second) {
            constraintsOut.push_back(constraint);
        }
    }
    return true;
}

void appendInConstraintsFromJson(StrategyRule &rule, const std::vector<nlohmann::json> &constraintRows) {
    for (const auto &constraintJson : constraintRows) {
        if (!constraintJson.contains("contextName") || !constraintJson.contains("operator")) {
            continue;
        }
        if (constraintJson["operator"].get<std::string>() != "IN") {
            continue;
        }
        InConstraint constraint;
        constraint.contextName = constraintJson["contextName"].get<std::string>();
        constraint.slot = targetingSlotForContextName(std::string_view{constraint.contextName});
        mergeInConstraint(constraint, constraintJson);
        rule.constraints.push_back(std::move(constraint));
    }
}

[[nodiscard]] SegmentsMap loadSegmentsMap(const nlohmann::json &parsed) {
    SegmentsMap segmentsMap;
    if (!parsed.contains("segments")) {
        return segmentsMap;
    }
    for (const auto &segment : parsed["segments"]) {
        segmentsMap[segment["id"].get<int>()] =
                segment.contains("constraints") ? segment["constraints"] : nlohmann::json::array();
    }
    return segmentsMap;
}

StrategyRule ruleFromStrategy(const nlohmann::json &strategyValue, const nlohmann::json &featureSegments,
                              const SegmentsMap &segmentsMap) {
    StrategyRule rule;
    std::vector<nlohmann::json> constraintRows;
    if (strategyValue.contains("constraints")) {
        for (const auto &constraintJson : strategyValue["constraints"]) {
            constraintRows.push_back(constraintJson);
        }
    }
    if (strategyValue.contains("segments")) {
        if (!appendSegmentConstraints(strategyValue["segments"], segmentsMap, constraintRows)) {
            rule.segmentResolveFailed = true;
            return rule;
        }
    }
    if (!featureSegments.empty()) {
        if (!appendSegmentConstraints(featureSegments, segmentsMap, constraintRows)) {
            rule.segmentResolveFailed = true;
            return rule;
        }
    }
    appendInConstraintsFromJson(rule, constraintRows);
    const std::string strategyName = strategyValue.value("name", "");
    if (strategyName == "default") {
        rule.rollout = 100;
        rule.groupId = "default";
    } else if (strategyName == "flexibleRollout") {
        if (strategyValue.contains("parameters")) {
            auto params = strategyValue["parameters"];
            if (params.is_string()) {
                params = nlohmann::json::parse(params.get<std::string>());
            }
            rule.groupId = params.value("groupId", "");
            if (params.contains("rollout")) {
                if (params["rollout"].is_string()) {
                    rule.rollout = static_cast<std::uint32_t>(std::stoi(params["rollout"].get<std::string>()));
                } else {
                    rule.rollout = params["rollout"].get<std::uint32_t>();
                }
            }
        }
        if (rule.rollout > 100) {
            rule.rollout = 100;
        }
    } else {
        rule.unsupportedStrategy = true;
        rule.rollout = 0;
    }
    return rule;
}

thread_local std::uint64_t t_rolloutInvocationSalt{0};

constexpr std::size_t kMaxRolloutKeyParts = 32;

/** @return Bucket value that never satisfies @c rollout <= 100 (fail closed on key build overflow). */
[[nodiscard]] constexpr std::uint32_t rolloutStickinessBucketOverflow() { return 101; }

[[nodiscard]] bool rolloutKeyAppend(std::string_view *parts, std::size_t &partCount, std::string_view part) {
    if (partCount >= kMaxRolloutKeyParts) {
        return false;
    }
    parts[partCount++] = part;
    return true;
}

[[nodiscard]] std::uint64_t nextRolloutInvocationSalt() { return ++t_rolloutInvocationSalt; }

void writeRolloutSaltBytes(char (&saltBytes)[8], const std::uint64_t salt) {
    for (int shift = 0; shift < 64; shift += 8) {
        saltBytes[shift / 8] = static_cast<char>(static_cast<std::uint8_t>(salt >> shift));
    }
}

[[nodiscard]] std::uint32_t rolloutStickinessBucketPubCamp(const StrategyRule &rule,
                                                           std::string_view publisherId,
                                                           std::string_view campaignId,
                                                           bool includePublisher, bool includeCampaign) {
    std::string_view parts[kMaxRolloutKeyParts];
    std::size_t partCount = 0;
    if (!rolloutKeyAppend(parts, partCount, rule.groupId)) {
        return rolloutStickinessBucketOverflow();
    }
    for (const auto &constraint : rule.constraints) {
        if (!rolloutKeyAppend(parts, partCount, std::string_view(":", 1))) {
            return rolloutStickinessBucketOverflow();
        }
        if (!rolloutKeyAppend(parts, partCount,
                              targetingValue(constraint.slot, publisherId, campaignId, includePublisher,
                                             includeCampaign))) {
            return rolloutStickinessBucketOverflow();
        }
    }
    const std::uint64_t salt = nextRolloutInvocationSalt();
    char saltBytes[8];
    writeRolloutSaltBytes(saltBytes, salt);
    if (!rolloutKeyAppend(parts, partCount, std::string_view(saltBytes, sizeof(saltBytes)))) {
        return rolloutStickinessBucketOverflow();
    }
    return normalizedMurmur3Join(parts, partCount);
}

[[nodiscard]] std::uint32_t rolloutStickinessBucketContext(const StrategyRule &rule, const Context &context) {
    std::string_view parts[kMaxRolloutKeyParts];
    std::size_t partCount = 0;
    if (!rolloutKeyAppend(parts, partCount, rule.groupId)) {
        return rolloutStickinessBucketOverflow();
    }
    for (const auto &constraint : rule.constraints) {
        if (!rolloutKeyAppend(parts, partCount, std::string_view(":", 1))) {
            return rolloutStickinessBucketOverflow();
        }
        if (!rolloutKeyAppend(parts, partCount, contextFieldView(context, constraint.contextName))) {
            return rolloutStickinessBucketOverflow();
        }
    }
    if (const auto requestIdIt = context.properties.find(kRequestIdProperty);
        requestIdIt != context.properties.end()) {
        if (!rolloutKeyAppend(parts, partCount, std::string_view(":", 1))) {
            return rolloutStickinessBucketOverflow();
        }
        if (!rolloutKeyAppend(parts, partCount, requestIdIt->second)) {
            return rolloutStickinessBucketOverflow();
        }
    } else {
        const std::uint64_t salt = nextRolloutInvocationSalt();
        char saltBytes[8];
        writeRolloutSaltBytes(saltBytes, salt);
        if (!rolloutKeyAppend(parts, partCount, std::string_view(saltBytes, sizeof(saltBytes)))) {
            return rolloutStickinessBucketOverflow();
        }
    }
    return normalizedMurmur3Join(parts, partCount);
}

[[nodiscard]] bool meetsInConstraintPubCamp(const InConstraint &constraint, std::string_view publisherId,
                                              std::string_view campaignId, bool includePublisher,
                                              bool includeCampaign) {
    if (constraint.slot == TargetingSlot::Unknown) {
        return false;
    }
    if (constraint.values.empty()) {
        return true;
    }
    const std::string_view value = targetingValue(constraint.slot, publisherId, campaignId,
                                                  includePublisher, includeCampaign);
    if (value.empty()) {
        return false;
    }
    return valueInConstraintSet(constraint.values, value);
}

[[nodiscard]] bool meetsAllConstraintsPubCamp(const StrategyRule &rule, std::string_view publisherId,
                                                std::string_view campaignId, bool includePublisher,
                                                bool includeCampaign) {
    for (const auto &constraint : rule.constraints) {
        if (!meetsInConstraintPubCamp(constraint, publisherId, campaignId, includePublisher,
                                      includeCampaign)) {
            return false;
        }
    }
    return true;
}

[[nodiscard]] FlagEval evaluateCompiledPubCamp(const FeatureIndex::CompiledFlag &compiled,
                                                 std::string_view publisherId, std::string_view campaignId,
                                                 bool includePublisher, bool includeCampaign,
                                                 std::atomic<std::uint64_t> &rolloutInvocationSalt) {
    FlagEval result;
    result.known = true;
    if (!compiled.enabled) {
        return result;
    }
    if (compiled.strategies.empty()) {
        result.enabled = true;
        result.fullRollout = true;
        return result;
    }
    for (const auto &strategy : compiled.strategies) {
        if (strategy.segmentResolveFailed || strategy.unsupportedStrategy) {
            continue;
        }
        if (!meetsAllConstraintsPubCamp(strategy, publisherId, campaignId, includePublisher,
                                        includeCampaign)) {
            continue;
        }
        if (strategy.rollout >= 100) {
            result.enabled = true;
            result.fullRollout = true;
            return result;
        }
        if (strategy.rollout == 0) {
            continue;
        }
        (void)rolloutInvocationSalt;
        if (rolloutStickinessBucketPubCamp(strategy, publisherId, campaignId, includePublisher,
                                           includeCampaign) <= strategy.rollout) {
            result.enabled = true;
            result.fullRollout = false;
            return result;
        }
    }
    return result;
}

[[nodiscard]] FlagEval evaluateCompiled(const FeatureIndex::CompiledFlag &compiled, const Context &context,
                                          std::atomic<std::uint64_t> &rolloutInvocationSalt) {
    FlagEval result;
    result.known = true;
    if (!compiled.enabled) {
        return result;
    }
    if (compiled.strategies.empty()) {
        result.enabled = true;
        result.fullRollout = true;
        return result;
    }
    for (const auto &strategy : compiled.strategies) {
        if (strategy.segmentResolveFailed || strategy.unsupportedStrategy) {
            continue;
        }
        if (!meetsAllConstraints(strategy, context)) {
            continue;
        }
        if (strategy.rollout >= 100) {
            result.enabled = true;
            result.fullRollout = true;
            return result;
        }
        if (strategy.rollout == 0) {
            continue;
        }
        (void)rolloutInvocationSalt;
        if (rolloutStickinessBucketContext(strategy, context) <= strategy.rollout) {
            result.enabled = true;
            result.fullRollout = false;
            return result;
        }
    }
    return result;
}

[[nodiscard]] std::uint64_t hashFlagName(std::string_view flagName) noexcept {
    return std::hash<std::string_view>{}(flagName);
}

}  // namespace

void FeatureIndex::buildFlagNameLookup() {
    flagNameSlots.clear();
    flagNameSlotMask = 0;
    const std::size_t flagCount = flagNamesById.size();
    if (flagCount == 0) {
        return;
    }
    std::size_t capacity = 1;
    while (capacity < flagCount * 2) {
        capacity <<= 1;
    }
    flagNameSlots.resize(capacity);
    flagNameSlotMask = static_cast<std::uint32_t>(capacity - 1);

    for (std::uint32_t flagId = 0; flagId < flagCount; ++flagId) {
        const std::string_view name = flagNamesById[flagId];
        const std::uint64_t nameHash = hashFlagName(name);
        std::size_t slot = static_cast<std::size_t>(nameHash) & flagNameSlotMask;
        std::size_t probes = 0;
        while (flagNameSlots[slot].occupied) {
            slot = (slot + 1) & flagNameSlotMask;
            if (++probes >= capacity) {
                flagNameSlots.clear();
                flagNameSlotMask = 0;
                return;
            }
        }
        flagNameSlots[slot].nameHash = nameHash;
        flagNameSlots[slot].flagId = flagId;
        flagNameSlots[slot].occupied = true;
    }
}

std::optional<std::uint32_t> FeatureIndex::flagIdForName(std::string_view flagName) const {
    if (flagNameSlots.empty() || flagName.empty()) {
        return std::nullopt;
    }
    const std::uint64_t nameHash = hashFlagName(flagName);
    const std::size_t capacity = flagNameSlots.size();
    std::size_t slot = static_cast<std::size_t>(nameHash) & flagNameSlotMask;
    for (std::size_t probe = 0; probe < capacity; ++probe) {
        const FeatureNameSlot &entry = flagNameSlots[slot];
        if (!entry.occupied) {
            return std::nullopt;
        }
        if (entry.nameHash == nameHash && flagNamesById[entry.flagId] == flagName) {
            return entry.flagId;
        }
        slot = (slot + 1) & flagNameSlotMask;
    }
    return std::nullopt;
}

FlagEval FeatureIndex::evaluate(OptiFlagHandle handle, const Context &context,
                                 std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    if (!handle.valid() || handle.snapshotGeneration != snapshotGeneration ||
        handle.id >= flagsById.size()) {
        return {};
    }
    return evaluateCompiled(flagsById[handle.id], context, rolloutInvocationSalt);
}

FlagEval FeatureIndex::evaluatePublisher(OptiFlagHandle handle, std::string_view publisherId,
                                         std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    if (!handle.valid() || handle.snapshotGeneration != snapshotGeneration ||
        handle.id >= flagsById.size()) {
        return {};
    }
    return evaluateCompiledPubCamp(flagsById[handle.id], publisherId, {}, true, false,
                                   rolloutInvocationSalt);
}

FlagEval FeatureIndex::evaluatePublisherCampaign(OptiFlagHandle handle, std::string_view publisherId,
                                                 std::string_view campaignId,
                                                 std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    if (!handle.valid() || handle.snapshotGeneration != snapshotGeneration ||
        handle.id >= flagsById.size()) {
        return {};
    }
    return evaluateCompiledPubCamp(flagsById[handle.id], publisherId, campaignId, true, true,
                                   rolloutInvocationSalt);
}

FlagEval FeatureIndex::evaluateById(const std::uint32_t flagId, const Context &context,
                                    std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    if (flagId >= flagsById.size()) {
        return {};
    }
    return evaluateCompiled(flagsById[flagId], context, rolloutInvocationSalt);
}

FlagEval FeatureIndex::evaluateByIdPublisher(const std::uint32_t flagId, std::string_view publisherId,
                                             std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    if (flagId >= flagsById.size()) {
        return {};
    }
    return evaluateCompiledPubCamp(flagsById[flagId], publisherId, {}, true, false,
                                   rolloutInvocationSalt);
}

FlagEval FeatureIndex::evaluateByIdCampaign(const std::uint32_t flagId, std::string_view campaignId,
                                            std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    if (flagId >= flagsById.size()) {
        return {};
    }
    return evaluateCompiledPubCamp(flagsById[flagId], {}, campaignId, false, true,
                                   rolloutInvocationSalt);
}

FlagEval FeatureIndex::evaluateByIdPublisherCampaign(const std::uint32_t flagId,
                                                     std::string_view publisherId,
                                                     std::string_view campaignId,
                                                     std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    if (flagId >= flagsById.size()) {
        return {};
    }
    return evaluateCompiledPubCamp(flagsById[flagId], publisherId, campaignId, true, true,
                                   rolloutInvocationSalt);
}

namespace {

[[nodiscard]] FeatureEnablement evalToFeatureEnablement(const FlagEval &eval) {
    if (!eval.known) {
        return {false, false};
    }
    return {eval.enabled, eval.enabled && eval.fullRollout};
}

[[nodiscard]] constexpr FeatureEnablement kFeatureEnablementFalse{false, false};

[[nodiscard]] std::optional<std::uint32_t> boundSnapshotFlagId(
        std::uint32_t appFeatureId, const std::vector<std::uint32_t> &boundSnapshotFlagIds,
        const FeatureIndex &index) {
    if (appFeatureId >= boundSnapshotFlagIds.size()) {
        return std::nullopt;
    }
    const std::uint32_t flagId = boundSnapshotFlagIds[appFeatureId];
    if (flagId == OptiFlagHandle::kInvalidId || flagId >= index.flagsById.size()) {
        return std::nullopt;
    }
    return flagId;
}

}  // namespace

SnapshotStore::SnapshotStore() {
    auto empty = std::make_shared<FeatureIndex>();
    m_snapshots[0] = empty;
    m_snapshots[1] = empty;
}

std::unique_ptr<FeatureIndex> SnapshotStore::compileFeaturesJson(std::string_view featuresJson) {
    return parseFeaturesJson(featuresJson);
}

std::optional<std::uint32_t> SnapshotStore::publishCompiledIndex(
        std::unique_ptr<FeatureIndex> built,
        const std::function<void(std::uint32_t, const FeatureIndex &)> &beforeActivate,
        const std::function<void(std::uint32_t)> &afterActivate) {
    if (!built) {
        return std::nullopt;
    }
    std::lock_guard lock(m_updateMutex);
    const std::uint32_t passive = 1u - m_active.load(std::memory_order_relaxed);
    built->snapshotGeneration = m_snapshotGeneration.fetch_add(1, std::memory_order_relaxed) + 1;
    m_snapshots[passive] = std::shared_ptr<const FeatureIndex>(built.release());
    if (beforeActivate) {
        beforeActivate(passive, *m_snapshots[passive]);
    }
    m_active.store(passive, std::memory_order_release);
    if (afterActivate) {
        afterActivate(passive);
    }
    return passive;
}

bool SnapshotStore::updateFromFeaturesJson(std::string_view featuresJson) {
    return publishCompiledIndex(parseFeaturesJson(featuresJson)).has_value();
}

OptiFlagHandle SnapshotStore::bindFlag(std::string_view flagName) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return {};
    }
    const auto flagId = index->flagIdForName(flagName);
    if (!flagId) {
        return {};
    }
    return OptiFlagHandle{*flagId, index->snapshotGeneration};
}

FeatureEnablement SnapshotStore::isFeatureEnabled(const std::uint32_t flagId) const {
    static const Context kEmptyContext;
    return isFeatureEnabled(flagId, kEmptyContext);
}

FeatureEnablement SnapshotStore::isFeatureEnabled(const std::uint32_t flagId, const Context &context) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(index->evaluateById(flagId, context, m_rolloutInvocationSalt));
}

FeatureEnablement SnapshotStore::isPubFeatureEnabled(const std::uint32_t flagId,
                                                       std::string_view publisherId) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(
            index->evaluateByIdPublisher(flagId, publisherId, m_rolloutInvocationSalt));
}

FeatureEnablement SnapshotStore::isCampFeatureEnabled(const std::uint32_t flagId,
                                                        std::string_view campaignId) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(index->evaluateByIdCampaign(flagId, campaignId, m_rolloutInvocationSalt));
}

FeatureEnablement SnapshotStore::isPubCampFeatureEnabled(const std::uint32_t flagId,
                                                           std::string_view publisherId,
                                                           std::string_view campaignId) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(index->evaluateByIdPublisherCampaign(
            flagId, publisherId, campaignId, m_rolloutInvocationSalt));
}

FeatureEnablement SnapshotStore::evaluateBoundFeature(
        const std::uint32_t appFeatureId, const std::vector<std::uint32_t> &boundSnapshotFlagIds) const {
    static const Context kEmptyContext;
    return evaluateBoundFeature(appFeatureId, boundSnapshotFlagIds, kEmptyContext);
}

FeatureEnablement SnapshotStore::evaluateBoundFeature(const std::uint32_t appFeatureId,
                                                      const std::vector<std::uint32_t> &boundSnapshotFlagIds,
                                                      const Context &context) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    const auto flagId = boundSnapshotFlagId(appFeatureId, boundSnapshotFlagIds, *index);
    if (!flagId) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(index->evaluateById(*flagId, context, m_rolloutInvocationSalt));
}

FeatureEnablement SnapshotStore::evaluateBoundPubFeature(
        const std::uint32_t appFeatureId, const std::vector<std::uint32_t> &boundSnapshotFlagIds,
        std::string_view publisherId) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    const auto flagId = boundSnapshotFlagId(appFeatureId, boundSnapshotFlagIds, *index);
    if (!flagId) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(
            index->evaluateByIdPublisher(*flagId, publisherId, m_rolloutInvocationSalt));
}

FeatureEnablement SnapshotStore::evaluateBoundCampFeature(
        const std::uint32_t appFeatureId, const std::vector<std::uint32_t> &boundSnapshotFlagIds,
        std::string_view campaignId) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    const auto flagId = boundSnapshotFlagId(appFeatureId, boundSnapshotFlagIds, *index);
    if (!flagId) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(index->evaluateByIdCampaign(*flagId, campaignId, m_rolloutInvocationSalt));
}

FeatureEnablement SnapshotStore::evaluateBoundPubCampFeature(const std::uint32_t appFeatureId,
                                                             const std::vector<std::uint32_t> &boundSnapshotFlagIds,
                                                             std::string_view publisherId,
                                                             std::string_view campaignId) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return kFeatureEnablementFalse;
    }
    const auto flagId = boundSnapshotFlagId(appFeatureId, boundSnapshotFlagIds, *index);
    if (!flagId) {
        return kFeatureEnablementFalse;
    }
    return evalToFeatureEnablement(index->evaluateByIdPublisherCampaign(*flagId, publisherId, campaignId,
                                                                        m_rolloutInvocationSalt));
}

std::uint32_t SnapshotStore::activeSnapshotGeneration() const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    return index ? index->snapshotGeneration : 0;
}

std::uint32_t SnapshotStore::activeBufferIndex() const {
    return m_active.load(std::memory_order_acquire);
}

std::shared_ptr<const FeatureIndex> SnapshotStore::activeIndex() const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    return m_snapshots[idx];
}

std::unique_ptr<FeatureIndex> SnapshotStore::parseFeaturesJson(std::string_view featuresJson) {
    auto index = std::make_unique<FeatureIndex>();
    try {
        const auto parsed = nlohmann::json::parse(featuresJson);
        if (!parsed.contains("features")) {
            return index;
        }
        const SegmentsMap segmentsMap = loadSegmentsMap(parsed);
        const nlohmann::json &featuresNode = parsed["features"];
        const auto eachFeature = [&](const nlohmann::json &feature) {
            FeatureIndex::CompiledFlag compiled;
            compiled.enabled = feature.value("enabled", false);
            const nlohmann::json featureSegments =
                    feature.contains("segments") ? feature["segments"] : nlohmann::json::array();
            if (feature.contains("strategies")) {
                for (const auto &strategyEntry : feature["strategies"]) {
                    compiled.strategies.push_back(
                            ruleFromStrategy(strategyEntry, featureSegments, segmentsMap));
                }
            }
            if (!feature.contains("name") || !feature["name"].is_string()) {
                return;
            }
            const std::string flagName = feature["name"].get<std::string>();
            if (flagName.empty()) {
                return;
            }
            if (index->flagsById.size() >= OptiFlagHandle::kInvalidId) {
                return;
            }
            const std::uint32_t flagId = static_cast<std::uint32_t>(index->flagsById.size());
            if (!index->flagNameToId.emplace(flagName, flagId).second) {
                return;
            }
            index->flagNamesById.push_back(flagName);
            index->flagsById.push_back(std::move(compiled));
        };
        if (featuresNode.is_array()) {
            for (const auto &feature : featuresNode) {
                eachFeature(feature);
            }
        } else if (featuresNode.is_object()) {
            for (const auto &[key, feature] : featuresNode.items()) {
                (void)key;
                eachFeature(feature);
            }
        }
    } catch (const nlohmann::json::exception &) {
        return nullptr;
    }
    index->buildFlagNameLookup();
    return index;
}

}  // namespace unleash::fastpath