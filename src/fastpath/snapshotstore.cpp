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
    const auto it = context.properties.find(field);
    if (it != context.properties.end()) {
        return it->second;
    }
    return {};
}

[[nodiscard]] bool meetsInConstraint(const InConstraint &constraint, const Context &context) {
    if (constraint.values.empty()) {
        return true;
    }
    const std::string_view value = contextFieldView(context, constraint.contextName);
    if (value.empty()) {
        return false;
    }
    for (const auto &candidate : constraint.values) {
        if (candidate == value) {
            return true;
        }
    }
    return false;
}

[[nodiscard]] bool meetsAllConstraints(const StrategyRule &rule, const Context &context) {
    for (const auto &constraint : rule.constraints) {
        if (!meetsInConstraint(constraint, context)) {
            return false;
        }
    }
    return true;
}

void appendInvocationSaltBytes(std::string &key, const std::uint64_t invocationSalt) {
    for (int shift = 0; shift < 64; shift += 8) {
        key.push_back(static_cast<char>(static_cast<std::uint8_t>(invocationSalt >> shift)));
    }
}

void appendRolloutBaseKey(const StrategyRule &rule, const Context &context, std::string &key) {
    key.clear();
    key.reserve(rule.groupId.size() + 64);
    key.append(rule.groupId);
    for (const auto &constraint : rule.constraints) {
        key.push_back(':');
        key.append(contextFieldView(context, constraint.contextName));
    }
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

thread_local std::string t_stickinessKey;

}  // namespace

FlagEval FeatureIndex::evaluate(std::string_view flagName, const Context &context,
                                 std::atomic<std::uint64_t> &rolloutInvocationSalt) const {
    const auto flagIt = flags.find(std::string(flagName));
    if (flagIt == flags.end()) {
        return {};
    }
    FlagEval result;
    result.known = true;
    if (!flagIt->second.enabled) {
        return result;
    }
    const auto &compiled = flagIt->second;
    if (compiled.strategies.empty()) {
        result.enabled = true;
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
            return result;
        }
        if (strategy.rollout == 0) {
            continue;
        }
        appendRolloutBaseKey(strategy, context, t_stickinessKey);
        if (const auto requestIdIt = context.properties.find(kRequestIdProperty);
            requestIdIt != context.properties.end()) {
            t_stickinessKey.push_back(':');
            t_stickinessKey.append(requestIdIt->second);
        } else {
            appendInvocationSaltBytes(t_stickinessKey,
                                      rolloutInvocationSalt.fetch_add(1, std::memory_order_relaxed));
        }
        if (normalizedMurmur3(t_stickinessKey) <= strategy.rollout) {
            result.enabled = true;
            return result;
        }
    }
    return result;
}

SnapshotStore::SnapshotStore() {
    auto empty = std::make_shared<FeatureIndex>();
    m_snapshots[0] = empty;
    m_snapshots[1] = empty;
}

bool SnapshotStore::updateFromFeaturesJson(std::string_view featuresJson) {
    auto built = parseFeaturesJson(featuresJson);
    if (!built) {
        return false;
    }
    std::lock_guard lock(m_updateMutex);
    const std::uint32_t passive = 1u - m_active.load(std::memory_order_relaxed);
    m_snapshots[passive] = std::shared_ptr<const FeatureIndex>(built.release());
    m_active.store(passive, std::memory_order_release);
    return true;
}

bool SnapshotStore::isEnabledOpti(std::string_view flagName, const Context &context) const {
    return isEnabledOpti(flagName, context, false);
}

bool SnapshotStore::isEnabledOpti(std::string_view flagName, const Context &context, bool defaultValue) const {
    const std::uint32_t idx = m_active.load(std::memory_order_acquire);
    const auto &index = m_snapshots[idx];
    if (!index) {
        return defaultValue;
    }
    const FlagEval eval = index->evaluate(flagName, context, m_rolloutInvocationSalt);
    if (!eval.known) {
        return defaultValue;
    }
    return eval.enabled;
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
            index->flags.emplace(feature["name"].get<std::string>(), std::move(compiled));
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
    return index;
}

}  // namespace unleash::fastpath