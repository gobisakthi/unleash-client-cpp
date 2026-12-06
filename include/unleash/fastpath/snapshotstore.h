#ifndef UNLEASH_FASTPATH_SNAPSHOTSTORE_H
#define UNLEASH_FASTPATH_SNAPSHOTSTORE_H

#include "unleash/context.h"
#include "unleash/export.h"
#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace unleash::fastpath {

struct StringHash {
    using is_transparent = void;
    [[nodiscard]] std::size_t operator()(std::string_view value) const noexcept {
        return std::hash<std::string_view>{}(value);
    }
    [[nodiscard]] std::size_t operator()(const std::string &value) const noexcept {
        return std::hash<std::string_view>{}(value);
    }
};

using ValueSet = std::unordered_set<std::string, StringHash, std::equal_to<std::string>>;

struct InConstraint {
    std::string contextName;
    ValueSet values;
};

struct StrategyRule {
    std::vector<InConstraint> constraints;
    std::uint32_t rollout = 100;
    std::string groupId;
    /// Set when a referenced segment id is missing from the configuration document.
    bool segmentResolveFailed = false;
    /// Fast path only supports @c default and @c flexibleRollout strategy types.
    bool unsupportedStrategy = false;
};

struct FlagEval {
    bool known = false;
    bool enabled = false;
};

/// Immutable index built from Unleash feature JSON; safe to read concurrently after publication.
struct FeatureIndex {
    struct CompiledFlag {
        bool enabled = false;
        std::vector<StrategyRule> strategies;
    };

    using FlagMap = std::unordered_map<std::string, CompiledFlag, StringHash, std::equal_to<std::string>>;

    FlagMap flags;

    [[nodiscard]] FlagEval evaluate(std::string_view flagName, const Context &context,
                                    std::atomic<std::uint64_t> &rolloutInvocationSalt) const;
};

/**
 * @brief Lock-free readers, locked writer: double-buffered snapshots for the AdServer hot path.
 *
 * Supported: @c IN constraints (including merged @c segments), @c default and @c flexibleRollout
 * strategies. Rollout uses an internal per-invocation salt unless @c request_id is set in context.
 */
class UNLEASH_EXPORT SnapshotStore {
public:
    SnapshotStore();

    /// @return @c true when JSON was parsed and a new snapshot was published.
    [[nodiscard]] bool updateFromFeaturesJson(std::string_view featuresJson);

    [[nodiscard]] bool isEnabledOpti(std::string_view flagName, const Context &context) const;

    [[nodiscard]] bool isEnabledOpti(std::string_view flagName, const Context &context, bool defaultValue) const;

    [[nodiscard]] std::shared_ptr<const FeatureIndex> activeIndex() const;

private:
    static std::unique_ptr<FeatureIndex> parseFeaturesJson(std::string_view featuresJson);

    std::array<std::shared_ptr<const FeatureIndex>, 2> m_snapshots{};
    std::atomic<std::uint32_t> m_active{0};
    mutable std::atomic<std::uint64_t> m_rolloutInvocationSalt{0};
    std::mutex m_updateMutex;
};

}  // namespace unleash::fastpath

#endif  // UNLEASH_FASTPATH_SNAPSHOTSTORE_H