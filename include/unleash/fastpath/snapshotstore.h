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
#include <optional>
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

/**
 * @brief Pre-resolved feature id for the lock-free hot path (no per-call flag name lookup).
 *
 * Obtain from @ref SnapshotStore::bindFlag or @ref UnleashClientOpti::bindFlag after init.
 * After a configuration refresh, @ref snapshotGeneration no longer matches; re-bind handles.
 */
struct OptiFlagHandle {
    static constexpr std::uint32_t kInvalidId = UINT32_MAX;

    std::uint32_t id = kInvalidId;
    std::uint32_t snapshotGeneration = 0;

    [[nodiscard]] bool valid() const { return id != kInvalidId; }
};

/// Immutable index built from Unleash feature JSON; safe to read concurrently after publication.
struct FeatureIndex {
    struct CompiledFlag {
        bool enabled = false;
        std::vector<StrategyRule> strategies;
    };

    using FlagIdMap = std::unordered_map<std::string, std::uint32_t, StringHash, std::equal_to<std::string>>;

    std::uint32_t snapshotGeneration = 0;
    std::vector<CompiledFlag> flagsById;
    FlagIdMap flagNameToId;

    [[nodiscard]] std::optional<std::uint32_t> flagIdForName(std::string_view flagName) const;

    [[nodiscard]] FlagEval evaluate(std::string_view flagName, const Context &context,
                                    std::atomic<std::uint64_t> &rolloutInvocationSalt) const;

    [[nodiscard]] FlagEval evaluate(OptiFlagHandle handle, const Context &context,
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

    /** @brief Resolves @p flagName once against the active snapshot (string lookup; not on hot path). */
    [[nodiscard]] OptiFlagHandle bindFlag(std::string_view flagName) const;

    [[nodiscard]] bool isEnabledOpti(OptiFlagHandle handle, const Context &context) const;

    /**
     * @brief Handle-based evaluation; invalid or stale handles fail closed (@c false).
     * @p defaultValue is ignored (handles always refer to a bound flag).
     */
    [[nodiscard]] bool isEnabledOpti(OptiFlagHandle handle, const Context &context, bool defaultValue) const;

    /** @brief Generation of the active snapshot; re-bind when it changes after refresh. */
    [[nodiscard]] std::uint32_t activeSnapshotGeneration() const;

    [[nodiscard]] std::shared_ptr<const FeatureIndex> activeIndex() const;

private:
    static std::unique_ptr<FeatureIndex> parseFeaturesJson(std::string_view featuresJson);

    std::array<std::shared_ptr<const FeatureIndex>, 2> m_snapshots{};
    std::atomic<std::uint32_t> m_active{0};
    mutable std::atomic<std::uint64_t> m_rolloutInvocationSalt{0};
    std::atomic<std::uint32_t> m_snapshotGeneration{0};
    std::mutex m_updateMutex;
};

}  // namespace unleash::fastpath

#endif  // UNLEASH_FASTPATH_SNAPSHOTSTORE_H