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
#include <utility>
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

enum class TargetingSlot : std::uint8_t {
    Unknown = 0,
    PublisherId,
    CampaignId,
};

struct InConstraint {
    std::string contextName;
    ValueSet values;
    TargetingSlot slot = TargetingSlot::Unknown;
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
    /// @c true when the winning strategy used @c rollout >= 100 (no partial rollout bucket).
    bool fullRollout = false;
};

/**
 * @brief @c first: enabled; @c second: @c true only when enabled and the winning strategy used @c rollout 100% (no partial bucket).
 */
using FeatureEnablement = std::pair<bool, bool>;

/**
 * @brief Pre-resolved feature id for the lock-free hot path (no per-call flag name lookup).
 *
 * Obtain from @ref SnapshotStore::bindFlag at feature-id bind time (startup / after refresh).
 * Used by @ref SnapshotStore::bindFlag; prefer dense @c std::uint32_t ids on the request path.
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

    struct FeatureNameSlot {
        std::uint64_t nameHash = 0;
        std::uint32_t flagId = OptiFlagHandle::kInvalidId;
        bool occupied = false;
    };

    using FlagIdMap = std::unordered_map<std::string, std::uint32_t, StringHash, std::equal_to<std::string>>;

    std::uint32_t snapshotGeneration = 0;
    std::vector<CompiledFlag> flagsById;
    /// Dense @c flagNamesById[i] is the Unleash name for compiled flag @c i.
    std::vector<std::string> flagNamesById;
    FlagIdMap flagNameToId;
    /// Open-addressed name→id table built at refresh; used on the request path (no per-call @c std::string alloc).
    std::vector<FeatureNameSlot> flagNameSlots;
    std::uint32_t flagNameSlotMask = 0;

    /** @brief Builds @ref flagNameSlots from @ref flagNamesById (refresh thread only). */
    void buildFlagNameLookup();

    [[nodiscard]] std::optional<std::uint32_t> flagIdForName(std::string_view flagName) const;

    [[nodiscard]] FlagEval evaluate(OptiFlagHandle handle, const Context &context,
                                    std::atomic<std::uint64_t> &rolloutInvocationSalt) const;

    /// @brief AdServer fast path: @c publisher_id from @p publisherId; @c campaign_id not evaluated.
    [[nodiscard]] FlagEval evaluatePublisher(OptiFlagHandle handle, std::string_view publisherId,
                                             std::atomic<std::uint64_t> &rolloutInvocationSalt) const;

    /// @brief AdServer fast path: @c publisher_id and @c campaign_id only (no @c Context map).
    [[nodiscard]] FlagEval evaluatePublisherCampaign(OptiFlagHandle handle, std::string_view publisherId,
                                                     std::string_view campaignId,
                                                     std::atomic<std::uint64_t> &rolloutInvocationSalt) const;

    /** @brief Dense-index evaluators (no @ref OptiFlagHandle generation check). */
    [[nodiscard]] FlagEval evaluateById(std::uint32_t flagId, const Context &context,
                                        std::atomic<std::uint64_t> &rolloutInvocationSalt) const;

    [[nodiscard]] FlagEval evaluateByIdPublisher(std::uint32_t flagId, std::string_view publisherId,
                                                 std::atomic<std::uint64_t> &rolloutInvocationSalt) const;

    /// @brief @c campaign_id only; @c publisher_id constraints are not supplied.
    [[nodiscard]] FlagEval evaluateByIdCampaign(std::uint32_t flagId, std::string_view campaignId,
                                                std::atomic<std::uint64_t> &rolloutInvocationSalt) const;

    [[nodiscard]] FlagEval evaluateByIdPublisherCampaign(std::uint32_t flagId, std::string_view publisherId,
                                                         std::string_view campaignId,
                                                         std::atomic<std::uint64_t> &rolloutInvocationSalt) const;
};

/**
 * @brief Lock-free readers, locked writer: double-buffered snapshots for the AdServer hot path.
 *
 * Supported: @c IN constraints (including merged @c segments), @c default and @c flexibleRollout
 * strategies. Partial rollout hashes a stickiness key; without @c request_id in @ref Context a per-thread
 * invocation salt is used (pub/camp fast paths always use per-thread salt).
 */
class UNLEASH_EXPORT SnapshotStore {
public:
    SnapshotStore();

    /** @brief Compiles Unleash feature JSON off the request path (@c nullptr on parse failure). */
    [[nodiscard]] static std::unique_ptr<FeatureIndex> compileFeaturesJson(std::string_view featuresJson);

    /**
     * @brief Publishes a pre-compiled index to the passive snapshot slot.
     * @param beforeActivate When set, invoked after the passive snapshot is written and before the active
     *        slot flips (still under the store update lock).
     * @param afterActivate When set, invoked immediately after the snapshot active slot flips (still under the
     *        store update lock).
     * @return Passive slot index when published; @c std::nullopt when @p built is null.
     */
    [[nodiscard]] std::optional<std::uint32_t> publishCompiledIndex(
            std::unique_ptr<FeatureIndex> built,
            const std::function<void(std::uint32_t passiveSlot, const FeatureIndex &index)> &beforeActivate =
                    nullptr,
            const std::function<void(std::uint32_t passiveSlot)> &afterActivate = nullptr);

    /// @return @c true when JSON was parsed and a new snapshot was published.
    [[nodiscard]] bool updateFromFeaturesJson(std::string_view featuresJson);

    /** @brief Dense snapshot index @p flagId; unknown or out-of-range ids fail closed. */
    [[nodiscard]] FeatureEnablement isFeatureEnabled(std::uint32_t flagId) const;

    [[nodiscard]] FeatureEnablement isFeatureEnabled(std::uint32_t flagId, const Context &context) const;

    [[nodiscard]] FeatureEnablement isPubFeatureEnabled(std::uint32_t flagId,
                                                         std::string_view publisherId) const;

    [[nodiscard]] FeatureEnablement isCampFeatureEnabled(std::uint32_t flagId,
                                                           std::string_view campaignId) const;

    [[nodiscard]] FeatureEnablement isPubCampFeatureEnabled(std::uint32_t flagId,
                                                              std::string_view publisherId,
                                                              std::string_view campaignId) const;

    /**
     * @brief One active-snapshot load: maps @p appFeatureId through @p boundSnapshotFlagIds then evaluates.
     */
    [[nodiscard]] FeatureEnablement evaluateBoundFeature(std::uint32_t appFeatureId,
                                                         const std::vector<std::uint32_t> &boundSnapshotFlagIds)
            const;

    [[nodiscard]] FeatureEnablement evaluateBoundFeature(std::uint32_t appFeatureId,
                                                         const std::vector<std::uint32_t> &boundSnapshotFlagIds,
                                                         const Context &context) const;

    [[nodiscard]] FeatureEnablement evaluateBoundPubFeature(std::uint32_t appFeatureId,
                                                            const std::vector<std::uint32_t> &boundSnapshotFlagIds,
                                                            std::string_view publisherId) const;

    [[nodiscard]] FeatureEnablement evaluateBoundCampFeature(std::uint32_t appFeatureId,
                                                             const std::vector<std::uint32_t> &boundSnapshotFlagIds,
                                                             std::string_view campaignId) const;

    [[nodiscard]] FeatureEnablement evaluateBoundPubCampFeature(std::uint32_t appFeatureId,
                                                                const std::vector<std::uint32_t> &boundSnapshotFlagIds,
                                                                std::string_view publisherId,
                                                                std::string_view campaignId) const;

    /** @brief Resolves a Unleash feature name at bind time (not for per-request use). */
    [[nodiscard]] OptiFlagHandle bindFlag(std::string_view flagName) const;

    /** @brief Generation of the active snapshot (increments on each successful publish). */
    [[nodiscard]] std::uint32_t activeSnapshotGeneration() const;

    /** @brief Active double-buffer slot (@c 0 or @c 1) for the published snapshot. */
    [[nodiscard]] std::uint32_t activeBufferIndex() const;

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