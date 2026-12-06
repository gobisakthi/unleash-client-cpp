#ifndef UNLEASH_CLIENT_OPTI_H
#define UNLEASH_CLIENT_OPTI_H

#include "unleash/api/apiclient.h"
#include "unleash/context.h"
#include "unleash/export.h"
#include "unleash/fastpath/snapshotstore.h"
#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>

namespace unleash {

class UnleashClientOptiBuilder;

/**
 * @brief Optimized Unleash client for high-throughput AdServer evaluation.
 *
 * Uses lock-free active/passive buffers for the feature snapshot and the string→handle cache on the request
 * path. Background refresh parses JSON off the hot path, then publishes the snapshot and handle map to the same
 * passive slot and flips both active indices together. Does not replace @ref UnleashClient;
 * use @ref isEnabledOpti
 * instead of @ref UnleashClient::isEnabled when this client is adopted.
 */
class UNLEASH_EXPORT UnleashClientOpti {
public:
    friend class UnleashClientOptiBuilder;

    ~UnleashClientOpti();
    UnleashClientOpti(const UnleashClientOpti &) = delete;
    UnleashClientOpti &operator=(const UnleashClientOpti &) = delete;
    UnleashClientOpti(UnleashClientOpti &&other) noexcept;
    UnleashClientOpti &operator=(UnleashClientOpti &&other) noexcept;

    static UnleashClientOptiBuilder create(std::string name, std::string url);

    void initializeClient();

    /** @return @c true after a successful @ref initializeClient() with a published feature snapshot. */
    [[nodiscard]] bool isInitialized() const { return m_isInitialized.load(std::memory_order_acquire); }

    /**
     * @brief Evaluates using the internal handle cache when @p flag is in the snapshot (index path).
     * @param flag Feature toggle name.
     * @param context Evaluation context; set @c properties (e.g. @c publisher_id, @c campaign_id).
     *        Rollout % uses an internal per-invocation salt; callers do not need @c request_id.
     *        Optional @c request_id makes rollout sticky for repeated evaluations with the same id.
     * @return @c false when the client is not initialized; otherwise the flag evaluation result.
     */
    bool isEnabledOpti(const std::string &flag, const Context &context) const;

    /**
     * @brief Same as isEnabledOpti(flag, context) but returns @p defaultValue only when the flag is
     *        unknown to the snapshot (after cache lookup / refresh-safe resolve).
     * @return @c false when the client is not initialized.
     */
    bool isEnabledOpti(const std::string &flag, const Context &context, bool defaultValue) const;

    /**
     * @brief Resolves a flag name to a handle (optional).
     * String-name overloads bind lazily on first use; refresh publishes a full passive handle-cache buffer.
     */
    [[nodiscard]] fastpath::OptiFlagHandle bindFlag(std::string_view flag) const;

    /** @brief Hot path: no flag name hash/alloc when using a @ref bindFlag handle. */
    bool isEnabledOpti(fastpath::OptiFlagHandle handle, const Context &context) const;

    /**
     * @brief Same as handle overload; @p defaultValue is ignored (invalid/stale handles return @c false).
     */
    bool isEnabledOpti(fastpath::OptiFlagHandle handle, const Context &context, bool defaultValue) const;

    /** @brief Hot path: @c publisher_id only (see @ref fastpath::SnapshotStore::isEnabledOpti). */
    bool isEnabledOpti(fastpath::OptiFlagHandle handle, std::string_view publisherId) const;

    /** @brief Hot path: @c publisher_id + @c campaign_id (no @c Context @c properties map). */
    bool isEnabledOpti(fastpath::OptiFlagHandle handle, std::string_view publisherId,
                       std::string_view campaignId) const;

    /**
     * @brief AdServer API: flag name + @c publisher_id (lazy internal @ref bindFlag on first use).
     */
    bool isEnabledOpti(std::string_view flag, std::string_view publisherId) const;

    /**
     * @brief AdServer API: flag name + pub/camp; uses internal handle cache (one map lookup).
     * Unknown flag names fail closed (@c false). Slightly slower than the @ref OptiFlagHandle overload.
     */
    bool isEnabledOpti(std::string_view flag, std::string_view publisherId,
                       std::string_view campaignId) const;

    /** @copydoc fastpath::SnapshotStore::activeSnapshotGeneration */
    [[nodiscard]] std::uint32_t activeSnapshotGeneration() const;

private:
    using FlagHandleCache = std::unordered_map<std::string, fastpath::OptiFlagHandle, fastpath::StringHash,
                                              std::equal_to<>>;

    UnleashClientOpti(std::string name, std::string url);
    void periodicTask();
    bool loadFeaturesFromCache();
    bool saveFeaturestoCache(const std::string &features) const;
    [[nodiscard]] bool applyFeaturesFromJson(std::string_view featuresJson);
    void publishSnapshotAndHandleCache(std::unique_ptr<fastpath::FeatureIndex> built);
    /** Best-effort; never blocks callers (used after live @ref bindFlag on cache miss/stale). */
    void tryUpsertCachedHandle(std::string_view flag, fastpath::OptiFlagHandle handle) const;
    [[nodiscard]] const FlagHandleCache *activeFlagHandleCachePtr() const;
    [[nodiscard]] std::optional<fastpath::OptiFlagHandle> findCachedHandle(std::string_view flag) const;
    /** Cached handle when fresh; otherwise live @ref bindFlag and store for subsequent calls. */
    [[nodiscard]] std::optional<fastpath::OptiFlagHandle> resolveFlagHandle(std::string_view flag) const;

    std::string m_name;
    std::string m_url;
    std::string m_instanceId;
    std::string m_authentication;
    bool m_registration = false;
    std::string m_cacheFilePath;
    unsigned int m_refreshInterval = 15000;
    std::thread m_thread;
    std::atomic<bool> m_stopThread{false};
    std::atomic<bool> m_isInitialized{false};
    std::mutex m_initMutex;
    std::unique_ptr<fastpath::SnapshotStore> m_snapshotStore;
    mutable std::mutex m_flagHandleCacheUpdateMutex;
    mutable std::array<std::shared_ptr<const FlagHandleCache>, 2> m_flagHandleCaches{};
    mutable std::atomic<std::uint32_t> m_activeFlagHandleCache{0};
    std::shared_ptr<ApiClient> m_apiClient;
    static constexpr unsigned int k_pollInterval = 500;
};

class UNLEASH_EXPORT UnleashClientOptiBuilder {
public:
    explicit UnleashClientOptiBuilder(std::string appName, std::string url);

    UnleashClientOpti build() { return std::move(client); }

    UnleashClientOptiBuilder &instanceId(std::string instanceId);
    UnleashClientOptiBuilder &refreshInterval(unsigned int refreshInterval);
    UnleashClientOptiBuilder &apiClient(std::shared_ptr<ApiClient> apiClient);
    UnleashClientOptiBuilder &authentication(std::string authentication);
    UnleashClientOptiBuilder &registration(bool registration);
    UnleashClientOptiBuilder &cacheFilePath(std::string cacheFilePath);

private:
    UnleashClientOpti client;
};

}  // namespace unleash

#endif  // UNLEASH_CLIENT_OPTI_H