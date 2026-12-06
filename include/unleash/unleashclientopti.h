#ifndef UNLEASH_CLIENT_OPTI_H
#define UNLEASH_CLIENT_OPTI_H

#include "unleash/api/apiclient.h"
#include "unleash/context.h"
#include "unleash/export.h"
#include "unleash/fastpath/snapshotstore.h"
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace unleash {

class UnleashClientOptiBuilder;

/**
 * @brief Optimized Unleash client for high-throughput AdServer evaluation.
 *
 * Application integer feature ids are bound to Unleash toggle names once at startup.
 * After each snapshot refresh (active/passive flip), bindings are re-resolved internally by name.
 * Request paths use only @c std::uint32_t feature ids — no per-request flag name lookup.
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

    [[nodiscard]] bool isInitialized() const { return m_isInitialized.load(std::memory_order_acquire); }

    /**
     * @brief Maps @p appFeatureId to @p unleashFeatureName (open-address resolve at bind time only).
     * @return @c false when not initialized or the Unleash name is unknown.
     */
    bool bindFeatureId(std::uint32_t appFeatureId, std::string_view unleashFeatureName);

    /**
     * @brief @return @c {enabled, fullRollout} — @c fullRollout is @c true only when @c enabled and the decision used
     *         @c rollout 100% (no partial bucket).
     */
    [[nodiscard]] fastpath::FeatureEnablement isFeatureEnabled(std::uint32_t featureId) const;

    [[nodiscard]] fastpath::FeatureEnablement isFeatureEnabled(std::uint32_t featureId,
                                                                 const Context &context) const;

    /** @brief @c publisher_id only; @c campaign_id constraints are not supplied. */
    [[nodiscard]] fastpath::FeatureEnablement isPubFeatureEnabled(std::uint32_t featureId,
                                                                  std::string_view publisherId) const;

    /** @brief @c campaign_id only; @c publisher_id constraints are not supplied. */
    [[nodiscard]] fastpath::FeatureEnablement isCampFeatureEnabled(std::uint32_t featureId,
                                                                     std::string_view campaignId) const;

    [[nodiscard]] fastpath::FeatureEnablement isPubCampFeatureEnabled(std::uint32_t featureId,
                                                                      std::string_view publisherId,
                                                                      std::string_view campaignId) const;

    [[nodiscard]] std::uint32_t activeSnapshotGeneration() const;

private:
    UnleashClientOpti(std::string name, std::string url);
    void periodicTask();
    bool loadFeaturesFromCache();
    bool saveFeaturestoCache(const std::string &features) const;
    [[nodiscard]] bool applyFeaturesFromJson(std::string_view featuresJson);
    void refreshFeatureBindings(const fastpath::FeatureIndex &index);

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
    std::mutex m_bindMutex;
    std::vector<std::uint32_t> m_boundSnapshotFlagIds;
    std::vector<std::string> m_featureBindingNames;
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