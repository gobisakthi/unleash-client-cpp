#include "unleash/unleashclientopti.h"
#include "unleash/api/cprclient.h"
#include <chrono>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <thread>

namespace unleash {

UnleashClientOptiBuilder UnleashClientOpti::create(std::string name, std::string url) {
    return UnleashClientOptiBuilder{std::move(name), std::move(url)};
}

UnleashClientOptiBuilder::UnleashClientOptiBuilder(std::string appName, std::string url)
    : client(std::move(appName), std::move(url)) {}

UnleashClientOptiBuilder &UnleashClientOptiBuilder::instanceId(std::string instanceId) {
    client.m_instanceId = std::move(instanceId);
    return *this;
}

UnleashClientOptiBuilder &UnleashClientOptiBuilder::refreshInterval(unsigned int refreshInterval) {
    client.m_refreshInterval = refreshInterval;
    return *this;
}

UnleashClientOptiBuilder &UnleashClientOptiBuilder::apiClient(std::shared_ptr<ApiClient> apiClient) {
    client.m_apiClient = std::move(apiClient);
    return *this;
}

UnleashClientOptiBuilder &UnleashClientOptiBuilder::authentication(std::string authentication) {
    client.m_authentication = std::move(authentication);
    return *this;
}

UnleashClientOptiBuilder &UnleashClientOptiBuilder::registration(bool registration) {
    client.m_registration = registration;
    return *this;
}

UnleashClientOptiBuilder &UnleashClientOptiBuilder::cacheFilePath(std::string cacheFilePath) {
    client.m_cacheFilePath = std::move(cacheFilePath);
    return *this;
}

UnleashClientOpti::UnleashClientOpti(std::string name, std::string url)
    : m_name(std::move(name)),
      m_url(std::move(url)),
      m_snapshotStore(std::make_unique<fastpath::SnapshotStore>()) {
    const auto empty = std::make_shared<FlagHandleCache>();
    m_flagHandleCaches[0] = empty;
    m_flagHandleCaches[1] = empty;
}

UnleashClientOpti::UnleashClientOpti(UnleashClientOpti &&other) noexcept
    : m_name(std::move(other.m_name)),
      m_url(std::move(other.m_url)),
      m_instanceId(std::move(other.m_instanceId)),
      m_authentication(std::move(other.m_authentication)),
      m_registration(other.m_registration),
      m_cacheFilePath(std::move(other.m_cacheFilePath)),
      m_refreshInterval(other.m_refreshInterval),
      m_thread(std::move(other.m_thread)),
      m_stopThread(other.m_stopThread.load()),
      m_isInitialized(other.m_isInitialized.load()),
      m_snapshotStore(std::move(other.m_snapshotStore)),
      m_apiClient(std::move(other.m_apiClient)) {
    m_flagHandleCaches = other.m_flagHandleCaches;
    m_activeFlagHandleCache.store(other.m_activeFlagHandleCache.load(std::memory_order_relaxed),
                                  std::memory_order_relaxed);
    const auto empty = std::make_shared<FlagHandleCache>();
    other.m_flagHandleCaches[0] = empty;
    other.m_flagHandleCaches[1] = empty;
    other.m_activeFlagHandleCache.store(0, std::memory_order_relaxed);
    other.m_isInitialized.store(false, std::memory_order_relaxed);
    other.m_stopThread.store(true, std::memory_order_relaxed);
}

UnleashClientOpti &UnleashClientOpti::operator=(UnleashClientOpti &&other) noexcept {
    if (this == &other) {
        return *this;
    }
    m_stopThread = true;
    if (m_thread.joinable()) {
        m_thread.join();
    }
    m_name = std::move(other.m_name);
    m_url = std::move(other.m_url);
    m_instanceId = std::move(other.m_instanceId);
    m_authentication = std::move(other.m_authentication);
    m_registration = other.m_registration;
    m_cacheFilePath = std::move(other.m_cacheFilePath);
    m_refreshInterval = other.m_refreshInterval;
    m_thread = std::move(other.m_thread);
    m_stopThread.store(other.m_stopThread.load());
    m_isInitialized.store(other.m_isInitialized.load());
    m_snapshotStore = std::move(other.m_snapshotStore);
    m_flagHandleCaches = other.m_flagHandleCaches;
    m_activeFlagHandleCache.store(other.m_activeFlagHandleCache.load(std::memory_order_relaxed),
                                  std::memory_order_relaxed);
    const auto empty = std::make_shared<FlagHandleCache>();
    other.m_flagHandleCaches[0] = empty;
    other.m_flagHandleCaches[1] = empty;
    other.m_activeFlagHandleCache.store(0, std::memory_order_relaxed);
    m_apiClient = std::move(other.m_apiClient);
    other.m_isInitialized.store(false, std::memory_order_relaxed);
    other.m_stopThread.store(true, std::memory_order_relaxed);
    return *this;
}

UnleashClientOpti::~UnleashClientOpti() {
    m_stopThread = true;
    if (m_thread.joinable()) {
        m_thread.join();
    }
}

void UnleashClientOpti::initializeClient() {
    if (m_isInitialized.load(std::memory_order_acquire)) {
        return;
    }
    std::lock_guard initLock(m_initMutex);
    if (m_isInitialized.load(std::memory_order_relaxed)) {
        return;
    }
    if (m_apiClient == nullptr) {
        m_apiClient = std::make_shared<CprClient>(m_url, m_name, m_instanceId, m_authentication);
    }
    if (m_registration && !m_apiClient->registration(m_refreshInterval)) {
        std::cerr << "Unable to register an Unleash ClientOpti instance." << std::endl;
        return;
    }
    bool snapshotLoaded = false;
    if (auto apiFeatures = m_apiClient->features(); apiFeatures.empty()) {
        snapshotLoaded = loadFeaturesFromCache();
        if (!snapshotLoaded) {
            std::cerr << "Unleash ClientOpti: no server response and no cache." << std::endl;
            return;
        }
    } else {
        saveFeaturestoCache(apiFeatures);
        snapshotLoaded = applyFeaturesFromJson(apiFeatures);
        if (!snapshotLoaded) {
            std::cerr << "Unleash ClientOpti: failed to parse feature configuration from server." << std::endl;
            snapshotLoaded = loadFeaturesFromCache();
        }
    }
    if (!snapshotLoaded) {
        std::cerr << "Unleash ClientOpti: could not load a valid feature snapshot." << std::endl;
        return;
    }
    m_thread = std::thread(&UnleashClientOpti::periodicTask, this);
    m_isInitialized.store(true, std::memory_order_release);
}

void UnleashClientOpti::periodicTask() {
    unsigned long globalTimer = 0;
    while (!m_stopThread) {
        std::this_thread::sleep_for(std::chrono::milliseconds(k_pollInterval));
        globalTimer += k_pollInterval;
        if (globalTimer >= m_refreshInterval) {
            globalTimer = 0;
            auto featuresResponse = m_apiClient->features();
            if (!featuresResponse.empty()) {
                saveFeaturestoCache(featuresResponse);
                if (!applyFeaturesFromJson(featuresResponse)) {
                    std::cerr << "Unleash ClientOpti: refresh ignored invalid feature JSON." << std::endl;
                }
            } else if (!loadFeaturesFromCache()) {
                std::cerr << "Unleash ClientOpti: refresh failed (empty response, no cache)." << std::endl;
            }
        }
    }
}

bool UnleashClientOpti::isEnabledOpti(const std::string &flag, const Context &context) const {
    return isEnabledOpti(flag, context, false);
}

bool UnleashClientOpti::isEnabledOpti(const std::string &flag, const Context &context,
                                      bool defaultValue) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return false;
    }
    if (const auto handle = resolveFlagHandle(flag); handle.has_value()) {
        return m_snapshotStore->isEnabledOpti(*handle, context, defaultValue);
    }
    return m_snapshotStore->isEnabledOpti(flag, context, defaultValue);
}

fastpath::OptiFlagHandle UnleashClientOpti::bindFlag(std::string_view flag) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return {};
    }
    if (const auto handle = resolveFlagHandle(flag); handle.has_value()) {
        return *handle;
    }
    return {};
}

bool UnleashClientOpti::isEnabledOpti(fastpath::OptiFlagHandle handle, const Context &context) const {
    return isEnabledOpti(handle, context, false);
}

bool UnleashClientOpti::isEnabledOpti(fastpath::OptiFlagHandle handle, const Context &context,
                                      bool defaultValue) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return false;
    }
    return m_snapshotStore->isEnabledOpti(handle, context, defaultValue);
}

bool UnleashClientOpti::isEnabledOpti(fastpath::OptiFlagHandle handle, std::string_view publisherId) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return false;
    }
    return m_snapshotStore->isEnabledOpti(handle, publisherId);
}

bool UnleashClientOpti::isEnabledOpti(fastpath::OptiFlagHandle handle, std::string_view publisherId,
                                      std::string_view campaignId) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return false;
    }
    return m_snapshotStore->isEnabledOpti(handle, publisherId, campaignId);
}

std::uint32_t UnleashClientOpti::activeSnapshotGeneration() const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return 0;
    }
    return m_snapshotStore->activeSnapshotGeneration();
}

bool UnleashClientOpti::applyFeaturesFromJson(std::string_view featuresJson) {
    auto built = fastpath::SnapshotStore::compileFeaturesJson(featuresJson);
    if (!built) {
        return false;
    }
    publishSnapshotAndHandleCache(std::move(built));
    return true;
}

void UnleashClientOpti::publishSnapshotAndHandleCache(std::unique_ptr<fastpath::FeatureIndex> built) {
    std::lock_guard cacheLock(m_flagHandleCacheUpdateMutex);
    (void)m_snapshotStore->publishCompiledIndex(
            std::move(built),
            [this](const std::uint32_t passiveSlot, const fastpath::FeatureIndex &index) {
                auto cache = std::make_shared<FlagHandleCache>();
                cache->reserve(index.flagNameToId.size());
                for (const auto &entry : index.flagNameToId) {
                    cache->emplace(
                            entry.first,
                            fastpath::OptiFlagHandle{entry.second, index.snapshotGeneration});
                }
                m_flagHandleCaches[passiveSlot] = std::move(cache);
            },
            [this](const std::uint32_t passiveSlot) {
                m_activeFlagHandleCache.store(passiveSlot, std::memory_order_release);
            });
}

auto UnleashClientOpti::activeFlagHandleCachePtr() const -> const FlagHandleCache * {
    const std::uint32_t cacheSlot = m_activeFlagHandleCache.load(std::memory_order_acquire);
    const auto &cache = m_flagHandleCaches[cacheSlot];
    return cache ? cache.get() : nullptr;
}

std::optional<fastpath::OptiFlagHandle> UnleashClientOpti::findCachedHandle(std::string_view flag) const {
    const auto *cache = activeFlagHandleCachePtr();
    if (cache == nullptr || cache->empty()) {
        return std::nullopt;
    }
    // C++17/GCC 11: unordered_map has no heterogeneous find; reuse a thread_local key buffer.
    thread_local std::string lookupKey;
    lookupKey.assign(flag.data(), flag.size());
    const auto handleIt = cache->find(lookupKey);
    if (handleIt == cache->end()) {
        return std::nullopt;
    }
    return handleIt->second;
}

void UnleashClientOpti::tryUpsertCachedHandle(std::string_view flag,
                                               fastpath::OptiFlagHandle handle) const {
    std::unique_lock updateLock(m_flagHandleCacheUpdateMutex, std::try_to_lock);
    if (!updateLock.owns_lock()) {
        return;
    }
    const std::uint32_t active = m_activeFlagHandleCache.load(std::memory_order_relaxed);
    auto writable = std::make_shared<FlagHandleCache>();
    if (const auto &existing = m_flagHandleCaches[active]) {
        *writable = *existing;
    }
    writable->insert_or_assign(std::string(flag), handle);
    const std::uint32_t passive = 1u - active;
    m_flagHandleCaches[passive] = std::shared_ptr<const FlagHandleCache>(std::move(writable));
    m_activeFlagHandleCache.store(passive, std::memory_order_release);
}

std::optional<fastpath::OptiFlagHandle> UnleashClientOpti::resolveFlagHandle(std::string_view flag) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return std::nullopt;
    }
    if (const auto cached = findCachedHandle(flag); cached.has_value()) {
        if (cached->snapshotGeneration == m_snapshotStore->activeSnapshotGeneration()) {
            return cached;
        }
    }
    const auto bound = m_snapshotStore->bindFlag(flag);
    if (!bound.valid()) {
        return std::nullopt;
    }
    tryUpsertCachedHandle(flag, bound);
    return bound;
}

bool UnleashClientOpti::isEnabledOpti(std::string_view flag, std::string_view publisherId) const {
    const auto handle = resolveFlagHandle(flag);
    if (!handle.has_value()) {
        return false;
    }
    return m_snapshotStore->isEnabledOpti(*handle, publisherId);
}

bool UnleashClientOpti::isEnabledOpti(std::string_view flag, std::string_view publisherId,
                                      std::string_view campaignId) const {
    const auto handle = resolveFlagHandle(flag);
    if (!handle.has_value()) {
        return false;
    }
    return m_snapshotStore->isEnabledOpti(*handle, publisherId, campaignId);
}

bool UnleashClientOpti::loadFeaturesFromCache() {
    if (m_cacheFilePath.empty()) {
        return false;
    }
    std::ifstream cacheFile(m_cacheFilePath);
    if (!cacheFile.is_open()) {
        return false;
    }
    std::stringstream buffer;
    buffer << cacheFile.rdbuf();
    return applyFeaturesFromJson(buffer.str());
}

bool UnleashClientOpti::saveFeaturestoCache(const std::string &features) const {
    if (m_cacheFilePath.empty()) {
        return false;
    }
    std::ofstream cacheFile(m_cacheFilePath);
    if (!cacheFile.is_open()) {
        return false;
    }
    cacheFile << features;
    return true;
}

}  // namespace unleash