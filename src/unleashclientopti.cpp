#include "unleash/unleashclientopti.h"
#include "unleash/api/cprclient.h"
#include <chrono>
#include <fstream>
#include <iostream>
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

UnleashClientOptiBuilder &UnleashClientOptiBuilder::environment(std::string environment) {
    client.m_environment = std::move(environment);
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
      m_snapshotStore(std::make_unique<fastpath::SnapshotStore>()) {}

UnleashClientOpti::UnleashClientOpti(UnleashClientOpti &&other) noexcept
    : m_name(std::move(other.m_name)),
      m_url(std::move(other.m_url)),
      m_instanceId(std::move(other.m_instanceId)),
      m_environment(std::move(other.m_environment)),
      m_authentication(std::move(other.m_authentication)),
      m_registration(other.m_registration),
      m_cacheFilePath(std::move(other.m_cacheFilePath)),
      m_refreshInterval(other.m_refreshInterval),
      m_thread(std::move(other.m_thread)),
      m_stopThread(other.m_stopThread.load()),
      m_isInitialized(other.m_isInitialized.load()),
      m_snapshotStore(std::move(other.m_snapshotStore)),
      m_apiClient(std::move(other.m_apiClient)) {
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
    m_environment = std::move(other.m_environment);
    m_authentication = std::move(other.m_authentication);
    m_registration = other.m_registration;
    m_cacheFilePath = std::move(other.m_cacheFilePath);
    m_refreshInterval = other.m_refreshInterval;
    m_thread = std::move(other.m_thread);
    m_stopThread.store(other.m_stopThread.load());
    m_isInitialized.store(other.m_isInitialized.load());
    m_snapshotStore = std::move(other.m_snapshotStore);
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
        snapshotLoaded = m_snapshotStore->updateFromFeaturesJson(apiFeatures);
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
                if (!m_snapshotStore->updateFromFeaturesJson(featuresResponse)) {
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
    if (context.environment.empty() && !m_environment.empty()) {
        Context evalContext = context;
        evalContext.environment = m_environment;
        return m_snapshotStore->isEnabledOpti(flag, evalContext, defaultValue);
    }
    return m_snapshotStore->isEnabledOpti(flag, context, defaultValue);
}

fastpath::OptiFlagHandle UnleashClientOpti::bindFlag(std::string_view flag) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return {};
    }
    return m_snapshotStore->bindFlag(flag);
}

bool UnleashClientOpti::isEnabledOpti(fastpath::OptiFlagHandle handle, const Context &context) const {
    return isEnabledOpti(handle, context, false);
}

bool UnleashClientOpti::isEnabledOpti(fastpath::OptiFlagHandle handle, const Context &context,
                                      bool defaultValue) const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return false;
    }
    if (context.environment.empty() && !m_environment.empty()) {
        Context evalContext = context;
        evalContext.environment = m_environment;
        return m_snapshotStore->isEnabledOpti(handle, evalContext, defaultValue);
    }
    return m_snapshotStore->isEnabledOpti(handle, context, defaultValue);
}

std::uint32_t UnleashClientOpti::activeSnapshotGeneration() const {
    if (!m_isInitialized.load(std::memory_order_acquire)) {
        return 0;
    }
    return m_snapshotStore->activeSnapshotGeneration();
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
    return m_snapshotStore->updateFromFeaturesJson(buffer.str());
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