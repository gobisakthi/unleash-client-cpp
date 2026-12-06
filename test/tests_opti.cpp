#include "unleash/api/apiclient.h"
#include "unleash/context.h"
#include "unleash/fastpath/snapshotstore.h"
#include "unleash/unleashclientopti.h"
#include "unleash/utils/murmur3hash.h"
#include <atomic>
#include <gtest/gtest.h>
#include <memory>
#include <string>

namespace {

constexpr std::uint32_t kSnapshotFeature1Id = 0;
constexpr std::uint32_t kAppFeature1Id = 1;

constexpr const char *kFeatureJson = R"({
  "features": [{
    "name": "feature1",
    "enabled": true,
    "strategies": [{
      "name": "flexibleRollout",
      "parameters": {"groupId": "adserver-test", "rollout": "10", "stickiness": "default"},
      "constraints": [
        {"contextName": "publisher_id", "operator": "IN", "values": ["123"]},
        {"contextName": "campaign_id", "operator": "IN", "values": ["456"]}
      ]
    }]
  }]
})";

unleash::Context makePubCampContext(std::string publisherId, std::string campaignId) {
    unleash::Context context;
    context.properties["publisher_id"] = std::move(publisherId);
    context.properties["campaign_id"] = std::move(campaignId);
    return context;
}

class StubFeaturesApiClient : public unleash::ApiClient {
public:
    explicit StubFeaturesApiClient(std::string features) : m_features(std::move(features)) {}

    std::string features() override { return m_features; }
    bool registration(unsigned int /*refreshInterval*/) override { return true; }
    bool metrics(const std::string & /*metrics*/) override { return true; }

private:
    std::string m_features;
};

}  // namespace

TEST(UnleashClientOpti, IsFeatureEnabledBeforeInitReturnsFalse) {
    const auto client = unleash::UnleashClientOpti::create("test-app", "http://127.0.0.1/unused").build();
    EXPECT_FALSE(client.isInitialized());
    EXPECT_FALSE(client.isFeatureEnabled(kAppFeature1Id, makePubCampContext("123", "456")));
}

TEST(UnleashClientOpti, BindFeatureIdFailsBeforeInit) {
    auto client = unleash::UnleashClientOpti::create("test-app", "http://127.0.0.1/unused").build();
    EXPECT_FALSE(client.bindFeatureId(kAppFeature1Id, "feature1"));
}

TEST(UnleashClientOpti, BindAndEvalByAppIdAfterInit) {
    auto api = std::make_shared<StubFeaturesApiClient>(kFeatureJson);
    auto client = unleash::UnleashClientOpti::create("test-app", "http://127.0.0.1/unused")
                          .apiClient(api)
                          .build();
    client.initializeClient();
    ASSERT_TRUE(client.isInitialized());
    ASSERT_TRUE(client.bindFeatureId(kAppFeature1Id, "feature1"));
    EXPECT_TRUE(client.isPubCampFeatureEnabled(kAppFeature1Id, "123", "456"));
    EXPECT_FALSE(client.isPubCampFeatureEnabled(kAppFeature1Id, "999", "456"));
    EXPECT_FALSE(client.isPubCampFeatureEnabled(kAppFeature1Id + 99, "123", "456"));
}

TEST(SnapshotStoreOpti, DisabledWhenGlobalFlagOff) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(
            R"({"features":[{"name":"feature1","enabled":false,"strategies":[]}]})"));

    EXPECT_FALSE(store.isFeatureEnabled(kSnapshotFeature1Id, makePubCampContext("123", "456")));
}

TEST(SnapshotStoreOpti, DisabledWhenPublisherCampaignMismatch) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));

    EXPECT_FALSE(store.isFeatureEnabled(kSnapshotFeature1Id, makePubCampContext("999", "456")));
    EXPECT_FALSE(store.isFeatureEnabled(kSnapshotFeature1Id, makePubCampContext("123", "999")));
}

TEST(SnapshotStoreOpti, RolloutTenPercentWithoutClientRequestId) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));

    const auto context = makePubCampContext("123", "456");
    int enabledCount = 0;
    for (int i = 0; i < 50; ++i) {
        if (store.isFeatureEnabled(kSnapshotFeature1Id, context)) {
            ++enabledCount;
        }
    }
    EXPECT_LE(enabledCount, 15);
    EXPECT_GT(enabledCount, 0);
}

TEST(SnapshotStoreOpti, PubCampFastPathBySnapshotId) {
    static constexpr const char *kPubCampRollout100 = R"({
      "features": [{
        "name": "feature1",
        "enabled": true,
        "strategies": [{
          "name": "flexibleRollout",
          "parameters": {"groupId": "g1", "rollout": "100", "stickiness": "default"},
          "constraints": [
            {"contextName": "publisher_id", "operator": "IN", "values": ["123"]},
            {"contextName": "campaign_id", "operator": "IN", "values": ["456"]}
          ]
        }]
      }]
    })";

    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kPubCampRollout100));

    EXPECT_TRUE(store.isPubCampFeatureEnabled(kSnapshotFeature1Id, "123", "456"));
    EXPECT_FALSE(store.isPubCampFeatureEnabled(kSnapshotFeature1Id, "999", "456"));
    EXPECT_FALSE(store.isPubCampFeatureEnabled(kSnapshotFeature1Id, "123", "999"));
    EXPECT_FALSE(store.isPubCampFeatureEnabled(kSnapshotFeature1Id + 99, "123", "456"));
}

TEST(SnapshotStoreOpti, PubOnlyFastPathFailsWhenCampaignConstraintPresent) {
    static constexpr const char *kPubCampRollout100 = R"({
      "features": [{
        "name": "feature1",
        "enabled": true,
        "strategies": [{
          "name": "flexibleRollout",
          "parameters": {"groupId": "g1", "rollout": "100", "stickiness": "default"},
          "constraints": [
            {"contextName": "publisher_id", "operator": "IN", "values": ["123"]},
            {"contextName": "campaign_id", "operator": "IN", "values": ["456"]}
          ]
        }]
      }]
    })";

    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kPubCampRollout100));
    EXPECT_TRUE(store.isFeatureEnabled(kSnapshotFeature1Id, makePubCampContext("123", "456")));
    EXPECT_FALSE(store.isPubFeatureEnabled(kSnapshotFeature1Id, "123"));
}

TEST(SnapshotStoreOpti, CampOnlyFastPathFailsWhenPublisherConstraintPresent) {
    static constexpr const char *kPubCampRollout100 = R"({
      "features": [{
        "name": "feature1",
        "enabled": true,
        "strategies": [{
          "name": "flexibleRollout",
          "parameters": {"groupId": "g1", "rollout": "100", "stickiness": "default"},
          "constraints": [
            {"contextName": "publisher_id", "operator": "IN", "values": ["123"]},
            {"contextName": "campaign_id", "operator": "IN", "values": ["456"]}
          ]
        }]
      }]
    })";

    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kPubCampRollout100));
    EXPECT_TRUE(store.isFeatureEnabled(kSnapshotFeature1Id, makePubCampContext("123", "456")));
    EXPECT_FALSE(store.isCampFeatureEnabled(kSnapshotFeature1Id, "456"));
}

TEST(SnapshotStoreOpti, BindFlagResolvesNameForStartupBind) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));

    const auto handle = store.bindFlag("feature1");
    ASSERT_TRUE(handle.valid());
    EXPECT_EQ(handle.id, kSnapshotFeature1Id);

    unleash::Context context = makePubCampContext("123", "456");
    context.properties["request_id"] = "parity-check";
    EXPECT_EQ(store.isFeatureEnabled(handle.id, context),
              store.isFeatureEnabled(kSnapshotFeature1Id, context));
}

TEST(SnapshotStoreOpti, UnknownSnapshotIdFailsClosed) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));
    EXPECT_FALSE(store.isFeatureEnabled(50, makePubCampContext("123", "456")));
}

TEST(SnapshotStoreOpti, OpenAddressFlagNameLookupManyFeatures) {
    std::string featuresJson = R"({"features":[)";
    constexpr int kFlagCount = 55;
    for (int i = 0; i < kFlagCount; ++i) {
        if (i > 0) {
            featuresJson += ',';
        }
        featuresJson += R"({"name":"feature_)" + std::to_string(i) + R"(","enabled":true,"strategies":[]})";
    }
    featuresJson += "]}";

    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(featuresJson));

    unleash::Context context;
    for (int i = 0; i < kFlagCount; ++i) {
        const std::string name = "feature_" + std::to_string(i);
        const auto handle = store.bindFlag(name);
        ASSERT_TRUE(handle.valid()) << name;
        EXPECT_EQ(handle.id, static_cast<std::uint32_t>(i));
        EXPECT_TRUE(store.isFeatureEnabled(static_cast<std::uint32_t>(i), context));
    }
    EXPECT_FALSE(store.bindFlag("feature_not_present").valid());
}

TEST(SnapshotStoreOpti, SnapshotDenseIdStableAcrossRefresh) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));

    unleash::Context context = makePubCampContext("123", "456");
    context.properties["request_id"] = "sticky";
    EXPECT_TRUE(store.isFeatureEnabled(kSnapshotFeature1Id, context));

    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));
    EXPECT_TRUE(store.isFeatureEnabled(kSnapshotFeature1Id, context));
}

TEST(Murmur3Hash, JoinMatchesConcatenationForRolloutKeyShape) {
    const std::string_view parts[] = {"adserver-test", ":", "123", ":", "456", std::string_view("\0\1\2\3\4\5\6\7", 8)};
    std::string concat;
    concat.reserve(64);
    for (const std::string_view part : parts) {
        concat.append(part);
    }
    EXPECT_EQ(unleash::normalizedMurmur3(concat), unleash::normalizedMurmur3Join(parts, std::size(parts)));
}

TEST(SnapshotStoreOpti, OptiFlagHandleStaleAfterRefresh) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));
    const auto handle = store.bindFlag("feature1");
    ASSERT_TRUE(handle.valid());

    unleash::Context context = makePubCampContext("123", "456");
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));

    const auto index = store.activeIndex();
    ASSERT_TRUE(index);
    std::atomic<std::uint64_t> rolloutSalt{0};
    const unleash::fastpath::FlagEval stale = index->evaluate(handle, context, rolloutSalt);
    EXPECT_FALSE(stale.known);

    const auto rebound = store.bindFlag("feature1");
    ASSERT_TRUE(rebound.valid());
    EXPECT_NE(handle.snapshotGeneration, rebound.snapshotGeneration);
    const unleash::fastpath::FlagEval fresh = index->evaluate(rebound, context, rolloutSalt);
    EXPECT_TRUE(fresh.known);
    EXPECT_TRUE(store.isFeatureEnabled(rebound.id, context));
}