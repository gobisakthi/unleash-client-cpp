#include "unleash/context.h"
#include "unleash/fastpath/snapshotstore.h"
#include "unleash/unleashclientopti.h"
#include <gtest/gtest.h>

namespace {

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

constexpr const char *kGlobalRollout20Json = R"({
  "features": [{
    "name": "featurex",
    "enabled": true,
    "strategies": [{
      "name": "flexibleRollout",
      "parameters": {"groupId": "global", "rollout": "20", "stickiness": "default"}
    }]
  }]
})";

constexpr const char *kPubRollout20Json = R"({
  "features": [{
    "name": "featurex",
    "enabled": true,
    "strategies": [{
      "name": "flexibleRollout",
      "parameters": {"groupId": "pub-rollout", "rollout": "20", "stickiness": "default"},
      "constraints": [
        {"contextName": "publisher_id", "operator": "IN", "values": ["111"]}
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

unleash::Context makePubContext(std::string publisherId) {
    unleash::Context context;
    context.properties["publisher_id"] = std::move(publisherId);
    return context;
}

}  // namespace

TEST(UnleashClientOpti, IsEnabledOptiBeforeInitReturnsFalse) {
    const auto client = unleash::UnleashClientOpti::create("test-app", "http://127.0.0.1/unused").build();
    EXPECT_FALSE(client.isInitialized());
    EXPECT_FALSE(client.isEnabledOpti("feature1", makePubCampContext("123", "456")));
    EXPECT_FALSE(client.isEnabledOpti("feature1", makePubCampContext("123", "456"), true));
}

TEST(SnapshotStoreOpti, DisabledWhenGlobalFlagOff) {
    unleash::fastpath::SnapshotStore store;
    store.updateFromFeaturesJson(R"({"features":[{"name":"feature1","enabled":false,"strategies":[]}]})");

    EXPECT_FALSE(store.isEnabledOpti("feature1", makePubCampContext("123", "456")));
}

TEST(SnapshotStoreOpti, MergesFeatureAndStrategySegments) {
    static constexpr const char *kSegmentJson = R"({
      "segments": [{
        "id": 1,
        "constraints": [
          {"contextName": "publisher_id", "operator": "IN", "values": ["123"]}
        ]
      }],
      "features": [{
        "name": "feature1",
        "enabled": true,
        "segments": [1],
        "strategies": [{
          "name": "flexibleRollout",
          "parameters": {"groupId": "g1", "rollout": "100", "stickiness": "default"},
          "constraints": [
            {"contextName": "campaign_id", "operator": "IN", "values": ["456"]}
          ]
        }]
      }]
    })";

    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kSegmentJson));
    EXPECT_TRUE(store.isEnabledOpti("feature1", makePubCampContext("123", "456")));
    EXPECT_FALSE(store.isEnabledOpti("feature1", makePubCampContext("999", "456")));
    EXPECT_FALSE(store.isEnabledOpti("feature1", makePubCampContext("123", "999")));
}

TEST(SnapshotStoreOpti, DisabledWhenPublisherCampaignMismatch) {
    unleash::fastpath::SnapshotStore store;
    store.updateFromFeaturesJson(kFeatureJson);

    EXPECT_FALSE(store.isEnabledOpti("feature1", makePubCampContext("999", "456")));
    EXPECT_FALSE(store.isEnabledOpti("feature1", makePubCampContext("123", "999")));
}

TEST(SnapshotStoreOpti, RolloutTenPercentWithoutClientRequestId) {
    unleash::fastpath::SnapshotStore store;
    store.updateFromFeaturesJson(kFeatureJson);

    const auto context = makePubCampContext("123", "456");
    int enabledCount = 0;
    for (int i = 0; i < 50; ++i) {
        if (store.isEnabledOpti("feature1", context)) {
            ++enabledCount;
        }
    }
    EXPECT_EQ(enabledCount, 3);
}

TEST(SnapshotStoreOpti, RolloutTwentyPercentGlobalEmptyContext) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kGlobalRollout20Json));

    unleash::Context emptyContext;
    int enabledCount = 0;
    for (int i = 0; i < 100; ++i) {
        if (store.isEnabledOpti("featurex", emptyContext)) {
            ++enabledCount;
        }
    }
    EXPECT_EQ(enabledCount, 21);
}

TEST(SnapshotStoreOpti, RolloutTwentyPercentPublisherTargeting) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kPubRollout20Json));

    int enabledCount = 0;
    for (int i = 0; i < 100; ++i) {
        const auto context = (i < 50) ? makePubContext("111") : makePubContext("222");
        if (store.isEnabledOpti("featurex", context)) {
            ++enabledCount;
        }
    }
    EXPECT_EQ(enabledCount, 15);
}

TEST(SnapshotStoreOpti, OptionalRequestIdKeepsRolloutSticky) {
    unleash::fastpath::SnapshotStore store;
    store.updateFromFeaturesJson(kFeatureJson);

    unleash::Context context = makePubCampContext("123", "456");
    context.properties["request_id"] = "stable-id";
    const bool first = store.isEnabledOpti("feature1", context);
    for (int i = 0; i < 100; ++i) {
        EXPECT_EQ(first, store.isEnabledOpti("feature1", context));
    }
}

TEST(SnapshotStoreOpti, InvalidJsonKeepsPreviousSnapshot) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));
    unleash::Context context = makePubCampContext("123", "456");
    context.properties["request_id"] = "sticky-check";
    const bool before = store.isEnabledOpti("feature1", context);
    EXPECT_FALSE(store.updateFromFeaturesJson("{ not valid json"));
    EXPECT_EQ(before, store.isEnabledOpti("feature1", context));
}

TEST(SnapshotStoreOpti, PubCampFastPathMatchesContextForPubRollout) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kPubRollout20Json));

    const auto handle = store.bindFlag("featurex");
    ASSERT_TRUE(handle.valid());

    int fastEnabled = 0;
    int contextEnabled = 0;
    for (int i = 0; i < 100; ++i) {
        if (store.isEnabledOpti(handle, "111")) {
            ++fastEnabled;
        }
        if (store.isEnabledOpti("featurex", makePubContext("111"))) {
            ++contextEnabled;
        }
    }
    EXPECT_EQ(fastEnabled, contextEnabled);
    EXPECT_EQ(fastEnabled, 15);
}

TEST(SnapshotStoreOpti, PubCampFastPathMatchesContextForPubAndCampaign) {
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

    const auto handle = store.bindFlag("feature1");
    ASSERT_TRUE(handle.valid());

    const auto matching = makePubCampContext("123", "456");
    EXPECT_TRUE(store.isEnabledOpti(handle, "123", "456"));
    EXPECT_TRUE(store.isEnabledOpti(handle, matching));
    EXPECT_TRUE(store.isEnabledOpti("feature1", "123", "456"));
    EXPECT_EQ(store.isEnabledOpti(handle, "123", "456"), store.isEnabledOpti("feature1", "123", "456"));
    EXPECT_EQ(store.isEnabledOpti(handle, "123", "456"), store.isEnabledOpti("feature1", matching));
    EXPECT_FALSE(store.isEnabledOpti(handle, "999", "456"));
    EXPECT_FALSE(store.isEnabledOpti(handle, "123", "999"));
    EXPECT_FALSE(store.isEnabledOpti("feature1", "999", "456"));
    EXPECT_FALSE(store.isEnabledOpti("feature1", "123", "999"));
    EXPECT_FALSE(store.isEnabledOpti("unknown_flag", "123", "456"));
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
    const auto handle = store.bindFlag("feature1");
    EXPECT_TRUE(store.isEnabledOpti("feature1", makePubCampContext("123", "456")));
    EXPECT_FALSE(store.isEnabledOpti(handle, "123"));
}

TEST(SnapshotStoreOpti, StaleHandlePubCampFastPathFailsClosed) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kPubRollout20Json));
    const auto handle = store.bindFlag("featurex");
    ASSERT_TRUE(store.updateFromFeaturesJson(kPubRollout20Json));
    EXPECT_FALSE(store.isEnabledOpti(handle, "111"));

    const auto rebound = store.bindFlag("featurex");
    int enabled = 0;
    for (int i = 0; i < 100; ++i) {
        if (store.isEnabledOpti(rebound, "111")) {
            ++enabled;
        }
    }
    EXPECT_EQ(enabled, 15);
}

TEST(SnapshotStoreOpti, BindFlagHandleMatchesNameLookup) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));

    const auto handle = store.bindFlag("feature1");
    ASSERT_TRUE(handle.valid());

    unleash::Context context = makePubCampContext("123", "456");
    context.properties["request_id"] = "parity-check";
    EXPECT_EQ(store.isEnabledOpti(handle, context), store.isEnabledOpti("feature1", context));
    EXPECT_FALSE(store.isEnabledOpti(handle, makePubCampContext("999", "456")));
}

TEST(SnapshotStoreOpti, BindFlagInvalidForUnknownName) {
    unleash::fastpath::SnapshotStore store;
    store.updateFromFeaturesJson(kFeatureJson);
    const auto handle = store.bindFlag("no-such-flag");
    EXPECT_FALSE(handle.valid());
    EXPECT_FALSE(store.isEnabledOpti(handle, makePubCampContext("123", "456"), true));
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
        EXPECT_TRUE(store.isEnabledOpti(name, context));
        EXPECT_TRUE(store.isEnabledOpti(handle, context));
    }
    EXPECT_FALSE(store.bindFlag("feature_not_present").valid());
}

TEST(SnapshotStoreOpti, DuplicateFlagNameKeepsFirstDefinition) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(R"({
      "features": [
        {"name": "dup", "enabled": true, "strategies": []},
        {"name": "dup", "enabled": false, "strategies": []}
      ]
    })"));
    unleash::Context context;
    EXPECT_TRUE(store.isEnabledOpti("dup", context));
}

TEST(SnapshotStoreOpti, StaleHandleAfterSnapshotRefresh) {
    unleash::fastpath::SnapshotStore store;
    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));
    const auto handle = store.bindFlag("feature1");
    ASSERT_TRUE(handle.valid());

    unleash::Context context = makePubCampContext("123", "456");
    context.properties["request_id"] = "sticky";

    ASSERT_TRUE(store.updateFromFeaturesJson(kFeatureJson));
    EXPECT_FALSE(store.isEnabledOpti(handle, context));

    const auto rebound = store.bindFlag("feature1");
    ASSERT_TRUE(rebound.valid());
    EXPECT_NE(handle.snapshotGeneration, rebound.snapshotGeneration);
    EXPECT_EQ(store.isEnabledOpti(rebound, context), store.isEnabledOpti("feature1", context));
}

TEST(SnapshotStoreOpti, HundredIterationsNonMatchingAlwaysDisabled) {
    unleash::fastpath::SnapshotStore store;
    store.updateFromFeaturesJson(kFeatureJson);

    const auto context = makePubCampContext("111", "222");
    for (int i = 0; i < 100; ++i) {
        EXPECT_FALSE(store.isEnabledOpti("feature1", context));
    }
}