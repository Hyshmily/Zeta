/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.endpoint;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.ZetaCacheStats;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.SubscriptionMode;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;

/**
 * Verification for the unified {@code /actuator/zeta} {@link ZetaEndpoint}: summary diagnostics,
 * per-key inspection, key redaction, absent-ring tolerance, and value non-exposure.
 */
@SuppressWarnings("unchecked")
@ZetaUnitTest
class ZetaEndpointTest {

  private TopK hotKeyDetector;
  private Cache<String, CacheEntry> caffeineCache;
  private AccessCounter accessCounter;
  private KeyReporter keyReporter;
  private WorkerListener workerListener;
  private HeatDirectory heatDirectory;
  private KeyPolicyStore policyStore;
  private KeepWarm keepWarm;
  private CircuitBreakerRegistry circuitBreakers;
  private ConsistentHashRing ring;
  private HealthView healthView;
  private TtlPolicy ttlPolicy;

  @BeforeEach
  void setUp() {
    hotKeyDetector = mock(TopK.class);
    ZetaCacheProperties cacheProps = new ZetaCacheProperties();
    ttlPolicy = new TtlPolicy(cacheProps);
    caffeineCache = Caffeine.newBuilder().recordStats().build();
    accessCounter = mock(AccessCounter.class);
    keyReporter = mock(KeyReporter.class);
    workerListener = mock(WorkerListener.class);
    heatDirectory = new HeatDirectory(64, 60_000L, Runnable::run, healthView, ring);
    policyStore = new KeyPolicyStore(cacheProps, new ZetaWarmProperties());
    DefaultKeyPolicyRegistry.create(policyStore).pattern("users:*", rule ->
      rule.hardTtl(Duration.ofMinutes(1)).loader(k -> "v")
    );
    DefaultKeyPolicyRegistry.create(policyStore).pattern("catalog:{categoryId}:{page}", rule ->
      rule.hardTtl(Duration.ofMinutes(1)).loader(k -> "v")
    );
    policyStore.validateAndFreeze();
    keepWarm = mock(KeepWarm.class);
    circuitBreakers = mock(CircuitBreakerRegistry.class);
    ring = mock(ConsistentHashRing.class);
    healthView = mock(HealthView.class);
    when(healthView.isClusterHealthy()).thenReturn(true);
    when(healthView.isCurrentIncarnation("w1", 2L)).thenReturn(true);
    when(healthView.aliveWorkerCount()).thenReturn(2);
    when(healthView.warmingWorkerCount()).thenReturn(1);
    when(healthView.drainingWorkerCount()).thenReturn(1);
    when(ring.getNodes()).thenReturn(Set.of("w2", "w1"));
    when(ring.getWarmingNodes()).thenReturn(Set.of("w2"));
    when(ring.locateNode("users:42", healthView)).thenReturn("w1");
    when(ring.locateWarmingOwner("users:42")).thenReturn("w2");
  }

  private ZetaEndpoint fullEndpoint(KeyRedactor redactor) {
    SubscriptionTracker tracker = new SubscriptionTracker(SubscriptionMode.AUTO, List.of(), redactor);
    tracker.resolve(Set.of(), Set.of("orders:"), Set.of(), false, false, false, null);
    return ZetaEndpoint.builder()
      .appName("orders")
      .group("payments")
      .identity(NodeIdentity.resolve("inst-1", 7))
      .keyRedactor(redactor)
      .hotKeyDetector(hotKeyDetector)
      .caffeineCache(caffeineCache)
      .accessCounter(accessCounter)
      .hotKeyReporter(keyReporter)
      .workerListener(workerListener)
      .subscriptionTracker(tracker)
      .heatDirectory(heatDirectory)
      .policyStore(policyStore)
      .keepWarm(keepWarm)
      .circuitBreakers(circuitBreakers)
      .ring(ring)
      .ttlPolicy(ttlPolicy)
      .healthView(healthView)
      .build();
  }

  @Test
  void summaryContainsUnifiedLocalReportAndClusterSectionsWithoutJvmId() {
    long now = TimeSource.monotonicMillis();
    caffeineCache.put("users:42", CacheEntry.create("secret-value", 99L, 60_000L, now + 60_000L, 0L, Long.MAX_VALUE));
    assertThat(caffeineCache.getIfPresent("users:42")).isNotNull();
    assertThat(caffeineCache.getIfPresent("missing")).isNull();
    when(hotKeyDetector.estimatedSize()).thenReturn(2);
    when(hotKeyDetector.total()).thenReturn(200L);
    when(hotKeyDetector.listTopN(100)).thenReturn(List.of(new Item("users:42", 120L)));
    when(keepWarm.armedCount()).thenReturn(3);
    when(circuitBreakers.openShardCount()).thenReturn(1);
    when(keyReporter.dispatcherStats()).thenReturn(new KeyReporter.DispatcherStats(7, 2, 0, 3, 5));
    when(accessCounter.pendingKeyCount()).thenReturn(9L);
    for (int i = 0; i < 4; i++) {
      heatDirectory.grant(new WorkerDecision("hot:" + i, DecisionStamp.hot(i + 1L, "w1", 2L), i + 1L));
    }
    when(workerListener.coolDispatchRejections()).thenReturn(1L);
    when(healthView.getLastAnyHeartbeatTime()).thenReturn(0L);

    Map<String, Object> info = fullEndpoint(KeyRedactor.of(true)).info(null);

    assertThat(info)
      .containsEntry("appName", "orders")
      .containsEntry("group", "payments")
      .containsEntry("instanceId", "inst-1")
      .containsEntry("nodeId", 7L);
    assertThat(info).doesNotContainKey("jvmId");

    Map<String, Object> local = (Map<String, Object>) info.get("local");
    assertThat(local)
      .containsEntry("cacheSize", 1L)
      .containsEntry("cacheHits", 1L)
      .containsEntry("cacheMisses", 1L)
      .containsEntry("cacheHitRate", 0.5d)
      .containsEntry("topKSize", 2)
      .containsEntry("topKCount", 200L)
      .containsEntry("policyRules", 2)
      .containsEntry("keepWarmArmed", 3)
      .containsEntry("circuitBreakerOpenShards", 1);
    List<Map<String, Object>> topKeys = (List<Map<String, Object>>) local.get("topKeys");
    assertThat(topKeys).containsExactly(Map.of("key", "users:42", "count", 120L));

    Map<String, Object> report = (Map<String, Object>) info.get("report");
    assertThat(report)
      .containsEntry("enabled", true)
      .containsEntry("queueDepth", 7)
      .containsEntry("dropped", 5L)
      .containsEntry("publishFailed", 3L)
      .containsEntry("pendingKeys", 9L);

    Map<String, Object> cluster = (Map<String, Object>) info.get("cluster");
    assertThat(cluster)
      .containsEntry("health", "healthy")
      .containsEntry("aliveWorkers", 2)
      .containsEntry("warmingWorkers", 1)
      .containsEntry("drainingWorkers", 1)
      .containsEntry("ringNodes", List.of("w1", "w2"))
      .containsEntry("warmingNodes", List.of("w2"))
      .containsEntry("msSinceLastAnyHeartbeat", -1L)
      .containsEntry("leases", 4)
      .containsEntry("coolDispatchRejections", 1L)
      .doesNotContainKey("foreignAppDrops");
    assertThat((Map<String, Object>) cluster.get("subscription"))
      .containsEntry("mode", "AUTO")
      .containsEntry("wildcard", false)
      .containsEntry("prefixes", List.of("orders:"))
      .containsEntry("escalated", false);

    Map<String, Object> redactedCluster = (Map<String, Object>) fullEndpoint(KeyRedactor.of(false))
      .info(null)
      .get("cluster");
    List<String> redactedPrefixes = (List<String>) ((Map<String, Object>) redactedCluster.get("subscription")).get(
      "prefixes"
    );
    assertThat(redactedPrefixes)
      .singleElement()
      .satisfies(prefix -> assertThat(prefix).startsWith("k#").doesNotContain("orders:"));
  }

  @Test
  void defaultRedactorRedactsSummaryTopKeysAndPerKeyEcho() {
    when(hotKeyDetector.listTopN(100)).thenReturn(List.of(new Item("13800000000", 3L)));
    ZetaEndpoint endpoint = ZetaEndpoint.builder()
      .identity(NodeIdentity.resolve("inst", 1))
      .hotKeyDetector(hotKeyDetector)
      .ring(ring)
      .healthView(healthView)
      .build();

    Map<String, Object> local = (Map<String, Object>) endpoint.info(null).get("local");
    List<Map<String, Object>> topKeys = (List<Map<String, Object>>) local.get("topKeys");
    assertThat((String) topKeys.get(0).get("key"))
      .startsWith("k#")
      .endsWith("(len=11)")
      .doesNotContain("13800000000");

    Map<String, Object> perKey = endpoint.info("13800000000");
    assertThat((String) perKey.get("key"))
      .startsWith("k#")
      .endsWith("(len=11)")
      .doesNotContain("13800000000");
  }

  @Test
  void perKeyInfoIncludesLeasePolicyAndOwnerWithoutExposingValue() {
    long now = TimeSource.monotonicMillis();
    caffeineCache.put(
      "users:42",
      CacheEntry.create("super-secret", 77L, 60_000L, now + 60_000L, 10_000L, now + 10_000L)
    );
    when(hotKeyDetector.contains("users:42")).thenReturn(true);
    when(keepWarm.isArmed("users:42")).thenReturn(true);
    heatDirectory.grant(new WorkerDecision("users:42", DecisionStamp.hot(55L, "w1", 2L), 55L));

    Map<String, Object> keyInfo = fullEndpoint(KeyRedactor.of(true)).info("users:42");

    assertThat(keyInfo)
      .containsEntry("key", "users:42")
      .containsEntry("resident", true)
      .containsEntry("fresh", true)
      .containsEntry("stale", false)
      .containsEntry("dataVersion", 77L)
      .containsEntry("localHot", true)
      .containsEntry("clusterHot", true)
      .containsEntry("keepWarmArmed", true)
      .containsEntry("ringOwner", "w1")
      .containsEntry("warmingOwner", "w2")
      .doesNotContainKey("value");
    assertThat(keyInfo.values()).doesNotContain("super-secret");
    assertThat((Long) keyInfo.get("remainingHardMs")).isPositive();
    assertThat((Long) keyInfo.get("remainingSoftMs")).isPositive();
    assertThat((Map<String, Object>) keyInfo.get("clusterLease"))
      .containsEntry("nodeId", "w1")
      .containsEntry("epoch", 2L)
      .containsEntry("version", 55L);
    assertThat((Map<String, Object>) keyInfo.get("policy"))
      .containsEntry("matchedPattern", "users:*")
      .containsEntry("prewarm", "OFF")
      .containsEntry("prewarmSource", "GLOBAL")
      .containsEntry("keepWarm", "OFF")
      .containsEntry("keepWarmSource", "GLOBAL")
      .containsEntry("hasLoader", true)
      .containsEntry("hasBatchLoader", false)
      .containsEntry("warmEnabled", true)
      .containsEntry("shard", "users:");

    assertThat((Map<String, Object>) fullEndpoint(KeyRedactor.of(true)).info("catalog:42:1").get("policy"))
      .containsEntry("matchedPattern", "catalog:{0}:{1}")
      .containsEntry("prewarm", "OFF")
      .containsEntry("prewarmSource", "GLOBAL")
      .containsEntry("keepWarm", "OFF")
      .containsEntry("keepWarmSource", "GLOBAL")
      .containsEntry("hasLoader", true)
      .containsEntry("hasBatchLoader", false)
      .containsEntry("warmEnabled", true)
      .containsEntry("shard", "catalog:{0}:{1}");
  }

  @Test
  void blankKeyIsRejectedAndAbsentRingOrHealthViewDegradesGracefully() {
    ZetaEndpoint minimal = ZetaEndpoint.builder().identity(NodeIdentity.resolve("inst", 1)).build();
    assertThatThrownBy(() -> minimal.info("")).isInstanceOf(InvalidEndpointRequestException.class);
    assertThatThrownBy(() -> minimal.info("   ")).isInstanceOf(InvalidEndpointRequestException.class);

    Map<String, Object> summary = minimal.info(null);
    assertThat(summary).containsKeys("appName", "instanceId", "nodeId", "local", "report", "cluster");
    assertThat(summary).doesNotContainKey("jvmId");
    assertThat((Map<String, Object>) summary.get("report")).containsEntry("enabled", false);

    Map<String, Object> missingKey = minimal.info("users:99");
    assertThat(missingKey)
      .containsEntry("resident", false)
      .containsEntry("localHot", false)
      .containsEntry("clusterHot", false)
      .containsEntry("clusterLease", null)
      .containsEntry("policy", null)
      .containsEntry("ringOwner", null);

    ZetaEndpoint snapshotOnly = ZetaEndpoint.builder().identity(NodeIdentity.resolve("inst", 1)).ring(ring).build();
    when(ring.locateNode("k")).thenReturn("w1");
    assertThat(snapshotOnly.info("k")).containsEntry("ringOwner", "w1");
    verify(ring, never()).rebuildIfPossible(any());
  }

  @Test
  void summaryPrefersHotKeyCacheRequestStatsOverRawCaffeineStats() {
    // Pollute Caffeine stats with internal misses that do not represent application requests.
    assertThat(caffeineCache.getIfPresent("internal-probe-1")).isNull();
    assertThat(caffeineCache.getIfPresent("internal-probe-2")).isNull();
    HotKeyCache hotKeyCache = mock(HotKeyCache.class);
    when(hotKeyCache.stats()).thenReturn(new ZetaCacheStats(9L, 1L, 0L, 4L));

    ZetaEndpoint endpoint = ZetaEndpoint.builder()
      .identity(NodeIdentity.resolve("inst", 1))
      .hotKeyCache(hotKeyCache)
      .caffeineCache(caffeineCache)
      .build();

    Map<String, Object> local = (Map<String, Object>) endpoint.info(null).get("local");
    assertThat(local)
      .containsEntry("cacheSize", 4L)
      .containsEntry("cacheHits", 9L)
      .containsEntry("cacheMisses", 1L)
      .containsEntry("cacheHitRate", 0.9d);
  }
}
