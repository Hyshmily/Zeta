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
package io.github.hyshmily.zeta.heat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** Tests {@link HeatContextFactory#of} delegation, quiet resident probes, and absent-scheduler fallbacks. */
@ZetaContractTest
class HotKeyContextFactoryTest {

  private static final String KEY = "k:1";

  private static WorkerDecision hotDecision(String key) {
    return new WorkerDecision(key, DecisionStamp.hot(1L, "worker-1", 1L), 1L);
  }

  private static KeyPolicyStore store() {
    KeyPolicyStore store = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
    store.registerProgrammaticPattern(KeyPattern.parse("k:*"), HeatTrigger.LOCAL, null, key -> "v", null, null);
    return store;
  }

  @Test
  void contextExposesDecisionFieldsAndDelegatesQueries(VirtualClock clock) {
    Cache<String, CacheEntry> table = Caffeine.newBuilder().build();
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    CacheEntry entry = CacheEntry.create("value", 7L, 10_000L, ttlPolicy.hardExpireAt(10_000L), 0L, Long.MAX_VALUE);
    table.put(KEY, entry);

    HotKeyCache cache = mock(HotKeyCache.class);
    when(cache.table()).thenReturn(table);
    when(cache.hasLiveEntry(KEY)).thenReturn(true);
    when(cache.isKeepWarmArmed(KEY)).thenReturn(true);

    HeatView heatView = mock(HeatView.class);
    when(heatView.isLocalHot(KEY)).thenReturn(true);
    when(heatView.isClusterHot(KEY)).thenReturn(true);

    KeyPolicyStore policies = store();
    WarmScheduler warmScheduler = mock(WarmScheduler.class);
    when(warmScheduler.scheduleIfEligible(KEY, entry, WarmSignal.HEAT)).thenReturn(true);

    WorkerDecision decision = hotDecision(KEY);
    HeatLease lease = new HeatLease(KEY, decision.stamp(), 100L);
    HeatContextFactory factory = HeatContextFactory.of(cache, heatView, policies, warmScheduler, ttlPolicy);
    HotContext ctx = factory.hot(decision, true, lease, null, true);

    assertThat(ctx.key()).isEqualTo(KEY);
    assertThat(ctx.decision()).isSameAs(decision);
    assertThat(ctx.lease()).isSameAs(lease);
    assertThat(ctx.newlyHot()).isTrue();
    assertThat(ctx.fromSnapshot()).isTrue();
    assertThat(ctx.toString()).contains(KEY).contains("newlyHot=true").contains("fromSnapshot=true");

    EntryView snapshot = ctx.entry();
    assertThat(snapshot).isNotNull();
    assertThat(snapshot.value()).isEqualTo("value");
    assertThat(ctx.hasLiveEntry()).isTrue();
    assertThat(ctx.isKeepWarmArmed()).isTrue();
    assertThat(ctx.isLocalHot()).isTrue();
    assertThat(ctx.isClusterHot()).isTrue();
    assertThat(ctx.policy().prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(ctx.policy().hasLoader()).isTrue();
    assertThat(ctx.armKeepWarm()).isTrue();

    CoolContext coolCtx = factory.cool(
      new WorkerDecision(KEY, DecisionStamp.cool(2L, "worker-1", 1L), 2L),
      lease,
      HeatLease.EndReason.COOL,
      false
    );
    assertThat(coolCtx.endedLease()).isSameAs(lease);
    assertThat(coolCtx.endReason()).isEqualTo(HeatLease.EndReason.COOL);
    coolCtx.cancelKeepWarmIfCold();
    verify(warmScheduler).cancelIfCold(KEY);

    assertThatThrownBy(() -> ctx.prewarm((Supplier<?>) null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> ctx.renew((Supplier<?>) null)).isInstanceOf(NullPointerException.class);

    // Once hard TTL expires, armKeepWarm skips the scheduler.
    clock.advance(Duration.ofSeconds(11));
    assertThat(ctx.armKeepWarm()).isFalse();
    verify(warmScheduler).scheduleIfEligible(KEY, entry, WarmSignal.HEAT);
  }

  @Test
  void contextHandlesAbsentWarmSchedulerWithoutThrowing() {
    Cache<String, CacheEntry> table = Caffeine.newBuilder().build();
    HotKeyCache cache = mock(HotKeyCache.class);
    when(cache.table()).thenReturn(table);
    HeatContextFactory factory = HeatContextFactory.of(
      cache,
      mock(HeatView.class),
      store(),
      null,
      new TtlPolicy(new ZetaCacheProperties())
    );
    WorkerDecision decision = hotDecision("k:2");
    HotContext ctx = factory.hot(decision, false, new HeatLease("k:2", decision.stamp(), 0L), null, false);

    assertThat(ctx.armKeepWarm()).isFalse();
    CoolContext cool = factory.cool(
      new WorkerDecision("k:2", DecisionStamp.cool(2L, "worker-1", 1L), 2L),
      null,
      null,
      false
    );
    assertThatCode(cool::cancelKeepWarmIfCold).doesNotThrowAnyException();
  }
}
