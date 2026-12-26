/*
 * Copyright 2026 Hyshmied.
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
package io.github.hyshmily.zeta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

/**
 * The facade warming plane ({@link Zeta#warm()}) and pattern-loader {@code refreshAll}.
 */
@ZetaUnitTest
class FacadeWarmVerbsTest {

  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final String KEY = "users:42";
  private static final String SECOND = "users:43";

  private ZetaCacheProperties cacheProperties;
  private ZetaWarmProperties warmProperties;
  private KeyPolicyStore policies;
  private HotKeyCache cache;
  private Zeta zeta;

  @BeforeEach
  void setUp() {
    cacheProperties = new ZetaCacheProperties();
    warmProperties = new ZetaWarmProperties();
    policies = new KeyPolicyStore(cacheProperties, warmProperties);
    cache = mock(HotKeyCache.class);
    zeta = new DefaultZeta(cache, null, null, policies, null);
  }

  @Test
  @DisplayName("prewarm stores under the pattern's declared lifetime")
  void prewarmUsesThePatternLifetime() {
    policies.registerProgrammaticPattern(
      PATTERN,
      HeatTrigger.LOCAL,
      null,
      key -> "v",
      null,
      new TtlDeclaration(30_000L, -1L)
    );
    when(cache.warmAsync(anyString(), any(), anyLong(), anyLong())).thenReturn(WarmOutcome.STORED.stage());

    assertThat(zeta.warm().prewarm(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);

    verify(cache).warmAsync(eq(KEY), any(), eq(30_000L), eq(0L));
  }

  @Test
  @DisplayName("prewarm ignores the pattern's prewarm trigger: the caller named the key")
  void prewarmIgnoresThePrewarmTrigger() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, null, key -> "v", null, null);
    when(cache.warmAsync(anyString(), any(), anyLong(), anyLong())).thenReturn(WarmOutcome.STORED.stage());

    assertThat(zeta.warm().prewarm(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);
  }

  @Test
  @DisplayName("prewarm answers NO_LOADER instead of throwing when the pattern declares none")
  void prewarmWithoutALoaderAnswersNoLoader() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, null, null, null);

    assertThat(zeta.warm().prewarm(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.NO_LOADER);
    verify(cache, never()).warmAsync(anyString(), any(), anyLong(), anyLong());
  }

  @Test
  @DisplayName("prewarm answers ALREADY_RESIDENT without spending a load")
  void prewarmWithAResidentAnswersAlreadyResident() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, key -> "v", null, null);
    when(cache.hasLiveEntry(KEY)).thenReturn(true);

    assertThat(zeta.warm().prewarm(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.ALREADY_RESIDENT);
    verify(cache, never()).warmAsync(anyString(), any(), anyLong(), anyLong());
  }

  @Test
  @DisplayName("prewarm answers DISABLED when the global warm switch is off")
  void prewarmWithTheSwitchOffAnswersDisabled() {
    warmProperties.setEnabled(false);
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, null, key -> "v", null, null);

    assertThat(zeta.warm().prewarm(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.DISABLED);
    verify(cache, never()).warmAsync(anyString(), any(), anyLong(), anyLong());
  }

  @Test
  @DisplayName("prewarm with caller loader resolves the key's pattern lifetime through WarmGate")
  void prewarmWithCallerLoaderUsesPatternLifetime() {
    policies.registerProgrammaticPattern(PATTERN, null, null, null, null, new TtlDeclaration(45_000L, 5_000L));
    when(cache.warmAsync(anyString(), any(), anyLong(), anyLong())).thenReturn(WarmOutcome.STORED.stage());

    assertThat(
      zeta
        .warm()
        .prewarm(KEY, () -> "v")
        .toCompletableFuture()
        .join()
    ).isEqualTo(WarmOutcome.STORED);
    verify(cache).warmAsync(eq(KEY), any(), eq(45_000L), eq(5_000L));

    assertThat(
      zeta
        .warm()
        .prewarm(SECOND, key -> "v")
        .toCompletableFuture()
        .join()
    ).isEqualTo(WarmOutcome.STORED);
    verify(cache).warmAsync(eq(SECOND), any(), eq(45_000L), eq(5_000L));
  }

  @Test
  @DisplayName("prewarmAll coalesces duplicates, reports per-key outcomes, and rejects null or blank keys")
  void prewarmAllDeduplicatesAndAggregatesOutcomes() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.OFF, null, key -> "v", null, null);
    when(cache.hasLiveEntry(KEY)).thenReturn(true);
    when(cache.warmAsync(eq(SECOND), any(), anyLong(), anyLong())).thenReturn(WarmOutcome.STORED.stage());

    Map<String, WarmOutcome> outcomes = zeta.warm().prewarmAll(List.of(KEY, SECOND, KEY)).toCompletableFuture().join();

    assertThat(outcomes).containsExactly(
      Map.entry(KEY, WarmOutcome.ALREADY_RESIDENT),
      Map.entry(SECOND, WarmOutcome.STORED)
    );
    verify(cache, times(1)).warmAsync(eq(SECOND), any(), anyLong(), anyLong());
    assertThatThrownBy(() -> zeta.warm().prewarmAll(Arrays.asList(null, " ", KEY))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  @DisplayName("prewarmAll short-circuits to DISABLED without querying the cache when warming is off")
  void prewarmAllShortCircuitsWhenDisabled() {
    warmProperties.setEnabled(false);

    Map<String, WarmOutcome> outcomes = zeta.warm().prewarmAll(List.of(KEY, SECOND)).toCompletableFuture().join();

    assertThat(outcomes).containsExactly(Map.entry(KEY, WarmOutcome.DISABLED), Map.entry(SECOND, WarmOutcome.DISABLED));
    verify(cache, never()).hasLiveEntry(anyString());
    verify(cache, never()).warmAsync(anyString(), any(), anyLong(), anyLong());
  }

  @Test
  @DisplayName("prewarmAll with BatchCacheLoader deduplicates keys and delegates one batch warm")
  @SuppressWarnings("unchecked")
  void prewarmAllWithBatchLoaderDelegatesToWarmBatchAsync() {
    BatchCacheLoader<String> loader = keys -> Map.of(KEY, "v1", SECOND, "v2");
    Map<String, WarmOutcome> expected = Map.of(KEY, WarmOutcome.STORED, SECOND, WarmOutcome.STORED);
    when(cache.warmBatchAsync(eq(List.of(KEY, SECOND)), same(loader), any())).thenReturn(
      CompletableFuture.completedStage(expected)
    );

    Map<String, WarmOutcome> outcomes = zeta
      .warm()
      .prewarmAll(List.of(KEY, SECOND, KEY), loader)
      .toCompletableFuture()
      .join();

    assertThat(outcomes).isEqualTo(expected);
    verify(cache).warmBatchAsync(eq(List.of(KEY, SECOND)), same(loader), any());
    assertThatThrownBy(() -> zeta.warm().prewarmAll(Arrays.asList(null, " ", KEY), loader)).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  @DisplayName("prewarmAll with a batch loader resolves each key's pattern lifetime")
  @SuppressWarnings("unchecked")
  void prewarmAllWithBatchLoaderResolvesPatternLifetime() {
    warmProperties.setEnabled(false);
    BatchCacheLoader<String> loader = keys -> Map.of();

    assertThat(zeta.warm().prewarmAll(List.of(KEY), loader).toCompletableFuture().join()).containsExactly(
      Map.entry(KEY, WarmOutcome.DISABLED)
    );

    warmProperties.setEnabled(true);
    policies.registerProgrammaticPattern(PATTERN, null, null, null, null, new TtlDeclaration(20_000L, 5_000L));
    when(cache.warmBatchAsync(eq(List.of(KEY)), same(loader), any())).thenAnswer(inv -> {
      Function<String, Ttl> resolver = inv.getArgument(2);
      assertThat(resolver.apply(KEY)).isEqualTo(Ttl.fromMillis(20_000L, 5_000L));
      return CompletableFuture.completedStage(Map.of(KEY, WarmOutcome.STORED));
    });

    assertThat(zeta.warm().prewarmAll(List.of(KEY), loader).toCompletableFuture().join()).containsExactly(
      Map.entry(KEY, WarmOutcome.STORED)
    );
  }

  @Test
  @DisplayName("renew asynchronously reloads a live resident and skips absent keys without touching the source")
  void renewReloadsOnlyLiveResidents() {
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null, null);
    when(cache.hasLiveEntry(KEY)).thenReturn(true);
    when(cache.hasLiveEntry(SECOND)).thenReturn(false);
    when(cache.renewAsync(eq(KEY), any())).thenReturn(WarmOutcome.STORED.stage());

    assertThat(zeta.warm().renew(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);
    assertThat(zeta.warm().renew(SECOND).toCompletableFuture().join()).isEqualTo(WarmOutcome.ABSENT_OR_EXPIRED);
    assertThat(zeta.warm().renew("other:1").toCompletableFuture().join()).isEqualTo(WarmOutcome.NO_LOADER);
    verify(cache, times(1)).renewAsync(eq(KEY), any());
  }

  @Test
  @DisplayName("renew and renewAll support caller-supplied loaders and skip absent entries")
  void renewWithCallerLoaderAndPatternRenewAllSkipAbsentEntries() {
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null, null);
    when(cache.hasLiveEntry(KEY)).thenReturn(true);
    when(cache.hasLiveEntry(SECOND)).thenReturn(false);
    when(cache.renewAsync(eq(KEY), any())).thenReturn(WarmOutcome.STORED.stage());

    assertThat(
      zeta
        .warm()
        .renew(KEY, () -> "v")
        .toCompletableFuture()
        .join()
    ).isEqualTo(WarmOutcome.STORED);
    assertThat(
      zeta
        .warm()
        .renew(SECOND, key -> "v")
        .toCompletableFuture()
        .join()
    ).isEqualTo(WarmOutcome.ABSENT_OR_EXPIRED);
    Map<String, WarmOutcome> outcomes = zeta.warm().renewAll(List.of(KEY, SECOND)).toCompletableFuture().join();

    assertThat(outcomes).containsExactly(
      Map.entry(KEY, WarmOutcome.STORED),
      Map.entry(SECOND, WarmOutcome.ABSENT_OR_EXPIRED)
    );
    verify(cache, times(2)).renewAsync(eq(KEY), any());
  }

  @Test
  @DisplayName("renewAll with a batch loader compiles without cast and collapses duplicates")
  void renewAllWithABatchLoaderDelegatesOnce() {
    when(cache.renewBatchAsync(any(), any())).thenReturn(
      CompletableFuture.completedFuture(Map.of(KEY, WarmOutcome.STORED))
    );

    Map<String, WarmOutcome> outcomes = zeta
      .warm()
      .renewAll(List.of(KEY, KEY), keys -> Map.of())
      .toCompletableFuture()
      .join();

    assertThat(outcomes).containsEntry(KEY, WarmOutcome.STORED);
    verify(cache).renewBatchAsync(eq(List.of(KEY)), any());
    assertThatThrownBy(() -> zeta.warm().renewAll(Arrays.asList(KEY, " "), keys -> Map.of())).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  @DisplayName("renewAll with a batch loader answers DISABLED without touching the engine")
  void renewAllWithABatchLoaderHonoursTheWarmSwitch() {
    warmProperties.setEnabled(false);

    Map<String, WarmOutcome> outcomes = zeta
      .warm()
      .renewAll(List.of(KEY), keys -> Map.of())
      .toCompletableFuture()
      .join();

    assertThat(outcomes).containsEntry(KEY, WarmOutcome.DISABLED);
    verify(cache, never()).renewBatchAsync(any(), any());
  }

  @Test
  @DisplayName("refreshAll rejects the whole batch before submitting when a pattern declares no loader")
  void refreshAllWithoutAPatternLoaderRejectsBeforeSubmitting() {
    assertThatThrownBy(() -> zeta.refreshAll(List.of(KEY), RefreshPolicy.defaults()))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("no pattern declares a background loader for key 'users:42'");

    verify(cache, never()).refresh(
      anyString(),
      ArgumentMatchers.<Supplier<Object>>any(),
      any(RefreshPolicy.class),
      any()
    );
    verify(cache, never()).refresh(
      anyString(),
      ArgumentMatchers.<CacheLoader<Object>>any(),
      any(RefreshPolicy.class),
      any()
    );
  }

  @Test
  @DisplayName("refreshAll fans out through each key's pattern loader")
  void refreshAllFansOutThroughThePatternLoader() {
    policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null, null);

    zeta.refreshAll(List.of(KEY, SECOND), RefreshPolicy.defaults());

    verify(cache).refresh(eq(KEY), ArgumentMatchers.<CacheLoader<Object>>any(), eq(RefreshPolicy.defaults()), any());
    verify(cache).refresh(eq(SECOND), ArgumentMatchers.<CacheLoader<Object>>any(), eq(RefreshPolicy.defaults()), any());
  }

  @Test
  @DisplayName("the warming view resolves a key by its pattern and falls back to the global default")
  void warmingViewResolvesAKeyByItsPattern() {
    policies.registerProgrammaticPattern(
      PATTERN,
      HeatTrigger.LOCAL,
      null,
      key -> "v",
      null,
      new TtlDeclaration(30_000L, -1L)
    );

    Zeta.Warm view = zeta.warm();

    assertThat(view.resolve(KEY).ttl().hardTtlMs()).isEqualTo(30_000L);
    // The prefix rule is the one the data plane applies to the key itself.
    assertThat(view.resolve(KEY)).isEqualTo(view.resolvePattern("users:*"));
    assertThat(view.defaultPolicy().ttl().hardTtlMs()).isEqualTo(cacheProperties.resolvedHardTtlMs());
    // A bare key nobody declares still resolves the global default.
    assertThat(view.resolve("home_banner")).isEqualTo(view.defaultPolicy());
  }

  @Test
  @DisplayName("resolvePattern answers the declaration of a pattern nothing registered with the default")
  void resolvePatternFallsBackToTheDefault() {
    Zeta.Warm view = zeta.warm();

    assertThat(view.resolvePattern("orders:*")).isEqualTo(view.defaultPolicy());
    assertThatThrownBy(() -> view.resolvePattern("*")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @DisplayName("resolveForKeepWarm answers null when no pattern can renew the key")
  void resolveForKeepWarmAnswersNullForADeclinedKey() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.OFF, key -> "v", null, null);

    assertThat(policies.resolveForKeepWarm(KEY)).isNull();
  }

  @Test
  @DisplayName("resolveForKeepWarm answers the policy when its pattern opts into renewal")
  void resolveForKeepWarmAnswersTheOptedInPolicy() {
    policies.registerProgrammaticPattern(PATTERN, HeatTrigger.LOCAL, HeatTrigger.ANY, key -> "v", null, null);

    assertThat(policies.resolveForKeepWarm(KEY)).isEqualTo(policies.resolve(KEY));
    // A key nothing declares inherits the global keep-warm default, which is OFF.
    assertThat(policies.resolveForKeepWarm("home_banner")).isNull();
  }

  @Test
  @DisplayName("the warming view answers the global switch and the armed state")
  void warmingViewAnswersStateQueries() {
    warmProperties.setEnabled(false);
    when(cache.isKeepWarmArmed(KEY)).thenReturn(true);

    Zeta.Warm view = zeta.warm();

    assertThat(view.isEnabled()).isFalse();
    assertThat(view.isKeepWarmArmed(KEY)).isTrue();
    verify(cache, times(1)).isKeepWarmArmed(KEY);
  }
}
