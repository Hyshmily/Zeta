/*
 * Copyright 2026 Hy. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this filcompliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in wrare
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.*;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.exception.ZetaModeException;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.model.ZetaCacheStats;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ZetaTest {

  private HotKeyCache hotKeyCache;
  private TopK appDetector;
  private HeatView heatView;
  private Zeta zeta;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    hotKeyCache = mock(HotKeyCache.class);
    appDetector = mock(TopK.class);
    heatView = mock(HeatView.class);
    zeta = new DefaultZeta(hotKeyCache, appDetector, null, null, heatView);
  }

  @Test
  void isLocalHot_shouldDelegateToHeatView() {
    when(heatView.isLocalHot("key1")).thenReturn(true);
    assertThat(zeta.detector().isLocalHot("key1")).isTrue();
    verify(heatView).isLocalHot("key1");
  }

  @Test
  void peek_shouldDelegateToCache() {
    when(hotKeyCache.peek("key1")).thenReturn("value");
    String value = zeta.peek("key1");
    assertThat(value).isEqualTo("value");
    verify(hotKeyCache).peek("key1");
  }

  @Test
  void peek_shouldReturnNullOnMiss() {
    when(hotKeyCache.peek("key1")).thenReturn(null);
    String value = zeta.peek("key1");
    assertThat(value).isNull();
  }

  @Test
  void peek_typed_shouldDelegateAndRejectNullType() {
    when(hotKeyCache.peek("key1", String.class)).thenReturn("value");
    assertThat(zeta.peek("key1", String.class)).isEqualTo("value");
    verify(hotKeyCache).peek("key1", String.class);

    assertThatThrownBy(() -> zeta.peek("key1", null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.peek(" ", String.class)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void peekAll_shouldDropInvalidCollapseDuplicatesAndDelegate() {
    when(hotKeyCache.peekAll(List.of("k1", "k2"))).thenReturn(Map.of("k1", "v1"));

    Map<String, String> result = zeta.peekAll(Arrays.asList("k1", null, " ", "k2", "k1"));

    assertThat(result).containsExactly(Map.entry("k1", "v1"));
    verify(hotKeyCache).peekAll(List.of("k1", "k2"));
  }

  @Test
  void peekAll_typed_shouldDropInvalidCollapseDuplicatesAndRejectNullType() {
    when(hotKeyCache.peekAll(List.of("k1", "k2"), String.class)).thenReturn(Map.of("k1", "v1"));

    Map<String, String> result = zeta.peekAll(Arrays.asList("k1", null, " ", "k2", "k1"), String.class);

    assertThat(result).containsExactly(Map.entry("k1", "v1"));
    verify(hotKeyCache).peekAll(List.of("k1", "k2"), String.class);
    assertThatThrownBy(() -> zeta.peekAll(List.of("k1"), null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.peekAll(null, String.class)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void peekEntries_shouldDropInvalidCollapseDuplicatesAndDelegate() {
    EntryView view = new EntryView("v1", 1L, Long.MAX_VALUE, Long.MAX_VALUE, false, false);
    when(hotKeyCache.peekEntries(List.of("k1", "k2"))).thenReturn(Map.of("k1", view));

    Map<String, EntryView> result = zeta.peekEntries(Arrays.asList("k1", "", "k2", "k1"));

    assertThat(result).containsExactly(Map.entry("k1", view));
    verify(hotKeyCache).peekEntries(List.of("k1", "k2"));
  }

  @Test
  void lookup_shouldDelegateWithReportFlagAndDefaultTrue() {
    when(hotKeyCache.lookup("key1", true)).thenReturn("value");
    when(hotKeyCache.lookup("key2", false)).thenReturn(null);

    assertThat(zeta.<String>lookup("key1")).isEqualTo("value");
    assertThat(zeta.<String>lookup("key2", false)).isNull();

    verify(hotKeyCache).lookup("key1", true);
    verify(hotKeyCache).lookup("key2", false);
    assertThatThrownBy(() -> zeta.lookup(" ", true)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.lookup(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void lookupAll_shouldDropInvalidCollapseDuplicatesAndForwardReportFlag() {
    when(hotKeyCache.lookupAll(List.of("k1", "k2"), true)).thenReturn(Map.of("k1", "v1"));
    when(hotKeyCache.lookupAll(List.of("k3"), false)).thenReturn(Map.of());

    Map<String, String> result = zeta.lookupAll(Arrays.asList("k1", null, " ", "k2", "k1"));
    Map<String, String> unreported = zeta.lookupAll(List.of("k3"), false);

    assertThat(result).containsExactly(Map.entry("k1", "v1"));
    assertThat(unreported).isEmpty();
    verify(hotKeyCache).lookupAll(List.of("k1", "k2"), true);
    verify(hotKeyCache).lookupAll(List.of("k3"), false);
    assertThatThrownBy(() -> zeta.lookupAll(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void lookup_andLookupAll_shouldThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);

    assertThatThrownBy(() -> workerOnly.lookup("k")).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.lookupAll(List.of())).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.lookupAll(List.of("k"), true)).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void get_withReader_shouldDelegateToCache() {
    when(hotKeyCache.get(anyString(), any(Supplier.class), any(GetPolicy.class))).thenReturn("value");
    assertThat(zeta.get("key1", () -> "loaded", GetPolicy.defaults())).isEqualTo("value");
    verify(hotKeyCache).get(
      eq("key1"),
      argThat((Supplier<String> r) -> r != null && "loaded".equals(r.get())),
      eq(GetPolicy.defaults())
    );
  }

  @Test
  void get_withTtl_shouldDelegateToCache() {
    when(hotKeyCache.get(anyString(), any(Supplier.class), any(GetPolicy.class))).thenReturn("v");
    assertThat(
      zeta.get("key1", () -> "loaded", GetPolicy.ofTtl(Duration.ofMillis(1000L), Duration.ofMillis(100L)))
    ).isEqualTo("v");
    verify(hotKeyCache).get(anyString(), any(Supplier.class), any(GetPolicy.class));
  }

  @Test
  void get_nullOptions_shouldDefault() {
    when(hotKeyCache.get(anyString(), any(Supplier.class), any(GetPolicy.class))).thenReturn("v");
    assertThat(zeta.get("key1", () -> "loaded", null)).isEqualTo("v");
    verify(hotKeyCache).get(
      eq("key1"),
      any(Supplier.class),
      argThat(o -> o.report() && o.stalePolicy() == StalePolicy.SOFT_REFRESH)
    );
  }

  @Test
  void get_withStalePolicy_shouldCarryIt() {
    when(hotKeyCache.get(anyString(), any(Supplier.class), any(GetPolicy.class))).thenReturn("v");
    zeta.get("key1", () -> "loaded", GetPolicy.defaults().returnStale());
    verify(hotKeyCache).get(eq("key1"), any(Supplier.class), argThat(o -> o.stalePolicy() == StalePolicy.RETURN));
  }

  @Test
  void get_withLoader_shouldPassLoaderThrough() {
    when(hotKeyCache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class))).thenReturn("v");
    CacheLoader<String, String> loader = mock(CacheLoader.class);
    when(loader.load("key1")).thenReturn("loaded");

    assertThat(zeta.get("key1", loader, GetPolicy.defaults())).isEqualTo("v");
    // The loader crosses the facade untouched — the engine derives the
    // admission filter from its isCacheable.
    verify(hotKeyCache).get(eq("key1"), eq(loader), eq(GetPolicy.defaults()));
  }

  @Test
  void get_withLambdaLoader_shouldPassThrough() {
    when(hotKeyCache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class))).thenReturn("v");
    zeta.get("key1", k -> "loaded", GetPolicy.defaults());
    // Plain lambda loader: isCacheable defaults to true.
    verify(hotKeyCache).get(eq("key1"), any(CacheLoader.class), eq(GetPolicy.defaults()));
  }

  /**
   * A business key is the caller's own string: it reaches the engine on write, is read back by the
   * same text, and a prefix sweep addresses the family by the prefix the caller wrote.
   */
  @Test
  void flatKey_shouldRoundTripAsTheCallerWroteIt() {
    zeta.put("users:42", "v", null);
    verify(hotKeyCache).putLocal("users:42", "v", 0L, 0L);

    when(hotKeyCache.get(eq("users:42"), any(Supplier.class), any(GetPolicy.class))).thenReturn("v");
    assertThat(zeta.get("users:42", () -> "loaded", null)).isEqualTo("v");

    zeta.clearPrefix("users:");
    verify(hotKeyCache).clearPrefix("users:", InvalidatePolicy.defaults());
  }

  // ── Batch get pass-through ──

  @Test
  @SuppressWarnings("unchecked")
  void getAll_shouldPassThroughEngineResult() {
    when(hotKeyCache.getAll(anyList(), any(BatchCacheLoader.class), any(GetPolicy.class))).thenAnswer(inv -> {
      List<String> keys = (List<String>) inv.getArgument(0);
      BatchCacheLoader<String, String> loader = (BatchCacheLoader<String, String>) inv.getArgument(1);
      Map<String, String> loaded = loader.loadBatch(Set.copyOf(keys));
      Map<String, String> out = new LinkedHashMap<>();
      for (String k : keys) {
        String v = loaded == null ? null : loaded.get(k);
        if (v != null) {
          out.put(k, v);
        }
      }
      return out;
    });

    Map<String, String> result = zeta.getAll(List.of("a", "b"), keys -> Map.of("b", "v:b"), null);

    // Missing key = miss: the map holds only the keys that produced a value.
    assertThat(result).containsExactly(Map.entry("b", "v:b"));
  }

  @Test
  void invalidate_shouldDelegateToCache() {
    zeta.invalidate("key1", null);
    verify(hotKeyCache).invalidate("key1", InvalidatePolicy.defaults());
  }

  @Test
  void invalidateAll_shouldDelegateToCache() {
    zeta.invalidateAll(List.of("k1", "k2"), InvalidatePolicy.defaults());
    verify(hotKeyCache).invalidate(List.of("k1", "k2"), InvalidatePolicy.defaults());
  }

  @Test
  void invalidateAll_shouldDropInvalidAndCollapseDuplicatesBeforeDelegating() {
    // The collection gate is the facade's: the engine never sees a null/blank
    // element or duplicate key, so its batch paths allocate one stamp per key.
    zeta.invalidateAll(Arrays.asList("k1", null, " ", "k2", "k1"), InvalidatePolicy.defaults());
    verify(hotKeyCache).invalidate(List.of("k1", "k2"), InvalidatePolicy.defaults());
  }

  @Test
  void invalidateAll_allInvalid_shouldNotReachTheEngine() {
    zeta.invalidateAll(Arrays.asList(null, ""), InvalidatePolicy.defaults());
    verify(hotKeyCache, never()).invalidate(anyList(), any(InvalidatePolicy.class));
  }

  @Test
  void invalidateAll_remoteScope_shouldDropInvalidKeysBeforeBroadcast() {
    zeta.invalidateAll(Arrays.asList("k1", null), new InvalidatePolicy(InvalidatePolicy.Scope.REMOTE, false));
    verify(hotKeyCache).invalidate(List.of("k1"), new InvalidatePolicy(InvalidatePolicy.Scope.REMOTE, false));
  }

  @Test
  @SuppressWarnings("unchecked")
  void getAll_shouldDropInvalidAndCollapseDuplicatesBeforeDelegating() {
    when(hotKeyCache.getAll(anyList(), any(BatchCacheLoader.class), any(GetPolicy.class))).thenReturn(Map.of());
    BatchCacheLoader<String, String> loader = keys -> Map.of("k1", "v");

    zeta.getAll(Arrays.asList("k1", null, " ", "k1"), loader, GetPolicy.defaults());

    verify(hotKeyCache).getAll(eq(List.of("k1")), same(loader), eq(GetPolicy.defaults()));
  }

  /**
   * The facade evaluates no TTL supplier: a batch of pure hits must keep the {@link GetPolicy} lazy
   * contract, so the caller's loader and policy travel to the engine untouched and
   * {@code ReadContext} rejects a negative supplier result at first use.
   */
  @Test
  @SuppressWarnings("unchecked")
  void getAll_shouldNotEvaluateTheLazyTtlsBeforeTheEngine() {
    when(hotKeyCache.getAll(anyList(), any(BatchCacheLoader.class), any(GetPolicy.class))).thenReturn(Map.of());
    BatchCacheLoader<String, String> loader = keys -> Map.of();
    AtomicInteger evaluations = new AtomicInteger();
    GetPolicy negative = new GetPolicy(
      () -> {
        evaluations.incrementAndGet();
        return 0L;
      },
      () -> {
        evaluations.incrementAndGet();
        return -2L;
      },
      StalePolicy.SOFT_REFRESH,
      true,
      false
    );

    zeta.getAll(List.of(), loader, negative);

    verify(hotKeyCache).getAll(eq(List.of()), same(loader), same(negative));
    assertThat(evaluations).as("the facade resolves no supplier; ReadContext owns the lazy validation").hasValue(0);
  }

  @Test
  @SuppressWarnings("unchecked")
  void getAll_shouldPassTheCallersLazyPolicyThroughUntouched() {
    when(hotKeyCache.getAll(anyList(), any(BatchCacheLoader.class), any(GetPolicy.class))).thenReturn(Map.of());
    BatchCacheLoader<String, String> loader = keys -> Map.of("k1", "v", "k2", "v");
    AtomicInteger evaluations = new AtomicInteger();
    GetPolicy lazy = new GetPolicy(
      () -> {
        evaluations.incrementAndGet();
        return 1_000L;
      },
      () -> {
        evaluations.incrementAndGet();
        return 100L;
      },
      StalePolicy.SOFT_REFRESH,
      true,
      false
    );

    zeta.getAll(List.of("k1", "k2"), loader, lazy);

    verify(hotKeyCache).getAll(eq(List.of("k1", "k2")), same(loader), same(lazy));
    assertThat(evaluations).as("the batch shares one lazy ReadContext inside the engine").hasValue(0);
  }

  @Test
  void invalidate_localOnly_shouldSuppressSync() {
    zeta.invalidate("key1", InvalidatePolicy.localOnly());
    verify(hotKeyCache).invalidate("key1", InvalidatePolicy.localOnly());
  }

  // ── put ──

  @Test
  void put_shouldDefaultToLocalWrite() {
    zeta.put("key1", "value", null);
    verify(hotKeyCache).putLocal("key1", "value", 0L, 0L);
    verify(hotKeyCache, never()).putThrough(anyString(), any(), anyLong(), anyLong());
  }

  @Test
  void put_sync_shouldDelegateToVersionedWrite() {
    zeta.put("key1", "value", PutPolicy.synced());
    verify(hotKeyCache).putThrough("key1", "value", 0L, 0L);
    verify(hotKeyCache, never()).putLocal(anyString(), any(), anyLong(), anyLong());
  }

  @Test
  void put_withTtl_shouldDelegateWithTtl() {
    zeta.put("key1", "value", PutPolicy.create(2000L, 200L, false));
    verify(hotKeyCache).putLocal("key1", "value", 2000L, 200L);
  }

  @Test
  void put_shouldRejectNullValue() {
    assertThatThrownBy(() -> zeta.put("k", null, PutPolicy.defaults())).isInstanceOf(NullPointerException.class);
  }

  @Test
  void put_shouldRejectANegativeHardTtl() {
    assertThatThrownBy(() -> zeta.put("k", "v", PutPolicy.create(-2L, 0L, false))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> zeta.put("k", "v", PutPolicy.create(-1L, 0L, false))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void put_shouldThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.put("k", "v", PutPolicy.defaults())).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void putAll_empty_shouldStillThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.putAll(Map.of(), PutPolicy.defaults())).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void refreshAll_empty_shouldStillThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.refreshAll(Map.of())).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void putAll_shouldDefaultToLocalBatchWrite() {
    Map<String, Object> entries = Map.of("k1", "v1", "k2", "v2");

    zeta.putAll(entries);

    verify(hotKeyCache).putAll(entries, 0L, 0L, false);
    verify(hotKeyCache, never()).putAll(entries, 0L, 0L, true);
  }

  @Test
  void putAll_sync_shouldDelegateToVersionedBatchWrite() {
    Map<String, Object> entries = Map.of("k1", "v1");

    zeta.putAll(entries, PutPolicy.synced());

    verify(hotKeyCache).putAll(entries, 0L, 0L, true);
  }

  @Test
  void putAll_validatesAndSubmitsOneSnapshot() {
    Map<String, Object> entries = new AbstractMap<>() {
      private int entrySetCalls;

      @Override
      public Set<Map.Entry<String, Object>> entrySet() {
        entrySetCalls++;
        return entrySetCalls == 1
          ? Map.<String, Object>of("good", "v").entrySet()
          : Map.<String, Object>of(" ", "v").entrySet();
      }

      @Override
      public int size() {
        return 1;
      }
    };

    zeta.putAll(entries, PutPolicy.defaults());

    // The engine receives the validated copy, not the caller's map: a second
    // traversal of the live map would expose the blank key injected above.
    verify(hotKeyCache).putAll(Map.of("good", "v"), 0L, 0L, false);
  }

  @Test
  void putAll_shouldRejectTheWholeBatchBeforeWriting() {
    Map<String, Object> entries = new LinkedHashMap<>();
    entries.put("k1", "v1");
    entries.put(" ", "v2");

    assertThatThrownBy(() -> zeta.putAll(entries, PutPolicy.defaults())).isInstanceOf(IllegalArgumentException.class);
    verify(hotKeyCache, never()).putAll(anyMap(), anyLong(), anyLong(), anyBoolean());
  }

  @Test
  void putAll_shouldRejectANullValueBeforeWriting() {
    Map<String, Object> entries = new LinkedHashMap<>();
    entries.put("k1", "v1");
    entries.put("k2", null);

    assertThatThrownBy(() -> zeta.putAll(entries, PutPolicy.defaults())).isInstanceOf(NullPointerException.class);
    verify(hotKeyCache, never()).putAll(anyMap(), anyLong(), anyLong(), anyBoolean());
  }

  @Test
  void putAll_empty_shouldBeANoOp() {
    zeta.putAll(Map.of(), PutPolicy.synced());

    verify(hotKeyCache, never()).putAll(anyMap(), anyLong(), anyLong(), anyBoolean());
  }

  @Test
  void putPolicy_rejectsNegativeAndUnencodableHardTtlAtConstruction() {
    assertThatThrownBy(() -> new PutPolicy(-2L, 0L, false)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new PutPolicy(3_000_000_000_000L, 0L, false))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("out of range");
  }

  @Test
  void refreshAll_validatesAndSubmitsOneSnapshot() {
    SingleSnapshotMap loaders = new SingleSnapshotMap();

    zeta.refreshAll(loaders);

    assertThat(loaders.entrySetCalls).as("one validation pass, one submission source").isEqualTo(1);
    verify(hotKeyCache).refresh(eq("good"), any(Supplier.class), eq(RefreshPolicy.defaults()), any());
  }

  /** A map whose second traversal would expose an entry absent from the validated snapshot. */
  private static final class SingleSnapshotMap extends AbstractMap<String, Supplier<?>> {

    private int entrySetCalls;

    @Override
    public Set<Map.Entry<String, Supplier<?>>> entrySet() {
      entrySetCalls++;
      if (entrySetCalls == 1) {
        return Map.<String, Supplier<?>>of("good", () -> "v").entrySet();
      }
      return Map.<String, Supplier<?>>of(" ", () -> "v").entrySet();
    }

    @Override
    public int size() {
      return 1;
    }
  }

  @Test
  void unsafe_raw_shouldDelegateToEngineTable() {
    @SuppressWarnings("unchecked")
    Cache<String, CacheEntry> table = mock(Cache.class);
    when(hotKeyCache.table()).thenReturn(table);
    assertThat(zeta.unsafe().raw()).isSameAs(table);
    verify(hotKeyCache).table();
  }

  @Test
  void unsafe_raw_shouldThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.unsafe().raw()).isInstanceOf(ZetaModeException.class);
  }

  // ── detector admin ──

  // ── detector feeds (tag family) ──

  @Test
  void tag_shouldRouteEveryOverloadThroughTheCanonicalPrimitive() {
    zeta.tag("a");
    zeta.tag("b", Zeta.TagMode.DETECT_ONLY);
    zeta.tag("c", 5L);
    zeta.tag("d", 7L, Zeta.TagMode.REPORT_ONLY);

    verify(hotKeyCache).recordAccess("a", 1L, Zeta.TagMode.RECORD);
    verify(hotKeyCache).recordAccess("b", 1L, Zeta.TagMode.DETECT_ONLY);
    verify(hotKeyCache).recordAccess("c", 5L, Zeta.TagMode.RECORD);
    verify(hotKeyCache).recordAccess("d", 7L, Zeta.TagMode.REPORT_ONLY);
  }

  @Test
  void tag_nullKey_shouldReject() {
    assertThatThrownBy(() -> zeta.tag(null, 1L, Zeta.TagMode.RECORD)).isInstanceOf(IllegalArgumentException.class);
    verify(hotKeyCache, never()).recordAccess(anyString(), anyLong(), any());
  }

  @Test
  void tag_nonPositiveCount_shouldReject() {
    assertThatThrownBy(() -> zeta.tag("k", 0, Zeta.TagMode.RECORD)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.tag("k", -1, Zeta.TagMode.RECORD)).isInstanceOf(IllegalArgumentException.class);
    verify(hotKeyCache, never()).recordAccess(anyString(), anyLong(), any());
  }

  @Test
  void tag_nullMode_shouldReject() {
    assertThatThrownBy(() -> zeta.tag("k", 1L, null)).isInstanceOf(NullPointerException.class);
    verify(hotKeyCache, never()).recordAccess(anyString(), anyLong(), any());
  }

  @Test
  void tagAll_shouldDelegateTheValidatedSnapshot() {
    Map<String, Long> counts = new LinkedHashMap<>();
    counts.put("a", 2L);
    counts.put("b", 3L);

    zeta.tagAll(counts, Zeta.TagMode.DETECT_ONLY);

    verify(hotKeyCache).recordAccess(eq(Map.of("a", 2L, "b", 3L)), eq(Zeta.TagMode.DETECT_ONLY));
  }

  @Test
  void tagAll_empty_shouldStillCheckModeAndDeployment() {
    assertThatThrownBy(() -> zeta.tagAll(Map.of(), null)).isInstanceOf(NullPointerException.class);
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.tagAll(Map.of(), Zeta.TagMode.RECORD)).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void tagAll_invalidEntry_shouldRejectTheWholeBatch() {
    assertThatThrownBy(() -> zeta.tagAll(Map.of("ok", 1L, " ", 2L), Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> zeta.tagAll(Map.of("ok", 1L, "bad", 0L), Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );

    Map<String, Long> nullCount = new LinkedHashMap<>();
    nullCount.put("k", null);
    assertThatThrownBy(() -> zeta.tagAll(nullCount, Zeta.TagMode.RECORD)).isInstanceOf(NullPointerException.class);
    verify(hotKeyCache, never()).recordAccess(anyMap(), any());
  }

  @Test
  void tagAll_collection_shouldSumDuplicateKeys() {
    zeta.tagAll(List.of("a", "a", "b"), Zeta.TagMode.DETECT_ONLY);
    verify(hotKeyCache).recordAccess(eq(Map.of("a", 2L, "b", 1L)), eq(Zeta.TagMode.DETECT_ONLY));
  }

  @Test
  void tagAll_collection_invalidElement_shouldReject() {
    assertThatThrownBy(() -> zeta.tagAll(Arrays.asList("a", null), Zeta.TagMode.RECORD)).isInstanceOf(
      IllegalArgumentException.class
    );
    verify(hotKeyCache, never()).recordAccess(anyMap(), any());
  }

  @Test
  void returnLocalTopNHotKeys_shouldDelegateToAppDetector() {
    List<Item> items = List.of(new Item("k", 10));
    when(appDetector.listTopN(3)).thenReturn(items);
    assertThat(zeta.detector().localTopKeys(3)).containsExactly(new Item("k", 10));
    verify(appDetector).listTopN(3);
  }

  @Test
  void returnLocalTopNHotKeys_shouldReturnEmptyWhenDetectorNull() {
    Zeta hk = new DefaultZeta(hotKeyCache, null, null, null, null);
    assertThat(hk.detector().localTopKeys(5)).isEmpty();
  }

  // ── clearAll (LOCAL + immediate) ──

  @Test
  void clearAll_localImmediate_shouldDelegateToALocalImmediateClear() {
    InvalidatePolicy policy = new InvalidatePolicy(InvalidatePolicy.Scope.LOCAL, true);
    zeta.clearAll(policy);
    verify(hotKeyCache).clear(policy);
  }

  @Test
  void forgetDedup_shouldDelegateToCache() {
    zeta.unsafe().forgetDedup("k");
    verify(hotKeyCache).forgetDedup("k");
  }

  @Test
  void forgetDedup_emptyArray_shouldNotReachTheEngine() {
    zeta.unsafe().forgetDedup();
    verify(hotKeyCache, never()).forgetDedup(any(String[].class));
  }

  @Test
  void forgetDedup_emptyArray_shouldStillThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.unsafe().forgetDedup()).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void forgetDedup_shouldRejectBlankKey() {
    // Same fail-fast contract as the single-key data verbs; the engine's dedup
    // loop assumes valid keys.
    assertThatThrownBy(() -> zeta.unsafe().forgetDedup("k1", " ")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void cacheMethods_shouldThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.get("k", () -> "v", GetPolicy.defaults())).isInstanceOf(
      ZetaModeException.class
    );
    assertThatThrownBy(() -> workerOnly.detector().isLocalHot("k")).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.warm()).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.peek("k")).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.peek("k", String.class)).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.peekAll(List.of("k"))).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.peekAll(List.of("k"), String.class)).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.peekEntries(List.of("k"))).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.invalidate("k", null)).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.put("k", "v", null)).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.clearAll(InvalidatePolicy.defaults())).isInstanceOf(ZetaModeException.class);
    assertThatThrownBy(() -> workerOnly.unsafe().forgetDedup("k")).isInstanceOf(ZetaModeException.class);
  }

  // ── stats ──

  @Test
  void stats_shouldDelegateToCache() {
    ZetaCacheStats stats = mock(ZetaCacheStats.class);
    when(hotKeyCache.stats()).thenReturn(stats);
    assertThat(zeta.stats()).isSameAs(stats);
    verify(hotKeyCache).stats();
  }

  @Test
  void stats_shouldThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(workerOnly::stats).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void zetaCacheStats_computesRequestCountAndRatesIncludingZeroRequests() {
    ZetaCacheStats empty = new ZetaCacheStats(0L, 0L, 0.9d, 1L, 0L);
    assertThat(empty.requestCount()).isZero();
    assertThat(empty.hitRate()).isZero();
    assertThat(empty.missRate()).isZero();

    ZetaCacheStats active = new ZetaCacheStats(3L, 1L, 2L, 5L);
    assertThat(active.requestCount()).isEqualTo(4L);
    assertThat(active.hitRate()).isEqualTo(0.75d);
    assertThat(active.missRate()).isEqualTo(0.25d);
  }

  // ── refresh ──

  @Test
  void refresh_shouldDefaultToLocalWithoutBroadcast() {
    zeta.refresh("k1", () -> "v");
    verify(hotKeyCache).refresh(eq("k1"), any(Supplier.class), eq(RefreshPolicy.defaults()), any());
  }

  @Test
  void refresh_synced_shouldBroadcast() {
    zeta.refresh("k1", () -> "v", RefreshPolicy.synced());
    verify(hotKeyCache).refresh(eq("k1"), any(Supplier.class), eq(RefreshPolicy.synced()), any());
  }

  @Test
  void refresh_withCacheLoader_shouldDefaultToLocalWithoutBroadcast() {
    CacheLoader<String, String> loader = key -> "v";

    zeta.refresh("k1", loader);

    verify(hotKeyCache).refresh(eq("k1"), same(loader), eq(RefreshPolicy.defaults()), any());
  }

  @Test
  void refresh_withCacheLoaderAndSync_shouldBroadcast() {
    CacheLoader<String, String> loader = key -> "v";

    zeta.refresh("k1", loader, RefreshPolicy.synced());

    verify(hotKeyCache).refresh(eq("k1"), same(loader), eq(RefreshPolicy.synced()), any());
  }

  @Test
  void refresh_shouldThrowInWorkerMode() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.refresh("k", () -> "v")).isInstanceOf(ZetaModeException.class);
  }

  @Test
  void refresh_partialWiring_cacheStillServes() {
    // The cache engine owns its detector by construction, so a facade wired
    // with a cache but no detector reference still serves the whole data plane.
    Zeta partial = new DefaultZeta(hotKeyCache, null, null, null, null);
    assertThat(partial.isCacheAvailable()).isTrue();
    when(hotKeyCache.peek("k")).thenReturn("v");
    String peeked = partial.peek("k");
    assertThat(peeked).isEqualTo("v");
    verify(hotKeyCache).peek("k");
  }

  @Test
  void refreshAll_shouldRefreshEachKey() {
    zeta.refreshAll(Map.of("k1", (Supplier<?>) () -> "v1", "k2", (Supplier<?>) () -> "v2"));
    verify(hotKeyCache, times(2)).refresh(anyString(), any(Supplier.class), eq(RefreshPolicy.defaults()), any());
  }

  @Test
  void refreshAll_sync_shouldBroadcastEachKey() {
    zeta.refreshAll(Map.of("k1", (Supplier<?>) () -> "v1", "k2", (Supplier<?>) () -> "v2"), RefreshPolicy.synced());

    verify(hotKeyCache).refresh(eq("k1"), any(Supplier.class), eq(RefreshPolicy.synced()), any());
    verify(hotKeyCache).refresh(eq("k2"), any(Supplier.class), eq(RefreshPolicy.synced()), any());
  }

  @Test
  void refreshAll_singleEntry_shouldRunInlineWithoutTheExecutor() {
    DefaultZeta facade = new DefaultZeta(
      hotKeyCache,
      appDetector,
      task -> {
        throw new AssertionError("a single-entry refresh must not enter the fan-out");
      },
      null,
      null
    );

    facade.refreshAll(Map.of("only", (Supplier<?>) () -> "v"));

    verify(hotKeyCache).refresh(eq("only"), any(Supplier.class), eq(RefreshPolicy.defaults()), any());
  }

  @Test
  void refreshAll_submissionError_shouldJoinAcceptedTasksBeforeRethrowing() {
    AtomicBoolean refreshed = new AtomicBoolean();
    doAnswer(invocation -> {
      Thread.sleep(150L);
      refreshed.set(true);
      return null;
    })
      .when(hotKeyCache)
      .refresh(anyString(), any(Supplier.class), any(RefreshPolicy.class), any());
    AtomicInteger submissions = new AtomicInteger();
    DefaultZeta facade = new DefaultZeta(
      hotKeyCache,
      appDetector,
      task -> {
        if (submissions.getAndIncrement() == 0) {
          Thread worker = new Thread(task, "refresh-all-submission-error");
          worker.setDaemon(true);
          worker.start();
        } else {
          throw new AssertionError("submission failed");
        }
      },
      null,
      null
    );

    assertThatThrownBy(() -> facade.refreshAll(Map.of("k1", (Supplier<?>) () -> "v1", "k2", (Supplier<?>) () -> "v2")))
      .isInstanceOf(AssertionError.class)
      .hasMessage("submission failed");
    assertThat(refreshed).as("the accepted task completed before refreshAll returned").isTrue();
  }

  @Test
  void refreshAll_errorIsPromotedOverEarlierRuntimeException() {
    IllegalStateException runtime = new IllegalStateException("first failure");
    AssertionError fatal = new AssertionError("fatal failure");
    doAnswer(invocation -> {
      if ("k1".equals(invocation.getArgument(0))) {
        throw runtime;
      }
      throw fatal;
    })
      .when(hotKeyCache)
      .refresh(anyString(), any(Supplier.class), any(RefreshPolicy.class), any());
    DefaultZeta facade = new DefaultZeta(hotKeyCache, appDetector, Runnable::run, null, null);
    Map<String, Supplier<?>> loaders = new LinkedHashMap<>();
    loaders.put("k1", () -> "v1");
    loaders.put("k2", () -> "v2");

    assertThatThrownBy(() -> facade.refreshAll(loaders))
      .isSameAs(fatal)
      .satisfies(error -> assertThat(error.getSuppressed()).containsExactly(runtime));
  }

  // ── Parameter validation ──

  @Test
  void get_shouldRejectNullKey() {
    assertThatThrownBy(() -> zeta.get(null, () -> "v", GetPolicy.defaults())).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void getAll_shouldRejectNullKeys() {
    assertThatThrownBy(() ->
      zeta.getAll((Collection<String>) null, keys -> Map.of(), GetPolicy.defaults())
    ).isInstanceOf(NullPointerException.class);
  }

  @Test
  void getAll_shouldRejectNullLoader() {
    assertThatThrownBy(() -> zeta.getAll(List.of("k"), null, GetPolicy.defaults())).isInstanceOf(
      NullPointerException.class
    );
  }

  @Test
  void put_shouldRejectNullKey() {
    assertThatThrownBy(() -> zeta.put(null, "v", PutPolicy.defaults())).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void invalidate_shouldRejectNullKey() {
    assertThatThrownBy(() -> zeta.invalidate((String) null, null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void invalidate_shouldRejectEmptyKey() {
    assertThatThrownBy(() -> zeta.invalidate("", null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void batchInvalidate_shouldRejectNullKeys() {
    assertThatThrownBy(() -> zeta.invalidateAll(null, null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void peek_shouldRejectNullKey() {
    assertThatThrownBy(() -> zeta.peek(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void peekAllAndPeekEntries_shouldRejectNullCollection() {
    assertThatThrownBy(() -> zeta.peekAll(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.peekEntries(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void clearPrefix_shouldRejectNullAndBlankPrefix() {
    assertThatThrownBy(() -> zeta.clearPrefix(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.clearPrefix("  ")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void isLocalHot_shouldRejectNullKey() {
    assertThatThrownBy(() -> zeta.detector().isLocalHot(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void refresh_shouldRejectNullKey() {
    assertThatThrownBy(() -> zeta.refresh(null, () -> "v")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void refresh_shouldRejectNullReader() {
    assertThatThrownBy(() -> zeta.refresh("k", (Supplier<String>) null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void refresh_shouldRejectNullLoader() {
    assertThatThrownBy(() -> zeta.refresh("k", (CacheLoader<String, String>) null)).isInstanceOf(
      NullPointerException.class
    );
  }

  @Test
  void workerMode_shouldStillRejectNullKey() {
    Zeta workerOnly = new DefaultZeta(null, null, null, null, null);
    assertThatThrownBy(() -> workerOnly.get(null, () -> "v", GetPolicy.defaults())).isInstanceOf(
      IllegalArgumentException.class
    );
  }
}
