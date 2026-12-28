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
package io.github.hyshmily.zeta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.RecordingSyncSink;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@ZetaContractTest
class ZetaReadWriteVerbsTest {

  private VirtualClock clock;
  private ZetaFixture fixture;
  private Zeta zeta;

  @BeforeEach
  void setUp(VirtualClock clock) {
    this.clock = clock;
    fixture = ZetaFixture.builder().clock(clock).build();
    zeta = fixture.zeta();
  }

  @AfterEach
  void tearDown() {
    fixture.close();
  }

  @Test
  void peekAndPeekAllAndPeekEntriesValidateKeysAndRespectType() {
    assertThat(zeta.<String>peek("missing")).isNull();
    zeta.put("k1", "v1");
    zeta.put("k2", 42);

    assertThat(zeta.<String>peek("k1")).isEqualTo("v1");
    assertThat(zeta.peek("k1", String.class)).isEqualTo("v1");
    assertThatThrownBy(() -> zeta.peek("k2", String.class)).isInstanceOf(ClassCastException.class);
    assertThat(zeta.peekAll(Arrays.asList("k1", "missing", "k1"))).containsExactly(Map.entry("k1", "v1"));
    assertThat(zeta.peekAll(Arrays.asList("k1", "missing", "k1"), String.class)).containsExactly(Map.entry("k1", "v1"));
    assertThatThrownBy(() -> zeta.peekAll(Arrays.asList("k1", "k2"), String.class)).isInstanceOf(
      ClassCastException.class
    );
    assertThatThrownBy(() -> zeta.peekAll(Arrays.asList("k1", null))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.peekAll(Arrays.asList("k1", " "))).isInstanceOf(IllegalArgumentException.class);

    Map<String, EntryView> entries = zeta.peekAllEntries(Arrays.asList("k1", "k1"));
    assertThat(entries).containsOnlyKeys("k1");
    assertThat(entries.get("k1").value()).isEqualTo("v1");
    assertThatThrownBy(() -> zeta.peekAllEntries(Arrays.asList("k1", ""))).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void lookupAndLookupAllServePresentEntriesAndValidateKeys() {
    zeta.put("k1", "v1");
    assertThat(zeta.<String>getIfPresent("k1")).isEqualTo("v1");
    assertThat(zeta.<String>getIfPresent("k2")).isNull();
    assertThat(zeta.<String>getAllPresent(Arrays.asList("k1", "k2", "k1"))).containsExactly(Map.entry("k1", "v1"));
    assertThat(zeta.<String>getAllPresent(List.of("k3"))).isEmpty();
    assertThatThrownBy(() -> zeta.getAllPresent(Arrays.asList("k1", null))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void getSupportsReaderNullPolicyReturnStaleAndLoaderAdmission() {
    assertThat(zeta.get("k1", () -> "loaded", null)).isEqualTo("loaded");
    assertThat(zeta.get("k1", () -> "other", GetPolicy.defaults())).isEqualTo("loaded");

    CacheLoader<String> rejecting = new CacheLoader<>() {
      @Override
      public String load(String key) {
        return "temp";
      }

      @Override
      public boolean isCacheable(String key, String value) {
        return false;
      }
    };
    assertThat(zeta.get("k2", rejecting, GetPolicy.defaults())).isEqualTo("temp");
    assertThat(zeta.<String>peek("k2")).isNull();

    assertThat(zeta.<String>get("k3", k -> "from-" + k, GetPolicy.defaults())).isEqualTo("from-k3");
    assertThat(zeta.<String>peek("k3")).isEqualTo("from-k3");

    zeta.put("stale", "old", PutPolicy.fromDeclared(10_000L, 1_000L, false, false));
    clock.advance(Duration.ofSeconds(2));
    assertThat(zeta.get("stale", () -> "fresh", GetPolicy.defaults().returnStale())).isEqualTo("old");
  }

  @Test
  void getAllDeduplicatesKeysOmitsMissesRejectsBlankKeysAndAppliesPolicy() {
    List<Set<String>> seen = new ArrayList<>();
    Map<String, String> result = zeta.getAll(
      Arrays.asList("a", "b", "a"),
      keys -> {
        seen.add(keys);
        return Map.of("b", "v:b");
      },
      GetPolicy.defaults().noReport()
    );

    assertThat(seen).containsExactly(Set.of("a", "b"));
    assertThat(result).containsExactly(Map.entry("b", "v:b"));
    assertThatThrownBy(() ->
      zeta.getAll(Arrays.asList("a", null), keys -> Map.of(), GetPolicy.defaults())
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.getAll(Arrays.asList("a", " "), keys -> Map.of(), GetPolicy.defaults())).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void putLocalSyncedAndTtlAndFlatKeyRoundTrip() {
    zeta.put("users:42", "v", PutPolicy.localOnly());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("users:42")).isEqualTo("v");
    assertThat(fixture.syncSink().count()).isZero();

    zeta.put("users:43", "synced", PutPolicy.defaults());
    fixture.drainTasks();
    WireCodec.SingleSync single = (WireCodec.SingleSync) RecordingSyncSink.decode(fixture.syncSink().only());
    assertThat(single.event().type()).isEqualTo(SyncType.INVALIDATE);
    assertThat(single.event().key()).isEqualTo("users:43");
    fixture.syncSink().clear();

    zeta.put("ttl", "short", PutPolicy.fromDeclared(2_000L, 200L, false, false));
    CacheEntry entry = fixture.rawCache().getIfPresent("ttl");
    assertThat(entry.getHardTtlMs()).isEqualTo(2_000L);
    assertThat(entry.getSoftTtlMs()).isEqualTo(200L);
    clock.advance(Duration.ofSeconds(3));
    assertThat(zeta.<String>peek("ttl")).isNull();

    zeta.invalidatePrefix("users:");
    fixture.drainTasks();
    assertThat(zeta.<String>peek("users:42")).isNull();
    assertThat(zeta.<String>peek("users:43")).isNull();
  }

  @Test
  void putAllHandlesLocalSyncedEmptySnapshotAndWholeBatchValidation() {
    zeta.putAll(Map.of("k1", "v1", "k2", "v2"), PutPolicy.localOnly());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k1")).isEqualTo("v1");
    assertThat(zeta.<String>peek("k2")).isEqualTo("v2");
    assertThat(fixture.syncSink().count()).isZero();

    zeta.putAll(Map.of("k3", "v3"), PutPolicy.defaults());
    fixture.drainTasks();
    assertThat(fixture.syncSink().count()).isEqualTo(1);

    zeta.putAll(Map.of(), PutPolicy.defaults());
    fixture.drainTasks();
    assertThat(fixture.syncSink().count()).isEqualTo(1);

    Map<String, Object> mutating = new AbstractMap<>() {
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
    zeta.putAll(mutating, PutPolicy.defaults());
    assertThat(zeta.<String>peek("good")).isEqualTo("v");

    Map<String, Object> badKey = new LinkedHashMap<>();
    badKey.put("ok1", "v1");
    badKey.put(" ", "v2");
    assertThatThrownBy(() -> zeta.putAll(badKey, PutPolicy.defaults())).isInstanceOf(IllegalArgumentException.class);
    assertThat(zeta.<String>peek("ok1")).isNull();

    Map<String, Object> nullValue = new LinkedHashMap<>();
    nullValue.put("ok2", "v1");
    nullValue.put("k", null);
    assertThatThrownBy(() -> zeta.putAll(nullValue, PutPolicy.defaults())).isInstanceOf(NullPointerException.class);
    assertThat(zeta.<String>peek("ok2")).isNull();
  }

  @Test
  void invalidateAndInvalidateAllHonorScopeDeduplicationAndEmptyBatch() {
    zeta.put("k1", "v1", PutPolicy.localOnly());
    zeta.put("k2", "v2", PutPolicy.localOnly());

    zeta.invalidate("k1", InvalidatePolicy.localOnly());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k1")).isNull();
    assertThat(fixture.syncSink().count()).isZero();

    zeta.invalidate("k2", null);
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k2")).isNull();
    assertThat(fixture.syncSink().count()).isEqualTo(1);
    fixture.syncSink().clear();

    zeta.put("k3", "v3", PutPolicy.localOnly());
    zeta.put("k4", "v4", PutPolicy.localOnly());
    zeta.invalidateAll(Arrays.asList("k3", "k4", "k3"), InvalidatePolicy.defaults());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k3")).isNull();
    assertThat(zeta.<String>peek("k4")).isNull();
    WireCodec.BatchSync batch = (WireCodec.BatchSync) RecordingSyncSink.decode(fixture.syncSink().only());
    assertThat(batch.entries())
      .extracting(e -> e.key())
      .containsExactly("k3", "k4");
    fixture.syncSink().clear();

    zeta.invalidateAll(List.of(), InvalidatePolicy.defaults());
    fixture.drainTasks();
    assertThat(fixture.syncSink().count()).isZero();

    zeta.put("kept", "v", PutPolicy.localOnly());
    assertThatThrownBy(() -> zeta.invalidateAll(Arrays.asList("kept", null), InvalidatePolicy.defaults())).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThat(zeta.<String>peek("kept")).isEqualTo("v");

    zeta.put("remote", "keep", PutPolicy.localOnly());
    zeta.invalidateAll(List.of("remote"), InvalidatePolicy.remoteOnly());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("remote")).isEqualTo("keep");
    WireCodec.BatchSync remote = (WireCodec.BatchSync) RecordingSyncSink.decode(fixture.syncSink().only());
    assertThat(remote.entries())
      .extracting(e -> e.key())
      .containsExactly("remote");
  }

  @Test
  void refreshAndRefreshAllSupportLocalSyncedSingleInlineAndSnapshot() {
    zeta.refresh("k1", () -> "v1");
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k1")).isEqualTo("v1");
    assertThat(fixture.syncSink().count()).isZero();

    zeta.refresh("k1", () -> "v2", RefreshPolicy.synced());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k1")).isEqualTo("v2");
    assertThat(fixture.syncSink().count()).isEqualTo(1);
    fixture.syncSink().clear();

    CacheLoader<String> loader = key -> "loaded-" + key;
    zeta.refresh("k2", loader);
    zeta.refresh("k3", loader, RefreshPolicy.synced());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("k2")).isEqualTo("loaded-k2");
    assertThat(zeta.<String>peek("k3")).isEqualTo("loaded-k3");
    assertThat(fixture.syncSink().count()).isEqualTo(1);
    fixture.syncSink().clear();

    zeta.refreshAll(Map.of("b1", (Supplier<?>) () -> "v1", "b2", (Supplier<?>) () -> "v2"), RefreshPolicy.synced());
    fixture.drainTasks();
    assertThat(zeta.<String>peek("b1")).isEqualTo("v1");
    assertThat(zeta.<String>peek("b2")).isEqualTo("v2");
    assertThat(fixture.syncSink().count()).isEqualTo(1);
    assertThat(RecordingSyncSink.decode(fixture.syncSink().only())).isInstanceOfSatisfying(
      WireCodec.BatchSync.class,
      batch -> {
        assertThat(batch.entries())
          .extracting(e -> e.type())
          .containsOnly(SyncType.REFRESH);
        assertThat(batch.entries())
          .extracting(e -> e.key())
          .containsExactlyInAnyOrder("b1", "b2");
      }
    );

    DefaultZeta noFanOut = new DefaultZeta(
      fixture.cache(),
      fixture.heavyKeeper(),
      task -> {
        throw new AssertionError("single-entry refresh must run inline");
      },
      fixture.policyStore(),
      fixture.heatView()
    );
    SingleSnapshotMap loaders = new SingleSnapshotMap();
    noFanOut.refreshAll(loaders);
    assertThat(loaders.entrySetCalls).isEqualTo(1);
    assertThat(zeta.<String>peek("good")).isEqualTo("v");
  }

  @Test
  void refreshAllJoinsAcceptedTaskBeforeRethrowingSubmissionError() throws InterruptedException {
    Thread caller = Thread.currentThread();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean refreshed = new AtomicBoolean();
    AtomicInteger submissions = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      DefaultZeta facade = new DefaultZeta(
        fixture.cache(),
        fixture.heavyKeeper(),
        task -> {
          if (submissions.getAndIncrement() == 0) {
            pool.execute(task);
          } else {
            throw new AssertionError("submission failed");
          }
        },
        fixture.policyStore(),
        fixture.heatView()
      );
      Map<String, Supplier<?>> loaders = new LinkedHashMap<>();
      loaders.put("k1", () -> {
        started.countDown();
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("interrupted", e);
        }
        refreshed.set(true);
        return "v1";
      });
      loaders.put("k2", () -> "v2");

      pool.execute(() -> {
        try {
          started.await();
          Await.until(() -> caller.getState() == Thread.State.WAITING);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          release.countDown();
        }
      });

      assertThatThrownBy(() -> facade.refreshAll(loaders))
        .isInstanceOf(AssertionError.class)
        .hasMessage("submission failed");
      assertThat(refreshed).isTrue();
      assertThat(zeta.<String>peek("k1")).isEqualTo("v1");
    } finally {
      release.countDown();
      pool.shutdownNow();
      assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  @Test
  void refreshAllPromotesFatalErrorOverEarlierRuntimeException() {
    IllegalStateException runtime = new IllegalStateException("first failure");
    AssertionError fatal = new AssertionError("fatal failure");
    DefaultZeta facade = new DefaultZeta(
      fixture.cache(),
      fixture.heavyKeeper(),
      Runnable::run,
      fixture.policyStore(),
      fixture.heatView()
    );
    Map<String, Supplier<?>> loaders = new LinkedHashMap<>();
    loaders.put("k1", () -> {
      throw runtime;
    });
    loaders.put("k2", () -> {
      throw fatal;
    });

    assertThatThrownBy(() -> facade.refreshAll(loaders))
      .isSameAs(fatal)
      .satisfies(error -> assertThat(error.getSuppressed()).containsExactly(runtime));
  }

  @Test
  void putPolicyAndFacadeValidateArguments() {
    assertThatThrownBy(() -> PutPolicy.fromDeclared(-2L, 0L, false, false)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> PutPolicy.fromDeclared(-1L, 0L, false, false)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> PutPolicy.fromDeclared(3_000_000_000_000L, 0L, false, false))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("out of range");

    assertThatThrownBy(() -> zeta.peek(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.peek("k", null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.peek(" ", String.class)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.peekAll(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.peekAll(List.of("k"), null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.peekAll(null, String.class)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.peekAllEntries(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.getIfPresent(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.getIfPresent(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.getAllPresent(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.get(null, () -> "v", GetPolicy.defaults())).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() ->
      zeta.getAll((Collection<String>) null, keys -> Map.of(), GetPolicy.defaults())
    ).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() ->
      zeta.getAll(List.of("k"), (BatchCacheLoader<Object>) null, GetPolicy.defaults())
    ).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.put(null, "v", PutPolicy.defaults())).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.put("k", null, PutPolicy.defaults())).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.invalidate((String) null, null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.invalidate("", null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.invalidateAll(null, null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.invalidatePrefix(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.invalidatePrefix("  ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.refresh(null, () -> "v")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> zeta.refresh("k", (Supplier<String>) null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> zeta.refresh("k", (CacheLoader<String>) null)).isInstanceOf(NullPointerException.class);
  }

  /** A fresh hit is served without the pattern loader; only a read that must load requires one. */
  @Test
  void patternBackedGetServesFreshHitsWithoutALoaderAndRejectsALoaderlessMiss() {
    try (
      ZetaFixture patterned = ZetaFixture.builder()
        .clock(clock)
        .policies(registry -> registry.pattern("plain:*", rule -> rule.hardTtl(Duration.ofMinutes(1))))
        .build()
    ) {
      Zeta facade = patterned.zeta();
      facade.put("plain:1", "v1", PutPolicy.localOnly());

      assertThat(facade.get("plain:1", String.class)).isEqualTo("v1");
      assertThat(facade.stats().hitCount()).isEqualTo(1);
      assertThatThrownBy(() -> facade.get("plain:1", Integer.class)).isInstanceOf(ClassCastException.class);
      assertThatThrownBy(() -> facade.get("plain:2", String.class))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no pattern declares a background loader for key 'plain:2'");
    }
  }

  /** Typed batch present-reads keep input order and fail the call on a mismatched resident. */
  @Test
  void typedGetAllPresentChecksEveryServedValue() {
    zeta.put("k1", "v1");
    zeta.put("k2", "v2");
    zeta.put("n", 42);

    assertThat(zeta.getAllPresent(List.of("k2", "k1"), String.class)).containsExactly(
      Map.entry("k2", "v2"),
      Map.entry("k1", "v1")
    );
    assertThatThrownBy(() -> zeta.getAllPresent(List.of("k1", "n"), String.class)).isInstanceOf(
      ClassCastException.class
    );
  }

  private static final class SingleSnapshotMap extends AbstractMap<String, Supplier<?>> {

    private int entrySetCalls;

    @Override
    public Set<Map.Entry<String, Supplier<?>>> entrySet() {
      entrySetCalls++;
      return entrySetCalls == 1
        ? Map.<String, Supplier<?>>of("good", () -> "v").entrySet()
        : Map.<String, Supplier<?>>of(" ", () -> "v").entrySet();
    }

    @Override
    public int size() {
      return 1;
    }
  }
}
