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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * SingleFlight lifecycle invariants inside {@link HotKeyCache}: transactional loads never store,
 * declined admissions leave no phantom flight, hard expiry forgets dedup state, raw removals pair
 * with {@code forgetDedup}, and concurrent reads coalesce onto one loader before hitting L1.
 */
@ZetaContractTest
class HotKeyCacheSingleFlightLifecycleTest {

  @Test
  @DisplayName("a caller-affine load inside a read-write transaction never stores, even after commit")
  void transactionalLoadDoesNotStore() {
    GetPolicy policy = GetPolicy.defaults().callerRuns();
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try (ZetaFixture fixture = ZetaFixture.create()) {
      String value = fixture.cache().get("tx", () -> "v", policy);

      assertThat(value).isEqualTo("v");
      assertThat(fixture.rawCache().getIfPresent("tx")).isNull();

      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

      assertThat(fixture.rawCache().getIfPresent("tx")).isNull();
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }

  @Test
  @DisplayName("isCacheable=false leaves no L1 entry and no phantom future: the second get re-invokes the loader")
  void isCacheableFalse_secondGetReinvokesLoader() {
    AtomicInteger calls = new AtomicInteger();
    CacheLoader<String> loader = new CacheLoader<>() {
      @Override
      public String load(String key) {
        return "v" + calls.incrementAndGet();
      }

      @Override
      public boolean isCacheable(String key, String value) {
        return false;
      }
    };
    try (ZetaFixture fixture = ZetaFixture.create()) {
      String first = fixture.cache().get("k", loader, GetPolicy.defaults());
      String second = fixture.cache().get("k", loader, GetPolicy.defaults());

      assertThat(first).isEqualTo("v1");
      assertThat(second).isEqualTo("v2");
      assertThat(calls).hasValue(2);
      assertThat(fixture.rawCache().getIfPresent("k")).isNull();
      assertThat(fixture.singleFlight().estimatedInFlightSize()).isZero();
    }
  }

  @Test
  @DisplayName("hard expiry forgets the dedup entry: a post-expiry read reloads, never replays the dead future")
  void hardExpiry_forgetsDedupEntry(VirtualClock clock) {
    AtomicInteger calls = new AtomicInteger();
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setHardTtl("150ms"))
        .build()
    ) {
      HotKeyCache cache = fixture.cache();

      String first = cache.get("k", key -> "v" + calls.incrementAndGet(), GetPolicy.defaults().returnStale());
      assertThat(first).isEqualTo("v1");

      // Advance past the 150 ms hard TTL (+5% jitter) while staying inside the 5 s dedup window.
      clock.advance(Duration.ofMillis(400));

      String second = cache.get("k", key -> "v" + calls.incrementAndGet(), GetPolicy.defaults().returnStale());
      assertThat(second).isEqualTo("v2");
      assertThat(calls).hasValue(2);
    }
  }

  @Test
  @DisplayName("a raw removal + forgetDedup: the in-flight load serves but never re-populates, the next get reloads")
  void rawRemoval_withForgetDedup_armsTheInFlightGuard() throws Exception {
    ExecutorService callers = Executors.newSingleThreadExecutor();
    ExecutorService flightExecutor = Executors.newCachedThreadPool();
    AtomicInteger calls = new AtomicInteger();
    try (RaceGate gate = new RaceGate(); ZetaFixture fixture = ZetaFixture.builder().executor(flightExecutor).build()) {
      HotKeyCache cache = fixture.cache();
      fixture.rawCache().asMap().remove("guarded");

      Future<String> inFlight = callers.submit(() ->
        cache.get(
          "guarded",
          () -> {
            gate.arriveAndWait("load-entered");
            return "v" + calls.incrementAndGet();
          },
          GetPolicy.defaults().returnStale()
        )
      );
      gate.awaitArrivals("load-entered", 1);

      cache.forgetDedup("guarded");
      gate.release("load-entered");

      assertThat(inFlight.get(5, TimeUnit.SECONDS)).isEqualTo("v1");
      assertThat(fixture.rawCache().getIfPresent("guarded")).isNull();

      String next = cache.get("guarded", () -> "w" + calls.incrementAndGet(), GetPolicy.defaults().returnStale());
      assertThat(next).isEqualTo("w2");
      assertThat(calls).hasValue(2);
    } finally {
      shutdownAndAwait(callers);
      shutdownAndAwait(flightExecutor);
    }
  }

  @Test
  @DisplayName("forgetDedup clears a settled key so the next load invokes the reader fresh")
  void forgetDedup_allowsFreshLoadAfterSettlement() {
    AtomicInteger calls = new AtomicInteger();
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.singleFlight().load("retained", () -> "x" + calls.incrementAndGet(), false, v -> {});
      assertThat(calls).hasValue(1);

      fixture.cache().forgetDedup("retained");

      fixture.singleFlight().load("retained", () -> "y" + calls.incrementAndGet(), false, v -> {});
      assertThat(calls).hasValue(2);
    }
  }

  @Test
  @DisplayName("concurrent T1/T2 merge onto one loader execution; T3 after the commit hits L1")
  void concurrentLoaders_mergeOnceThenHitL1() throws Exception {
    ExecutorService callers = Executors.newFixedThreadPool(2);
    ExecutorService flightExecutor = Executors.newCachedThreadPool();
    AtomicReference<Thread> t2Thread = new AtomicReference<>();
    AtomicBoolean t2LoaderRan = new AtomicBoolean();
    AtomicInteger calls = new AtomicInteger();
    try (RaceGate gate = new RaceGate(); ZetaFixture fixture = ZetaFixture.builder().executor(flightExecutor).build()) {
      HotKeyCache cache = fixture.cache();

      Future<String> t1 = callers.submit(() ->
        cache.get(
          "k",
          () -> {
            calls.incrementAndGet();
            gate.arriveAndWait("t1-in-loader");
            return "v";
          },
          GetPolicy.defaults()
        )
      );
      gate.awaitArrivals("t1-in-loader", 1);

      Future<String> t2 = callers.submit(() -> {
        t2Thread.set(Thread.currentThread());
        return cache.get(
          "k",
          () -> {
            t2LoaderRan.set(true);
            calls.incrementAndGet();
            return "v-duplicate";
          },
          GetPolicy.defaults()
        );
      });
      Await.until(() -> isParked(t2Thread.get()));

      assertThat(t2LoaderRan).isFalse();
      gate.release("t1-in-loader");

      assertThat(t1.get(5, TimeUnit.SECONDS)).isEqualTo("v");
      assertThat(t2.get(5, TimeUnit.SECONDS)).isEqualTo("v");
      assertThat(calls).hasValue(1);

      String third = cache.get(
        "k",
        () -> {
          calls.incrementAndGet();
          return "v-reload";
        },
        GetPolicy.defaults()
      );
      assertThat(third).isEqualTo("v");
      assertThat(calls).hasValue(1);
    } finally {
      shutdownAndAwait(callers);
      shutdownAndAwait(flightExecutor);
    }
  }

  private static boolean isParked(@org.jspecify.annotations.Nullable Thread thread) {
    if (thread == null) {
      return false;
    }
    Thread.State state = thread.getState();
    return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
  }

  private static void shutdownAndAwait(ExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
