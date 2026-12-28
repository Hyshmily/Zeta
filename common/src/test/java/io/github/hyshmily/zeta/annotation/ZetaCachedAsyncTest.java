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
package io.github.hyshmily.zeta.annotation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.ZetaTestClock;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Tests {@link ZetaCached} with {@link CompletionStage}, {@link CompletableFuture}, and Reactor {@link Mono}. */
@ZetaUnitTest
@ResourceLock(ZetaLocks.TIME_SOURCE)
class ZetaCachedAsyncTest {

  static class AsyncService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'cs:' + #id", condition = "#id != 'skip'", unless = "#result == 'veto'")
    public CompletionStage<String> loadStage(String id) {
      calls.incrementAndGet();
      return CompletableFuture.completedFuture("null".equals(id) ? null : "veto".equals(id) ? "veto" : "cs-" + id);
    }

    @ZetaCached(key = "'cf:' + #id", hardTtl = "10s", softTtl = "2s")
    public CompletableFuture<String> loadFuture(String id) {
      int n = calls.incrementAndGet();
      return CompletableFuture.completedFuture("cf-" + id + "-" + n);
    }

    @ZetaCached(key = "'mono:' + #id", condition = "#id != 'skip'", unless = "#result == 'veto'")
    public Mono<String> loadMono(String id) {
      return Mono.defer(() -> {
        calls.incrementAndGet();
        if ("empty".equals(id)) {
          return Mono.empty();
        }
        return Mono.just("veto".equals(id) ? "veto" : "mono-" + id);
      });
    }
  }

  static class InvalidStageWarmService {

    @ZetaCached(key = "'u:' + #id", pattern = "u:*")
    public CompletionStage<String> load(String id) {
      return CompletableFuture.completedFuture(id);
    }
  }

  static class InvalidMonoWarmService {

    @ZetaCached(key = "'m:' + #id", pattern = "m:*")
    public Mono<String> load(String id) {
      return Mono.just(id);
    }
  }

  static class InvalidFutureService {

    @ZetaCached(key = "'f:' + #id")
    public Future<String> load(String id) {
      return CompletableFuture.completedFuture(id);
    }
  }

  static class InvalidStreamService {

    @ZetaCached(key = "'s:' + #id")
    public Stream<String> load(String id) {
      return Stream.of(id);
    }
  }

  static class InvalidFluxService {

    @ZetaCached(key = "'x:' + #id")
    public Flux<String> load(String id) {
      return Flux.just(id);
    }
  }

  static class InvalidPutAsyncService {

    @ZetaPut(key = "'p:' + #id")
    public CompletableFuture<String> save(String id) {
      return CompletableFuture.completedFuture(id);
    }
  }

  @Test
  void cachesCompletionStageAndHonorsConditionUnlessAndNull() {
    try (ZetaFixture fixture = ZetaFixture.create(); AnnotationHarness harness = AnnotationHarness.create(fixture)) {
      AsyncService raw = new AsyncService();
      AsyncService proxy = harness.proxy(raw);

      assertThat(proxy.loadStage("1").toCompletableFuture().join()).isEqualTo("cs-1");
      assertThat(proxy.loadStage("1").toCompletableFuture().join()).isEqualTo("cs-1");
      assertThat(raw.calls).hasValue(1);

      assertThat(proxy.loadStage("veto").toCompletableFuture().join()).isEqualTo("veto");
      assertThat(fixture.zeta().<String>peek("cs:veto")).isNull();

      assertThat(proxy.loadStage("null").toCompletableFuture().join()).isNull();
      assertThat(fixture.zeta().<String>peek("cs:null")).isNull();

      assertThat(proxy.loadStage("skip").toCompletableFuture().join()).isEqualTo("cs-skip");
      assertThat(fixture.zeta().<String>peek("cs:skip")).isNull();
      assertThat(raw.calls).hasValue(4);
    }
  }

  @Test
  void cachesCompletableFutureAndTriggersReflectiveSoftRefresh() {
    try (
      ZetaTestClock clock = ZetaTestClock.fixed();
      ZetaFixture fixture = ZetaFixture.builder()
        .cacheProperties(p -> p.setTtlJitter(0.0))
        .build();
      AnnotationHarness harness = AnnotationHarness.create(fixture)
    ) {
      AsyncService raw = new AsyncService();
      AsyncService proxy = harness.proxy(raw);

      assertThat(proxy.loadFuture("7").join()).isEqualTo("cf-7-1");
      assertThat(proxy.loadFuture("7").join()).isEqualTo("cf-7-1");
      assertThat(raw.calls).hasValue(1);

      clock.advance(Duration.ofSeconds(3));
      assertThat(proxy.loadFuture("7").join()).isEqualTo("cf-7-1");
      assertThat(raw.calls).hasValue(2);
      assertThat(fixture.zeta().<String>peek("cf:7")).isEqualTo("cf-7-2");
    }
  }

  @Test
  void cachesReactorMonoLazilyAndHonorsEmptyUnlessAndCondition() {
    try (ZetaFixture fixture = ZetaFixture.create(); AnnotationHarness harness = AnnotationHarness.create(fixture)) {
      AsyncService raw = new AsyncService();
      AsyncService proxy = harness.proxy(raw);

      Mono<String> cold = proxy.loadMono("42");
      assertThat(raw.calls).hasValue(0);
      assertThat(cold.block()).isEqualTo("mono-42");
      assertThat(raw.calls).hasValue(1);
      assertThat(proxy.loadMono("42").block()).isEqualTo("mono-42");
      assertThat(raw.calls).hasValue(1);

      assertThat(proxy.loadMono("empty").blockOptional()).isEmpty();
      assertThat(fixture.zeta().<String>peek("mono:empty")).isNull();

      assertThat(proxy.loadMono("veto").block()).isEqualTo("veto");
      assertThat(fixture.zeta().<String>peek("mono:veto")).isNull();

      fixture.zeta().put("mono:skip", "cached-skip", PutPolicy.localOnly());
      assertThat(proxy.loadMono("skip").block()).isEqualTo("mono-skip");
    }
  }

  @Test
  void rejectsWarmPatternOnAsyncAndRejectsUnsupportedAsyncOrStreamingTypes() {
    try (AnnotationHarness harness = AnnotationHarness.create()) {
      assertThatThrownBy(() -> harness.proxy(new InvalidStageWarmService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("asynchronous");
      assertThatThrownBy(() -> harness.proxy(new InvalidMonoWarmService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("asynchronous");
      assertThatThrownBy(() -> harness.proxy(new InvalidFutureService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("asynchronous");
      assertThatThrownBy(() -> harness.proxy(new InvalidStreamService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("asynchronous");
      assertThatThrownBy(() -> harness.proxy(new InvalidFluxService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("asynchronous");
      assertThatThrownBy(() -> harness.proxy(new InvalidPutAsyncService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("asynchronous");
    }
  }
}
