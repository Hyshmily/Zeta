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
package io.github.hyshmily.zeta.testkit.hygiene;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.testkit.engine.EngineTestKit;

/** Verifies baseline handling, non-Zeta exclusion, and leak reporting in {@link ThreadLeakExtension}. */
@ZetaUnitTest
@Execution(ExecutionMode.SAME_THREAD)
@ResourceLock(value = ZetaLocks.GLOBAL_THREADS, mode = ResourceAccessMode.READ_WRITE)
class ThreadLeakExtensionTest {

  @Test
  void ignoresBaselineZetaAndNonZetaThreads() throws Exception {
    CountDownLatch baselineRelease = new CountDownLatch(1);
    CountDownLatch baselineStarted = new CountDownLatch(1);
    Thread baseline = startNamed("zeta-baseline-fixture", baselineStarted, baselineRelease);
    NonZetaFixture.release = new CountDownLatch(1);
    NonZetaFixture.started = new CountDownLatch(1);
    try {
      assertThat(baselineStarted.await(5, TimeUnit.SECONDS)).isTrue();
      EngineTestKit.engine("junit-jupiter")
        .selectors(DiscoverySelectors.selectClass(NonZetaFixture.class))
        .execute()
        .testEvents()
        .assertStatistics(stats -> stats.succeeded(1).failed(0));
    } finally {
      baselineRelease.countDown();
      NonZetaFixture.release.countDown();
      joinQuietly(baseline);
      joinQuietly(NonZetaFixture.spawned);
    }
  }

  @Test
  void passesWhenSpawnedZetaThreadExitsBeforeTeardown() throws Exception {
    ExitingZetaFixture.release = new CountDownLatch(1);
    ExitingZetaFixture.started = new CountDownLatch(1);
    try {
      EngineTestKit.engine("junit-jupiter")
        .selectors(DiscoverySelectors.selectClass(ExitingZetaFixture.class))
        .execute()
        .testEvents()
        .assertStatistics(stats -> stats.succeeded(1).failed(0));
    } finally {
      ExitingZetaFixture.release.countDown();
      joinQuietly(ExitingZetaFixture.spawned);
    }
  }

  @Test
  void failsWithDetailsWhenZetaThreadSurvivesTeardown() throws Exception {
    LeakingZetaFixture.release = new CountDownLatch(1);
    LeakingZetaFixture.started = new CountDownLatch(1);
    try {
      Throwable failure = EngineTestKit.engine("junit-jupiter")
        .selectors(DiscoverySelectors.selectClass(LeakingZetaFixture.class))
        .execute()
        .testEvents()
        .failed()
        .stream()
        .findFirst()
        .flatMap(event -> event.getPayload(TestExecutionResult.class))
        .flatMap(TestExecutionResult::getThrowable)
        .orElseThrow(() -> new AssertionError("Expected ThreadLeakExtension failure"));

      assertThat(failure)
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("Leaked 1 tracked thread(s)")
        .hasMessageContaining("zeta-leak-fixture")
        .hasMessageContaining("id=" + LeakingZetaFixture.spawned.getId())
        .hasMessageContaining("state=")
        .hasMessageContaining("daemon=");
    } finally {
      LeakingZetaFixture.release.countDown();
      joinQuietly(LeakingZetaFixture.spawned);
    }
  }

  private static Thread startNamed(String name, CountDownLatch ready, CountDownLatch gate) {
    Thread thread = Executors.defaultThreadFactory().newThread(() -> {
      ready.countDown();
      try {
        gate.await(5, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    thread.setName(name);
    thread.setDaemon(true);
    thread.start();
    return thread;
  }

  private static void joinQuietly(Thread thread) throws InterruptedException {
    if (thread != null) {
      thread.join(5_000L);
    }
  }

  static class NonZetaFixture {

    static volatile CountDownLatch release;
    static volatile CountDownLatch started;
    static volatile Thread spawned;

    @RegisterExtension
    final ThreadLeakExtension leakExtension = new ThreadLeakExtension(Duration.ofMillis(40));

    @Test
    void spawnsNonZetaThread() throws Exception {
      spawned = startNamed("worker-non-zeta-fixture", started, release);
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
    }
  }

  static class ExitingZetaFixture {

    static volatile CountDownLatch release;
    static volatile CountDownLatch started;
    static volatile Thread spawned;

    @RegisterExtension
    final ThreadLeakExtension leakExtension = new ThreadLeakExtension(Duration.ofMillis(200));

    @Test
    void spawnsAndStopsZetaThread() throws Exception {
      spawned = startNamed("zeta-exit-fixture", started, release);
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
      release.countDown();
      spawned.join(5_000L);
    }
  }

  static class LeakingZetaFixture {

    static volatile CountDownLatch release;
    static volatile CountDownLatch started;
    static volatile Thread spawned;

    @RegisterExtension
    final ThreadLeakExtension leakExtension = new ThreadLeakExtension(Duration.ofMillis(40));

    @Test
    void leaksZetaThread() throws Exception {
      spawned = startNamed("zeta-leak-fixture", started, release);
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
    }
  }
}
