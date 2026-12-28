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
package io.github.hyshmily.zeta.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.AssertCleanLogs;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Verifies clean-log acceptance, WARN/ERROR detection, and Netty leak detection in {@link AssertCleanLogs}. */
@ZetaContractTest
class LogHygieneExtensionTest {

  @Test
  void ignoresInfoAndPassesWhenLogsAreClean() {
    runFixture(CleanFixture.class)
      .testEvents()
      .assertStatistics(stats -> stats.succeeded(1).failed(0));
  }

  @Test
  void failsOnUnexpectedWarnLog() {
    List<Throwable> failures = failureThrowables(runFixture(WarnFixture.class));
    assertThat(failures).hasSize(1);
    assertThat(failures.get(0))
      .isInstanceOf(AssertionError.class)
      .hasMessageContaining("WARN")
      .hasMessageContaining("unexpected-warn");
  }

  @Test
  void failsOnSimulatedNettyLeakFromAnotherThread() {
    List<Throwable> failures = failureThrowables(runFixture(NettyLeakFixture.class));
    assertThat(failures).hasSize(1);
    assertThat(failures.get(0)).isInstanceOf(AssertionError.class).hasMessageContaining("LEAK:");
  }

  private static EngineExecutionResults runFixture(Class<?> fixture) {
    return EngineTestKit.engine("junit-jupiter").selectors(DiscoverySelectors.selectClass(fixture)).execute();
  }

  private static List<Throwable> failureThrowables(EngineExecutionResults results) {
    return results
      .testEvents()
      .failed()
      .stream()
      .map(event -> event.getPayload(TestExecutionResult.class).flatMap(TestExecutionResult::getThrowable).orElse(null))
      .filter(Objects::nonNull)
      .toList();
  }

  @AssertCleanLogs
  static class CleanFixture {

    @Test
    void logsOnlyInfo() {
      LoggerFactory.getLogger("zeta.test.clean").info("all good");
    }
  }

  @AssertCleanLogs
  static class WarnFixture {

    @Test
    void logsWarn() {
      LoggerFactory.getLogger("zeta.test.warn").warn("unexpected-warn");
    }
  }

  @AssertCleanLogs
  static class NettyLeakFixture {

    @Test
    void logsLeakFromBackgroundThread() throws Exception {
      Logger leakLogger = LoggerFactory.getLogger("io.netty.util.ResourceLeakDetector");
      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        pool.submit(() -> leakLogger.error("LEAK: ByteBuf.release() was not called")).get(2, TimeUnit.SECONDS);
      } finally {
        pool.shutdownNow();
      }
    }
  }
}
