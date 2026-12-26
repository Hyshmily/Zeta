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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.hygiene.UncaughtExceptionExtension;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.testkit.engine.EngineTestKit;

/** Verifies clean passes and suppressed failure aggregation in {@link UncaughtExceptionExtension}. */
@ZetaUnitTest
class UncaughtExceptionExtensionTest {

  @Test
  void passesWhenNothingIsRegisteredOrNoTaskFails() {
    EngineTestKit.engine("junit-jupiter")
      .selectors(
        DiscoverySelectors.selectClass(UnregisteredFixture.class),
        DiscoverySelectors.selectClass(CleanFixture.class)
      )
      .execute()
      .testEvents()
      .assertStatistics(stats -> stats.succeeded(2).failed(0));
  }

  @Test
  void reportsFirstFailureAndAttachesRemainingAsSuppressed() {
    Throwable failure = EngineTestKit.engine("junit-jupiter")
      .selectors(DiscoverySelectors.selectClass(FailingFixture.class))
      .execute()
      .testEvents()
      .failed()
      .stream()
      .findFirst()
      .flatMap(event -> event.getPayload(TestExecutionResult.class))
      .flatMap(TestExecutionResult::getThrowable)
      .orElseThrow(() -> new AssertionError("Expected UncaughtExceptionExtension failure"));

    assertThat(failure).isInstanceOf(AssertionError.class).hasCauseInstanceOf(IllegalStateException.class);
    assertThat(failure.getCause()).hasMessage("first-boom");
    assertThat(failure.getSuppressed()).hasSize(1);
    assertThat(failure.getSuppressed()[0]).isInstanceOf(AssertionError.class);
    assertThat(failure.getSuppressed()[0].getCause()).hasMessage("second-boom");
  }

  @ExtendWith(UncaughtExceptionExtension.class)
  static class UnregisteredFixture {

    @Test
    void passes() {}
  }

  @ExtendWith({ UncaughtExceptionExtension.class, CleanRegistration.class })
  static class CleanFixture {

    static volatile RecordingExecutor executor;

    @Test
    void runsTaskSuccessfully() {
      executor.execute(() -> {});
    }
  }

  @ExtendWith({ UncaughtExceptionExtension.class, FailingRegistration.class })
  static class FailingFixture {

    static volatile RecordingExecutor firstExecutor;
    static volatile RecordingExecutor secondExecutor;

    @Test
    void capturesFailuresFromMultipleExecutors() {
      assertThatThrownBy(() ->
        firstExecutor.execute(() -> {
          throw new IllegalStateException("first-boom");
        })
      ).hasMessage("first-boom");
      assertThatThrownBy(() ->
        secondExecutor.execute(() -> {
          throw new IllegalArgumentException("second-boom");
        })
      ).hasMessage("second-boom");
    }
  }

  static class CleanRegistration implements BeforeEachCallback {

    @Override
    public void beforeEach(ExtensionContext context) {
      CleanFixture.executor = RecordingExecutor.direct();
      UncaughtExceptionExtension.register(context, CleanFixture.executor);
    }
  }

  static class FailingRegistration implements BeforeEachCallback {

    @Override
    public void beforeEach(ExtensionContext context) {
      FailingFixture.firstExecutor = RecordingExecutor.direct();
      FailingFixture.secondExecutor = RecordingExecutor.direct();
      UncaughtExceptionExtension.register(context, FailingFixture.firstExecutor);
      UncaughtExceptionExtension.register(context, FailingFixture.secondExecutor);
    }
  }
}
