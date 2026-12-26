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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Verifies prompt completion and descriptive timeout failures in {@link Await}. */
@ZetaUnitTest
class AwaitTest {

  @Test
  void returnsPromptlyOnceConditionOrAssertionPasses() {
    AtomicInteger ticks = new AtomicInteger();
    Await.until(() -> ticks.incrementAndGet() >= 3, Duration.ofSeconds(1));
    assertThat(ticks.get()).isGreaterThanOrEqualTo(3);

    AtomicInteger assertions = new AtomicInteger();
    Await.untilAsserted(
      () -> assertThat(assertions.incrementAndGet()).isGreaterThanOrEqualTo(3),
      Duration.ofSeconds(1)
    );
    assertThat(assertions.get()).isGreaterThanOrEqualTo(3);
  }

  @Test
  void failsWithTimeoutMessageAndLastCause() {
    assertThatThrownBy(() -> Await.until(() -> false, Duration.ofMillis(25)))
      .isInstanceOf(AssertionError.class)
      .hasMessageContaining("Condition was not satisfied");

    assertThatThrownBy(() ->
      Await.untilAsserted(
        () -> {
          throw new IllegalStateException("not ready");
        },
        Duration.ofMillis(25)
      )
    )
      .isInstanceOf(AssertionError.class)
      .hasMessageContaining("not ready")
      .hasCauseInstanceOf(IllegalStateException.class);
  }
}
