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

import io.github.hyshmily.zeta.testkit.hygiene.ScopedThreadLeakExtension;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.testkit.engine.EngineTestKit;

/** Verifies LIFO resource closure and executor termination in {@link ScopedThreadLeakExtension}. */
@ZetaUnitTest
class ScopedThreadLeakExtensionTest {

  private static final List<String> CLOSED = new ArrayList<>();
  private static ExecutorService trackedExecutor;

  @Test
  void closesRegisteredResourcesInLifoOrderAndTerminatesExecutors() {
    CLOSED.clear();
    EngineTestKit.engine("junit-jupiter")
      .selectors(DiscoverySelectors.selectClass(CleanupFixture.class))
      .execute()
      .testEvents()
      .assertStatistics(stats -> stats.succeeded(1).failed(0));

    assertThat(CLOSED).containsExactly("second", "first");
    assertThat(trackedExecutor.isTerminated()).isTrue();
  }

  @ExtendWith({ ScopedThreadLeakExtension.class, RegistrationExtension.class })
  static class CleanupFixture {

    @Test
    void runs() {
      assertThat(trackedExecutor.isShutdown()).isFalse();
    }
  }

  static class RegistrationExtension implements BeforeEachCallback {

    @Override
    public void beforeEach(ExtensionContext context) {
      trackedExecutor = Executors.newSingleThreadExecutor();
      ScopedThreadLeakExtension.register(context, trackedExecutor);
      ScopedThreadLeakExtension.register(context, () -> CLOSED.add("first"));
      ScopedThreadLeakExtension.register(context, () -> CLOSED.add("second"));
    }
  }
}
