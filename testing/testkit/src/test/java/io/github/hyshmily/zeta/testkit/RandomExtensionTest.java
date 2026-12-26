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

import io.github.hyshmily.zeta.testkit.hygiene.RandomExtension;
import io.github.hyshmily.zeta.testkit.junit.WithSeededRandom;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.ArrayList;
import java.util.List;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;
import org.junit.platform.engine.discovery.DiscoverySelectors;
import org.junit.platform.testkit.engine.EngineTestKit;

/** Verifies deterministic seed reproduction in {@link RandomExtension}. */
@ZetaContractTest
class RandomExtensionTest {

  private static final List<Long> FIRST_RUN = new ArrayList<>();
  private static final List<Long> SECOND_RUN = new ArrayList<>();
  private static boolean secondPass;

  @Test
  void reproducesIdenticalSequenceForConfiguredSeed() {
    String previous = System.getProperty(RandomExtension.SEED_KEY);
    FIRST_RUN.clear();
    SECOND_RUN.clear();
    try {
      System.setProperty(RandomExtension.SEED_KEY, "424242");
      secondPass = false;
      EngineTestKit.engine("junit-jupiter")
        .selectors(DiscoverySelectors.selectClass(SeededFixture.class))
        .execute()
        .testEvents()
        .assertStatistics(stats -> stats.succeeded(1).failed(0));

      secondPass = true;
      EngineTestKit.engine("junit-jupiter")
        .selectors(DiscoverySelectors.selectClass(SeededFixture.class))
        .execute()
        .testEvents()
        .assertStatistics(stats -> stats.succeeded(1).failed(0));

      assertThat(FIRST_RUN).hasSize(5).isEqualTo(SECOND_RUN);
    } finally {
      if (previous == null) {
        System.clearProperty(RandomExtension.SEED_KEY);
      } else {
        System.setProperty(RandomExtension.SEED_KEY, previous);
      }
    }
  }

  @WithSeededRandom
  static class SeededFixture {

    @Test
    void capture(RandomGenerator random) {
      List<Long> target = secondPass ? SECOND_RUN : FIRST_RUN;
      for (int i = 0; i < 5; i++) {
        target.add(random.nextLong());
      }
    }
  }
}
