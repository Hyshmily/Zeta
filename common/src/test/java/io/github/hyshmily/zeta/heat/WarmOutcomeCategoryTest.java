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
package io.github.hyshmily.zeta.heat;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The outcome vocabulary's two classifications: overlapping predicates and one exclusive category. */
@ZetaUnitTest
class WarmOutcomeCategoryTest {

  @Test
  @DisplayName("every outcome carries exactly one category, and every category is reachable")
  void categoriesPartitionTheVocabulary() {
    Set<WarmOutcome.Category> seen = new HashSet<>();
    for (WarmOutcome outcome : WarmOutcome.values()) {
      assertThat(outcome.category()).as("%s has a category", outcome).isNotNull();
      seen.add(outcome.category());
    }
    assertThat(seen).containsExactlyInAnyOrder(WarmOutcome.Category.values());
  }

  @Test
  @DisplayName("isResident is true only for the two outcomes that leave a servable entry")
  void residentOutcomes() {
    assertThat(WarmOutcome.STORED.isResident()).isTrue();
    assertThat(WarmOutcome.ALREADY_RESIDENT.isResident()).isTrue();
    assertThat(WarmOutcome.SUPERSEDED.isResident()).isFalse();
    assertThat(WarmOutcome.DECLINED.isResident()).isFalse();
  }

  @Test
  @DisplayName("isRefusedByPolicy is exactly the REFUSED category")
  void refusedByPolicy() {
    assertThat(WarmOutcome.DISABLED.isRefusedByPolicy()).isTrue();
    assertThat(WarmOutcome.NO_LOADER.isRefusedByPolicy()).isTrue();
    assertThat(WarmOutcome.TRIGGER_REJECTED.isRefusedByPolicy()).isTrue();
    assertThat(WarmOutcome.SATURATED.isRefusedByPolicy()).isFalse();
  }

  @Test
  @DisplayName("a timeout is both suppressed and a failure, and the category keeps them apart")
  void timeoutOverlapsOnPurpose() {
    assertThat(WarmOutcome.TIMEOUT.isSuppressed()).isTrue();
    assertThat(WarmOutcome.TIMEOUT.isFailure()).isTrue();
    assertThat(WarmOutcome.TIMEOUT.category()).isEqualTo(WarmOutcome.Category.NOT_STORED);

    assertThat(WarmOutcome.SATURATED.isSuppressed()).isTrue();
    assertThat(WarmOutcome.SATURATED.isFailure()).isFalse();
    assertThat(WarmOutcome.FAILED.isFailure()).isTrue();
    assertThat(WarmOutcome.FAILED.isSuppressed()).isFalse();
  }
}
