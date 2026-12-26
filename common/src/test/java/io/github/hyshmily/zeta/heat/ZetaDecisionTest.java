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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

/** Tests for {@link ZetaDecision}: factories, versioned shape, and null guards. */
@ZetaUnitTest
class ZetaDecisionTest {

  @Test
  void hot_shouldCreateHotDecision() {
    ZetaDecision decision = ZetaDecision.hot("key1");
    assertThat(decision.kind()).isEqualTo(DecisionKind.HOT);
    assertThat(decision.cacheKey()).isEqualTo("key1");
    assertThat(decision.decisionVersion()).isZero();
  }

  @Test
  void hot_shouldCarryVersion() {
    assertThat(ZetaDecision.hot("key1", 42L).decisionVersion()).isEqualTo(42L);
  }

  @Test
  void cool_shouldCreateCoolDecision() {
    ZetaDecision decision = ZetaDecision.cool("key1");
    assertThat(decision.kind()).isEqualTo(DecisionKind.COOL);
    assertThat(decision.decisionVersion()).isZero();
  }

  @Test
  void cool_shouldCarryVersion() {
    assertThat(ZetaDecision.cool("key1", 7L).decisionVersion()).isEqualTo(7L);
  }

  @Test
  void hot_shouldRejectNullKey() {
    assertThatThrownBy(() -> ZetaDecision.hot(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void cool_shouldRejectNullKey() {
    assertThatThrownBy(() -> ZetaDecision.cool(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void hot_shouldAcceptEmptyKey() {
    ZetaDecision decision = ZetaDecision.hot("");
    assertThat(decision.kind()).isEqualTo(DecisionKind.HOT);
    assertThat(decision.cacheKey()).isEmpty();
  }

  @Test
  void decisionWithNullCacheKey_shouldBeRejected() {
    assertThatThrownBy(() -> new ZetaDecision(DecisionKind.HOT, null, 1L)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void decisionWithNullKind_shouldBeRejected() {
    assertThatThrownBy(() -> new ZetaDecision(null, "key", 1L)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void toString_shouldNameKindAndKey() {
    assertThat(ZetaDecision.hot("testKey").toString()).contains("HOT").contains("testKey");
    assertThat(ZetaDecision.cool("testKey").toString()).contains("COOL").contains("testKey");
  }

  @Test
  void veryLongKey_shouldBeAccepted() {
    String longKey = "k".repeat(10_000);
    assertThat(ZetaDecision.hot(longKey).cacheKey()).isEqualTo(longKey);
  }

  @Test
  void specialCharactersInKey_shouldBeAccepted() {
    String specials = "key:\n\t\r\u0000\u00E9\u4E2D\u6587";
    assertThat(ZetaDecision.hot(specials).cacheKey()).isEqualTo(specials);
  }

  @Test
  void equalsAndHashCode_shouldWorkForRecords() {
    ZetaDecision a = ZetaDecision.hot("k");
    ZetaDecision b = ZetaDecision.hot("k");
    ZetaDecision c = ZetaDecision.cool("k");
    assertThat(a).isEqualTo(b);
    assertThat(a).hasSameHashCodeAs(b);
    assertThat(a).isNotEqualTo(c);
  }
}
