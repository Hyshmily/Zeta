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

import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.HeatListener.CoolEvent;
import io.github.hyshmily.zeta.heat.HeatListener.HotEvent;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

/** Pins the event projections and prefix helpers on {@link HeatListener}. */
@ZetaUnitTest
class HotKeyListenerTest {

  private static final DecisionStamp HOT_STAMP = DecisionStamp.hot(9L, "worker-1", 3L);
  private static final HeatLease LEASE = new HeatLease("users:42", HOT_STAMP, 100L);

  @Test
  void hotEvent_delegatesKeyStampAndPrefixHelpers() {
    HotEvent event = new HotEvent(LEASE, true, false);

    assertThat(event.key()).isEqualTo("users:42");
    assertThat(event.stamp()).isEqualTo(HOT_STAMP);
    assertThat(event.inPrefix("users:")).isTrue();
    assertThat(event.inPrefix("orders:")).isFalse();
    assertThat(event.stripPrefix("users:")).isEqualTo("42");
    assertThat(event.stripPrefix("orders:")).isNull();
    assertThatThrownBy(() -> event.stripPrefix(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> event.stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void coolEvent_delegatesKeyStampAndPrefixHelpers() {
    CoolEvent event = new CoolEvent(LEASE, HeatLease.EndReason.COOL, true);

    assertThat(event.key()).isEqualTo("users:42");
    assertThat(event.stamp()).isEqualTo(HOT_STAMP);
    assertThat(event.reason()).isEqualTo(HeatLease.EndReason.COOL);
    assertThat(event.fromSnapshot()).isTrue();
    assertThat(event.inPrefix("users:")).isTrue();
    assertThat(event.inPrefix("orders:")).isFalse();
    assertThat(event.stripPrefix("users:")).isEqualTo("42");
    assertThat(event.stripPrefix("orders:")).isNull();
    assertThatThrownBy(() -> event.stripPrefix(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> event.stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }
}
