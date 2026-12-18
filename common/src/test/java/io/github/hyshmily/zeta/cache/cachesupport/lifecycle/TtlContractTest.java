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
package io.github.hyshmily.zeta.cache.cachesupport.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Contracts for {@link TtlContract} factories and query predicates. */
class TtlContractTest {

  @Test
  @DisplayName("of(Duration) and of(Duration, null) disable the soft window")
  void ofHardOnlyDisablesSoftTtl() {
    TtlContract single = TtlContract.of(Duration.ofMinutes(5));
    TtlContract twoArgNull = TtlContract.of(Duration.ofMinutes(5), null);

    assertThat(single.hardTtlMs()).isEqualTo(300_000L);
    assertThat(single.softTtlMs()).isZero();
    assertThat(single.hasSoftTtl()).isFalse();
    assertThat(single.isPermanent()).isFalse();
    assertThat(twoArgNull).isEqualTo(single);
  }

  @Test
  @DisplayName("of(Duration, Duration) retains both hard and soft lifetimes")
  void ofHardAndSoftSetsBoth() {
    TtlContract contract = TtlContract.of(Duration.ofMinutes(5), Duration.ofSeconds(30));

    assertThat(contract.hardTtlMs()).isEqualTo(300_000L);
    assertThat(contract.softTtlMs()).isEqualTo(30_000L);
    assertThat(contract.hasSoftTtl()).isTrue();
    assertThat(contract.isPermanent()).isFalse();
  }

  @Test
  @DisplayName("permanent() and permanent(Duration) set Long.MAX_VALUE hard TTL and optional soft window")
  void permanentContractsPreserveOptionalSoftWindow() {
    TtlContract permanent = TtlContract.permanent();
    TtlContract permanentNoSoft = TtlContract.permanent(null);
    TtlContract permanentWithSoft = TtlContract.permanent(Duration.ofSeconds(30));

    assertThat(permanent.hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(permanent.softTtlMs()).isZero();
    assertThat(permanent.isPermanent()).isTrue();
    assertThat(permanent.hasSoftTtl()).isFalse();
    assertThat(permanentNoSoft).isEqualTo(permanent);

    assertThat(permanentWithSoft.hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(permanentWithSoft.softTtlMs()).isEqualTo(30_000L);
    assertThat(permanentWithSoft.isPermanent()).isTrue();
    assertThat(permanentWithSoft.hasSoftTtl()).isTrue();
  }

  @Test
  @DisplayName("the compact constructor rejects unresolved or unencodable lifetimes")
  void compactConstructorRejectsUnresolvedLifetimes() {
    assertThatThrownBy(() -> new TtlContract(0L, 0L)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TtlContract(1_000L, -1L)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new TtlContract(3_000_000_000_000L, 0L)).isInstanceOf(IllegalArgumentException.class);
    assertThat(new TtlContract(Long.MAX_VALUE, 0L)).isEqualTo(TtlContract.permanent());
  }

  @Test
  @DisplayName("null or sub-millisecond/unrepresentable durations are rejected eagerly")
  void invalidDurationsAreRejected() {
    assertThatThrownBy(() -> TtlContract.of(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> TtlContract.of(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> TtlContract.of(Duration.ofNanos(500))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> TtlContract.of(Duration.ofSeconds(-1))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> TtlContract.of(Duration.ofSeconds(10), Duration.ZERO)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> TtlContract.permanent(Duration.ofNanos(500))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> TtlContract.of(ChronoUnit.FOREVER.getDuration())).isInstanceOf(
      IllegalArgumentException.class
    );
  }
}
