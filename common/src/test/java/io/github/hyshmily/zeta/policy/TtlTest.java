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
package io.github.hyshmily.zeta.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Contracts for {@link Ttl} factories and query predicates, and {@link TtlDeclaration} resolution. */
@ZetaUnitTest
class TtlTest {

  @Test
  @DisplayName("of(Duration) and of(Duration, null) disable the soft window")
  void ofHardOnlyDisablesSoftTtl() {
    Ttl single = Ttl.of(Duration.ofMinutes(5));
    Ttl twoArgNull = Ttl.of(Duration.ofMinutes(5), null);

    assertThat(single.hardTtlMs()).isEqualTo(300_000L);
    assertThat(single.softTtlMs()).isZero();
    assertThat(single.hasSoftTtl()).isFalse();
    assertThat(single.isPermanent()).isFalse();
    assertThat(twoArgNull).isEqualTo(single);
  }

  @Test
  @DisplayName("of(Duration, Duration) retains both hard and soft lifetimes")
  void ofHardAndSoftSetsBoth() {
    Ttl contract = Ttl.of(Duration.ofMinutes(5), Duration.ofSeconds(30));

    assertThat(contract.hardTtlMs()).isEqualTo(300_000L);
    assertThat(contract.softTtlMs()).isEqualTo(30_000L);
    assertThat(contract.hasSoftTtl()).isTrue();
    assertThat(contract.isPermanent()).isFalse();
  }

  @Test
  @DisplayName("permanent() and permanent(Duration) set Long.MAX_VALUE hard TTL and optional soft window")
  void permanentContractsPreserveOptionalSoftWindow() {
    Ttl permanent = Ttl.permanent();
    Ttl permanentNoSoft = Ttl.permanent(null);
    Ttl permanentWithSoft = Ttl.permanent(Duration.ofSeconds(30));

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
  @DisplayName("fromMillis rejects unresolved or unencodable lifetimes")
  void fromMillisRejectsUnresolvedLifetimes() {
    assertThatThrownBy(() -> Ttl.fromMillis(0L, 0L)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Ttl.fromMillis(1_000L, -1L)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Ttl.fromMillis(3_000_000_000_000L, 0L)).isInstanceOf(IllegalArgumentException.class);
    assertThat(Ttl.fromMillis(Long.MAX_VALUE, 0L)).isEqualTo(Ttl.permanent());
  }

  @Test
  @DisplayName("null or sub-millisecond/unrepresentable durations are rejected eagerly")
  void invalidDurationsAreRejected() {
    assertThatThrownBy(() -> Ttl.of(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> Ttl.of(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Ttl.of(Duration.ofNanos(500))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Ttl.of(Duration.ofSeconds(-1))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Ttl.of(Duration.ofSeconds(10), Duration.ZERO)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> Ttl.permanent(Duration.ofNanos(500))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> Ttl.of(ChronoUnit.FOREVER.getDuration())).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @DisplayName("a declaration resolves inheriting sides against the pattern baseline")
  void declarationResolvesInheritingSides() {
    Ttl fallback = Ttl.of(Duration.ofSeconds(30), Duration.ofSeconds(5));

    TtlDeclaration inheritsSoft = new TtlDeclaration(60_000L, 0L);
    assertThat(inheritsSoft.resolve(fallback)).isEqualTo(Ttl.of(Duration.ofSeconds(60), Duration.ofSeconds(5)));

    TtlDeclaration disablesSoft = new TtlDeclaration(0L, -1L);
    assertThat(disablesSoft.isSoftDisabled()).isTrue();
    assertThat(disablesSoft.resolve(fallback)).isEqualTo(Ttl.of(Duration.ofSeconds(30), null));
    assertThat(TtlDeclaration.ofDeclared(0L, 0L)).isNull();
  }
}
