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
package io.github.hyshmily.zeta.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.StalePolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * The closed option records reject a state that cannot describe a real cache operation <em>at
 * construction</em>, rather than several frames deeper where the failure is an NPE or a silently
 * ignored flag.
 */
@DisplayName("Option record validation")
@ZetaUnitTest
class OptionRecordsTest {

  @Nested
  @DisplayName("InvalidatePolicy")
  class Invalidate {

    @Test
    @DisplayName("a null scope fails at construction, not at first use")
    void nullScopeIsRejectedAtConstruction() {
      assertThatThrownBy(() -> InvalidatePolicy.immediate(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("scope must not be null");
    }

    @Test
    @DisplayName("every factory keeps a non-null scope")
    void factoriesKeepScope() {
      assertThat(InvalidatePolicy.defaults().scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
      assertThat(InvalidatePolicy.localOnly().scope()).isEqualTo(InvalidatePolicy.Scope.LOCAL);
      assertThat(InvalidatePolicy.remoteOnly().scope()).isEqualTo(InvalidatePolicy.Scope.REMOTE);
      assertThat(InvalidatePolicy.immediate()).isEqualTo(InvalidatePolicy.immediate(InvalidatePolicy.Scope.BOTH));
      assertThat(InvalidatePolicy.immediate().isImmediate()).isTrue();
      assertThat(InvalidatePolicy.defaults().withImmediate(true)).isSameAs(InvalidatePolicy.immediate());
      assertThatCode(() -> InvalidatePolicy.defaults().isSync()).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("with* copy setters return a new policy and never mutate the receiver")
    void copySettersReturnNewInstances() {
      InvalidatePolicy base = InvalidatePolicy.defaults();
      InvalidatePolicy localImmediate = base.withScope(InvalidatePolicy.Scope.LOCAL).withImmediate(true);

      assertThat(localImmediate.scope()).isEqualTo(InvalidatePolicy.Scope.LOCAL);
      assertThat(localImmediate.isImmediate()).isTrue();
      assertThat(base.scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
      assertThat(base.isImmediate()).isFalse();
      assertThatThrownBy(() -> base.withScope(null)).isInstanceOf(NullPointerException.class);
    }
  }

  @Nested
  @DisplayName("PutPolicy")
  class Put {

    @Test
    @DisplayName("a permanent entry is allowed with or without sync: peers drop it, not expire it")
    void permanentEntryIsAllowedRegardlessOfSync() {
      assertThatCode(() -> PutPolicy.fromDeclared(Long.MAX_VALUE, 0L, false, false)).doesNotThrowAnyException();
      assertThatCode(() -> PutPolicy.fromDeclared(Long.MAX_VALUE, 0L, true, false)).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("-1 disables soft; every negative hard TTL and every soft TTL below -1 is rejected")
    void negativeHardAndInvalidSoftDeclarationsAreRejected() {
      assertThatCode(() -> PutPolicy.fromDeclared(0L, -1L, false, false)).doesNotThrowAnyException();
      assertThatThrownBy(() -> PutPolicy.fromDeclared(-1L, 0L, false, false)).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> PutPolicy.fromDeclared(-2L, 0L, false, false)).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> PutPolicy.fromDeclared(0L, -2L, false, false)).isInstanceOf(
        IllegalArgumentException.class
      );
    }

    @Test
    @DisplayName("with* copy setters replace one knob, keep the rest and still validate the TTL")
    void copySettersKeepOtherKnobs() {
      PutPolicy policy = PutPolicy.defaults()
        .withHardTtl(Duration.ofSeconds(60))
        .withSoftTtl(Duration.ofSeconds(5))
        .withSync(false);

      assertThat(policy.hardTtlMs()).isEqualTo(60_000L);
      assertThat(policy.softTtlMs()).isEqualTo(5_000L);
      assertThat(policy.isSync()).isFalse();
      assertThat(PutPolicy.defaults().isSync()).isTrue();
      assertThat(PutPolicy.defaults().hardTtlMs()).isZero();
      assertThat(policy.withImmediate(true).isImmediate()).isTrue();
      assertThatThrownBy(() -> PutPolicy.defaults().withHardTtl(Duration.ofMillis(-2L))).isInstanceOf(
        IllegalArgumentException.class
      );
    }

    @Test
    @DisplayName("the named factories declare a permanent or a paired lifetime without a sentinel at the call site")
    void namedFactories() {
      PutPolicy permanent = PutPolicy.permanent();
      assertThat(permanent.hardTtlMs()).isEqualTo(Long.MAX_VALUE);
      assertThat(permanent.softTtlMs()).isEqualTo(-1L);

      PutPolicy paired = PutPolicy.permanent(Duration.ofSeconds(30));
      assertThat(paired.hardTtlMs()).isEqualTo(Long.MAX_VALUE);
      assertThat(paired.softTtlMs()).as("the explicit soft window").isEqualTo(30_000L);

      PutPolicy ofTtl = PutPolicy.of(Ttl.of(Duration.ofSeconds(30), null));
      assertThat(ofTtl.hardTtlMs()).isEqualTo(30_000L);
      assertThat(ofTtl.softTtlMs()).as("null disables the soft window").isEqualTo(-1L);
      assertThat(ofTtl.isSync()).isTrue();

      PutPolicy hardOnly = PutPolicy.hardTtl(Duration.ofSeconds(15));
      assertThat(hardOnly.hardTtlMs()).isEqualTo(15_000L);
      assertThat(hardOnly.softTtlMs()).as("hardTtl inherits the pattern soft window").isZero();
      assertThat(hardOnly.isSync()).isTrue();
      assertThat(hardOnly.disableSoftTtl().softTtlMs()).isEqualTo(-1L);

      assertThat(PutPolicy.hardTtl(Duration.ofSeconds(5)).hardTtlMs()).isEqualTo(5_000L);
      assertThatThrownBy(() -> PutPolicy.hardTtl(null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> PutPolicy.permanent(Duration.ofNanos(500L))).isInstanceOf(
        IllegalArgumentException.class
      );
    }
  }

  @Nested
  @DisplayName("GetPolicy")
  class Get {

    @Test
    @DisplayName("a null stalePolicy is rejected by the canonical constructor and withStalePolicy")
    void nullStalePolicyIsRejected() {
      assertThatThrownBy(() -> GetPolicy.defaults().withStalePolicy(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("stalePolicy must not be null");
    }

    @Test
    @DisplayName("copy setters return a new policy and leave the receiver unchanged")
    void copySettersAreImmutable() {
      GetPolicy base = GetPolicy.defaults().withReport(false).callerRuns();

      assertThat(base.report()).isFalse();
      assertThat(base.callerRunsLoader()).isTrue();
      assertThat(GetPolicy.defaults().report()).isTrue();
      assertThat(GetPolicy.defaults().callerRunsLoader()).isFalse();
      assertThat(GetPolicy.defaults().withCallerRunsLoader(false).callerRunsLoader()).isFalse();
    }

    @Test
    @DisplayName("the named factories build one policy instead of two chained copies")
    void namedFactories() {
      GetPolicy strict = GetPolicy.defaults().revalidate().noReport();
      assertThat(strict.stalePolicy()).isEqualTo(StalePolicy.REVALIDATE);
      assertThat(GetPolicy.defaults().returnStale().stalePolicy()).isEqualTo(StalePolicy.RETURN);
      assertThat(GetPolicy.defaults().callerRuns().callerRunsLoader())
        .as("callerRuns is the named form of the loader-thread requirement")
        .isTrue();
      assertThat(strict.report()).isFalse();
      assertThat(GetPolicy.defaults().stalePolicy()).isEqualTo(StalePolicy.SOFT_REFRESH);
      assertThat(GetPolicy.defaults().report()).isTrue();
    }
  }
}
