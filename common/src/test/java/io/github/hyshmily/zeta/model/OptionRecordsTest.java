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

import io.github.hyshmily.zeta.cache.cachesupport.policy.*;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * The closed option records reject a state that cannot describe a real cache
 * operation <em>at construction</em>, rather than several frames deeper where the
 * failure is an NPE or a silently ignored flag.
 */
@DisplayName("Option record validation")
class OptionRecordsTest {

  @Nested
  @DisplayName("InvalidatePolicy")
  class Invalidate {

    @Test
    @DisplayName("a null scope fails at construction, not at first use")
    void nullScopeIsRejectedAtConstruction() {
      assertThatThrownBy(() -> new InvalidatePolicy(null, false))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("scope must not be null");
    }

    @Test
    @DisplayName("every factory keeps a non-null scope")
    void factoriesKeepScope() {
      assertThat(InvalidatePolicy.defaults().scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
      assertThat(InvalidatePolicy.localOnly().scope()).isEqualTo(InvalidatePolicy.Scope.LOCAL);
      assertThat(InvalidatePolicy.immediate(true).scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
      assertThatCode(() -> InvalidatePolicy.defaults().sync()).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("copy setters return a new policy and never mutate the receiver")
    void copySettersReturnNewInstances() {
      InvalidatePolicy base = InvalidatePolicy.defaults();
      InvalidatePolicy localImmediate = base.setScope(InvalidatePolicy.Scope.LOCAL).setImmediate(true);

      assertThat(localImmediate.scope()).isEqualTo(InvalidatePolicy.Scope.LOCAL);
      assertThat(localImmediate.immediate()).isTrue();
      assertThat(base.scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
      assertThat(base.immediate()).isFalse();
      assertThatThrownBy(() -> base.setScope(null)).isInstanceOf(NullPointerException.class);
    }
  }

  @Nested
  @DisplayName("PutPolicy")
  class Put {

    @Test
    @DisplayName("a permanent entry is allowed with or without sync: peers drop it, not expire it")
    void permanentEntryIsAllowedRegardlessOfSync() {
      assertThatCode(() -> PutPolicy.create(Long.MAX_VALUE, 0L, false)).doesNotThrowAnyException();
      assertThatCode(() -> PutPolicy.create(Long.MAX_VALUE, 0L, true)).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("-1 inherits on hard and disables on soft; every other negative is rejected")
    void onlyMinusOneIsALegalNegativeDeclaration() {
      assertThatCode(() -> PutPolicy.create(-1L, 0L, false)).doesNotThrowAnyException();
      assertThatCode(() -> PutPolicy.create(0L, -1L, false)).doesNotThrowAnyException();
      assertThatThrownBy(() -> PutPolicy.create(-2L, 0L, false)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> PutPolicy.create(0L, -2L, false)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("copy setters replace one knob, keep the rest and still validate the TTL")
    void copySettersKeepOtherKnobs() {
      PutPolicy policy = PutPolicy.defaults().setHardTtl(60_000).setSoftTtl(5_000).setSync(true);

      assertThat(policy.hardTtlMs().getAsLong()).isEqualTo(60_000L);
      assertThat(policy.softTtlMs().getAsLong()).isEqualTo(5_000L);
      assertThat(policy.sync()).isTrue();
      assertThat(PutPolicy.defaults().sync()).isFalse();
      assertThat(PutPolicy.defaults().hardTtlMs().getAsLong()).isZero();
      assertThatThrownBy(() -> PutPolicy.defaults().setHardTtl(-2L)).isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Nested
  @DisplayName("GetPolicy")
  class Get {

    @Test
    @DisplayName("-1 means the configured default on hard and disabled on soft")
    void minusOneIsTheDeclaredDefault() {
      assertThatCode(() -> GetPolicy.create(-1L, 0L, true, StalePolicy.SOFT_REFRESH)).doesNotThrowAnyException();
      assertThat(GetPolicy.create(-1L, 0L, true, StalePolicy.SOFT_REFRESH).hardTtlMs().getAsLong()).isZero();
      assertThat(GetPolicy.create(0L, -1L, true, StalePolicy.SOFT_REFRESH).softTtlMs().getAsLong()).isEqualTo(-1L);
    }

    @Test
    @DisplayName("a negative TTL override other than -1 is rejected at construction")
    void otherNegativeTtlsAreRejected() {
      assertThatThrownBy(() -> GetPolicy.create(-5L, 0L, true, StalePolicy.SOFT_REFRESH))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("out of range");
    }

    @Test
    @DisplayName("zero means 'use the configured default', not an error")
    void zeroIsAccepted() {
      assertThatCode(() -> GetPolicy.create(0L, 0L, true, StalePolicy.SOFT_REFRESH)).doesNotThrowAnyException();
      assertThat(GetPolicy.create(0L, 0L, true, StalePolicy.SOFT_REFRESH).hardTtlMs().getAsLong()).isZero();
    }

    @Test
    @DisplayName("copy setters return a new policy and validate the replaced TTL")
    void copySettersAreImmutable() {
      GetPolicy base = GetPolicy.defaults().setHardTtl(30_000).setSoftTtl(-1L).setReport(false);

      assertThat(base.hardTtlMs().getAsLong()).isEqualTo(30_000L);
      assertThat(base.softTtlMs().getAsLong()).isEqualTo(-1L);
      assertThat(base.report()).isFalse();
      assertThat(GetPolicy.defaults().hardTtlMs().getAsLong()).isZero();
      assertThat(GetPolicy.defaults().report()).isTrue();
      assertThat(GetPolicy.defaults().setHardTtl(() -> 7L).hardTtlMs().getAsLong()).isEqualTo(7L);
      assertThatThrownBy(() -> GetPolicy.defaults().setHardTtl(-3L)).isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Nested
  @DisplayName("EntryDraft")
  class Draft {

    @Test
    @DisplayName("an unresolved or negative duration is rejected before it reaches L1")
    void negativeOrUnresolvedDurationIsRejected() {
      assertThatThrownBy(() -> EntryDraft.blank(null).value("v").version(1L).ttl(-1L, 0L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be resolved");
      assertThatThrownBy(() -> EntryDraft.blank(null).value("v").version(1L).ttl(0L, -1L)).isInstanceOf(
        IllegalArgumentException.class
      );
    }

    @Test
    @DisplayName("a soft TTL beyond the hard one is inert, not rejected")
    void softBeyondHardIsAccepted() {
      // Caffeine expires on the earlier of the two, so the soft window simply
      // never opens. Rejecting it would forbid the single-field updates
      // (hardTtl/softTtl) that extend one side of a live entry.
      assertThatCode(() ->
        EntryDraft.blank(null).value("v").version(1L).ttl(5_000L, 30_000L)
      ).doesNotThrowAnyException();
    }
  }
}
