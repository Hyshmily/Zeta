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
      assertThat(InvalidatePolicy.bothImmediate()).isEqualTo(InvalidatePolicy.immediate(InvalidatePolicy.Scope.BOTH));
      assertThat(InvalidatePolicy.bothImmediate().immediate()).isTrue();
      assertThat(InvalidatePolicy.defaults().withImmediate(true)).isSameAs(InvalidatePolicy.bothImmediate());
      assertThatCode(() -> InvalidatePolicy.defaults().sync()).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("with* copy setters return a new policy and never mutate the receiver")
    void copySettersReturnNewInstances() {
      InvalidatePolicy base = InvalidatePolicy.defaults();
      InvalidatePolicy localImmediate = base.withScope(InvalidatePolicy.Scope.LOCAL).withImmediate(true);

      assertThat(localImmediate.scope()).isEqualTo(InvalidatePolicy.Scope.LOCAL);
      assertThat(localImmediate.immediate()).isTrue();
      assertThat(base.scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
      assertThat(base.immediate()).isFalse();
      assertThatThrownBy(() -> base.withScope(null)).isInstanceOf(NullPointerException.class);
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
    @DisplayName("-1 disables soft; every negative hard TTL and every soft TTL below -1 is rejected")
    void negativeHardAndInvalidSoftDeclarationsAreRejected() {
      assertThatCode(() -> PutPolicy.create(0L, -1L, false)).doesNotThrowAnyException();
      assertThatThrownBy(() -> PutPolicy.create(-1L, 0L, false)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> PutPolicy.create(-2L, 0L, false)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> PutPolicy.create(0L, -2L, false)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("with* copy setters replace one knob, keep the rest and still validate the TTL")
    void copySettersKeepOtherKnobs() {
      PutPolicy policy = PutPolicy.defaults().withHardTtl(60_000).withSoftTtl(5_000).withSync(true);

      assertThat(policy.hardTtlMs().getAsLong()).isEqualTo(60_000L);
      assertThat(policy.softTtlMs().getAsLong()).isEqualTo(5_000L);
      assertThat(policy.sync()).isTrue();
      assertThat(PutPolicy.defaults().sync()).isFalse();
      assertThat(PutPolicy.defaults().hardTtlMs().getAsLong()).isZero();
      assertThatThrownBy(() -> PutPolicy.defaults().withHardTtl(-2L)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("the named factories declare a permanent or a paired lifetime without a sentinel at the call site")
    void namedFactories() {
      PutPolicy permanent = PutPolicy.permanentHardTtl();
      assertThat(permanent.hardTtlMs().getAsLong()).isEqualTo(Long.MAX_VALUE);

      PutPolicy paired = PutPolicy.synced(java.time.Duration.ofSeconds(30), null);
      assertThat(paired.hardTtlMs().getAsLong()).isEqualTo(30_000L);
      assertThat(paired.softTtlMs().getAsLong()).as("null disables the soft window").isEqualTo(-1L);
      assertThat(paired.sync()).isTrue();

      PutPolicy syncedSingle = PutPolicy.synced(java.time.Duration.ofSeconds(15));
      assertThat(syncedSingle.hardTtlMs().getAsLong()).isEqualTo(15_000L);
      assertThat(syncedSingle.softTtlMs().getAsLong()).isZero();
      assertThat(syncedSingle.sync()).isTrue();

      assertThat(PutPolicy.ofTtl(java.time.Duration.ofSeconds(5)).hardTtlMs().getAsLong()).isEqualTo(5_000L);
      assertThatThrownBy(() -> PutPolicy.ofTtl(null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> PutPolicy.synced(null)).isInstanceOf(NullPointerException.class);
    }
  }

  @Nested
  @DisplayName("GetPolicy")
  class Get {

    @Test
    @DisplayName("-1 disables soft and is rejected on hard")
    void minusOneDisablesSoftAndIsRejectedOnHard() {
      assertThat(GetPolicy.create(0L, -1L, true, StalePolicy.SOFT_REFRESH).softTtlMs().getAsLong()).isEqualTo(-1L);
      assertThatThrownBy(() -> GetPolicy.create(-1L, 0L, true, StalePolicy.SOFT_REFRESH))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("out of range");
      assertThatThrownBy(() -> GetPolicy.create(0L, -2L, true, StalePolicy.SOFT_REFRESH))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("out of range");
    }

    @Test
    @DisplayName("a negative hard TTL override is rejected at construction")
    void otherNegativeTtlsAreRejected() {
      assertThatThrownBy(() -> GetPolicy.create(-5L, 0L, true, StalePolicy.SOFT_REFRESH))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("out of range");
    }

    @Test
    @DisplayName("a null stalePolicy is rejected by the canonical constructor and withStalePolicy")
    void nullStalePolicyIsRejected() {
      assertThatThrownBy(() -> new GetPolicy(null, null, null, true, false))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("stalePolicy must not be null");
      assertThatThrownBy(() -> GetPolicy.defaults().withStalePolicy(null)).isInstanceOf(NullPointerException.class);
      assertThat(GetPolicy.create(0L, 0L, true, null).stalePolicy()).isEqualTo(StalePolicy.SOFT_REFRESH);
    }

    @Test
    @DisplayName("zero means 'use the configured default', not an error")
    void zeroIsAccepted() {
      assertThatCode(() -> GetPolicy.create(0L, 0L, true, StalePolicy.SOFT_REFRESH)).doesNotThrowAnyException();
      assertThat(GetPolicy.create(0L, 0L, true, StalePolicy.SOFT_REFRESH)).isSameAs(GetPolicy.defaults());
      assertThat(GetPolicy.create(0L, 0L, true, StalePolicy.SOFT_REFRESH).hardTtlMs().getAsLong()).isZero();
    }

    @Test
    @DisplayName("copy setters return a new policy and validate the replaced TTL")
    void copySettersAreImmutable() {
      GetPolicy base = GetPolicy.defaults().withHardTtl(30_000).withSoftTtl(-1L).withReport(false);

      assertThat(base.hardTtlMs().getAsLong()).isEqualTo(30_000L);
      assertThat(base.softTtlMs().getAsLong()).isEqualTo(-1L);
      assertThat(base.report()).isFalse();
      assertThat(GetPolicy.defaults().hardTtlMs().getAsLong()).isZero();
      assertThat(GetPolicy.defaults().report()).isTrue();
      assertThat(
        GetPolicy.defaults()
          .withHardTtl(() -> 7L)
          .hardTtlMs()
          .getAsLong()
      ).isEqualTo(7L);
      assertThatThrownBy(() -> GetPolicy.defaults().withHardTtl(-3L)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("the named factories build one policy instead of two chained copies")
    void namedFactories() {
      GetPolicy permanent = GetPolicy.permanentHardTtl();
      assertThat(permanent.hardTtlMs().getAsLong()).isEqualTo(Long.MAX_VALUE);

      GetPolicy paired = GetPolicy.ofTtl(java.time.Duration.ofSeconds(30), null);
      assertThat(paired.hardTtlMs().getAsLong()).isEqualTo(30_000L);
      assertThat(paired.softTtlMs().getAsLong()).as("null disables the soft window").isEqualTo(-1L);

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
