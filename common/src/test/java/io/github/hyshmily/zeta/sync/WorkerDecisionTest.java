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
package io.github.hyshmily.zeta.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

/**
 * The decision model: the lease kind predicates and the flat key's prefix helpers. Wire encoding
 * and decoding are covered by {@code WireCodecTest}.
 */
@ZetaUnitTest
class WorkerDecisionTest {

  /** The kind is read from the stamp, so the HOT/COOL predicates cannot disagree with it. */
  @Test
  void theKindAndPredicatesAreReadFromTheStamp() {
    WorkerDecision hot = decision(DecisionKind.HOT);
    WorkerDecision cool = decision(DecisionKind.COOL);

    assertThat(hot.kind()).isEqualTo(DecisionKind.HOT);
    assertThat(hot.isHot()).isTrue();
    assertThat(hot.isCool()).isFalse();
    assertThat(cool.kind()).isEqualTo(DecisionKind.COOL);
    assertThat(cool.isHot()).isFalse();
    assertThat(cool.isCool()).isTrue();
  }

  /** The decision carries the business key verbatim: there is nothing to decode. */
  @Test
  void theRecordCarriesTheBusinessKeyUnchanged() {
    WorkerDecision decision = new WorkerDecision("users:42", stamp(DecisionKind.HOT), 7L);

    assertThat(decision.traceId()).isEqualTo(7L);
    assertThat(decision.key()).isEqualTo("users:42");
    assertThat(decision.stamp().version()).isEqualTo(9L);
    assertThat(decision.stamp().kind()).isEqualTo(DecisionKind.HOT);
  }

  /** Reachability is {@code startsWith}, and the caller owns the separator. */
  @Test
  void inPrefixMatchesTheCallersSpellingWithoutInventingABoundary() {
    WorkerDecision users = WorkerDecision.of("users:42", stamp(DecisionKind.HOT));

    assertThat(users.inPrefix("users:")).isTrue();
    assertThat(users.inPrefix("users:4")).isTrue();
    assertThat(users.inPrefix("orders:")).isFalse();
    // A flat key has no segment boundary: "user" collects "users:42" too.
    assertThat(users.inPrefix("user")).isTrue();
    // ... which is why a scheme that must not leak pairs its names with the separator.
    assertThat(WorkerDecision.of("users_audit:1", stamp(DecisionKind.HOT)).inPrefix("users:")).isFalse();
  }

  /** A null prefix is a caller error, not a silent "matches nothing"; it is refused like a blank one. */
  @Test
  void inPrefixRejectsAnAbsentPrefix() {
    WorkerDecision decision = WorkerDecision.of("users:42", stamp(DecisionKind.HOT));

    assertThatThrownBy(() -> decision.inPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void stripPrefix_returnsSuffixOnMatchNullOtherwiseAndRejectsInvalidPrefix() {
    WorkerDecision decision = WorkerDecision.of("users:42", stamp(DecisionKind.HOT));

    assertThat(decision.stripPrefix("users:")).isEqualTo("42");
    assertThat(decision.stripPrefix("orders:")).isNull();
    assertThat(WorkerDecision.of("users_audit:1", stamp(DecisionKind.HOT)).stripPrefix("users:")).isNull();
    assertThatThrownBy(() -> decision.stripPrefix(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> decision.stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }

  /** A blank cache key names no valid L1 entry and is refused at construction. */
  @Test
  void constructorRejectsABlankCacheKey() {
    assertThatThrownBy(() -> WorkerDecision.of("   ", stamp(DecisionKind.HOT))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  private static WorkerDecision decision(DecisionKind kind) {
    return WorkerDecision.of("user:42", stamp(kind));
  }

  private static DecisionStamp stamp(DecisionKind kind) {
    return new DecisionStamp(9L, "worker-1", 17L, kind);
  }
}
