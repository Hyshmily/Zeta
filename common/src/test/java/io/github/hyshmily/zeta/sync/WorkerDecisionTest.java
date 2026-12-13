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

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.DecisionStamp;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import org.junit.jupiter.api.Test;

/**
 * The decision model: the lease kind and its admission flags, the flat key's prefix view, and the
 * enum's explicit wire codes. Frame decoding is covered by {@code WireCodecTest}.
 */
class WorkerDecisionTest {

  /** The kind is the lease's operation, so the accessors cannot disagree with it. */
  @Test
  void theKindIsReadFromTheStamp() {
    WorkerDecision hot = decision(DecisionKind.HOT);
    WorkerDecision cool = decision(DecisionKind.COOL);

    assertThat(hot.kind()).isEqualTo(DecisionKind.HOT);
    assertThat(hot.isHot()).isTrue();
    assertThat(cool.kind()).isEqualTo(DecisionKind.COOL);
    assertThat(cool.isHot()).isFalse();
  }

  /** Every constant keeps a stable wire code, and an undefined code names no operation. */
  @Test
  void decisionKindRoundTripsEveryWireCode() {
    for (DecisionKind kind : DecisionKind.values()) {
      assertThat(DecisionKind.fromWire(kind.wireCode())).isSameAs(kind);
    }
    assertThat(DecisionKind.fromWire((byte) 0)).isNull();
    assertThat(DecisionKind.fromWire((byte) 7)).isNull();
  }

  /** HOT needs the start-jitter loader park; COOL is the budget-exempt control signal. */
  @Test
  void decisionKindFlagsMatchTheAdmissionContract() {
    assertThat(DecisionKind.HOT.isControl()).isFalse();
    assertThat(DecisionKind.HOT.needsJitter()).isTrue();
    assertThat(DecisionKind.COOL.isControl()).isTrue();
    assertThat(DecisionKind.COOL.needsJitter()).isFalse();
  }

  /** The decision carries the business key verbatim: there is nothing to decode. */
  @Test
  void theRecordCarriesTheBusinessKeyUnchanged() {
    WorkerDecision decision = new WorkerDecision(7L, "users:42", stamp(DecisionKind.HOT));

    assertThat(decision.id()).isEqualTo(7L);
    assertThat(decision.cacheKey()).isEqualTo("users:42");
    assertThat(decision.stamp().decisionVersion()).isEqualTo(9L);
    assertThat(decision.stamp().kind()).isEqualTo(DecisionKind.HOT);
  }

  /** Reachability is {@code startsWith}, and the caller owns the separator. */
  @Test
  void inPrefixMatchesTheCallersSpellingWithoutInventingABoundary() {
    WorkerDecision users = new WorkerDecision(1L, "users:42", stamp(DecisionKind.HOT));

    assertThat(users.inPrefix("users:")).isTrue();
    assertThat(users.inPrefix("users:4")).isTrue();
    assertThat(users.inPrefix("orders:")).isFalse();
    // A flat key has no segment boundary: "user" collects "users:42" too.
    assertThat(users.inPrefix("user")).isTrue();
    // ... which is why a scheme that must not leak pairs its names with the separator.
    assertThat(new WorkerDecision(1L, "users_audit:1", stamp(DecisionKind.HOT)).inPrefix("users:")).isFalse();
  }

  /** A null prefix is a caller error, not a silent "matches nothing"; it is refused like a blank one. */
  @Test
  void inPrefixRejectsAnAbsentPrefix() {
    WorkerDecision decision = new WorkerDecision(1L, "users:42", stamp(DecisionKind.HOT));

    assertThatThrownBy(() -> decision.inPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }

  /** A blank cache key names no valid L1 entry and is refused at construction. */
  @Test
  void constructorRejectsABlankCacheKey() {
    assertThatThrownBy(() -> new WorkerDecision(1L, "   ", stamp(DecisionKind.HOT))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  private static WorkerDecision decision(DecisionKind kind) {
    return new WorkerDecision(1L, "user:42", stamp(kind));
  }

  private static DecisionStamp stamp(DecisionKind kind) {
    return new DecisionStamp(9L, "worker-1", 17L, kind);
  }
}
