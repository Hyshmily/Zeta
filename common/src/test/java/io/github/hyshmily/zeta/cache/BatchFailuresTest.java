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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.exception.ZetaSuppressedException;
import io.github.hyshmily.zeta.exception.ZetaSuppressedException.Reason;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pins the batch failure selection, promotion, and suppression-deduplication rules. */
@DisplayName("batch failure accumulation")
class BatchFailuresTest {

  @Test
  @DisplayName("keeps the first failure and attaches distinct later failures once by identity")
  void keepsFirstAndDeduplicatesByIdentity() {
    IllegalStateException first = new IllegalStateException("first");
    IllegalArgumentException second = new IllegalArgumentException("second");
    IllegalStateException third = new IllegalStateException("third");

    BatchFailures failures = new BatchFailures(first);
    failures.record(first);
    failures.record(second);
    failures.record(second);
    failures.record(third);

    Throwable thrown = rethrow(failures);
    assertThat(thrown).isSameAs(first);
    assertThat(thrown.getSuppressed()).containsExactly(second, third);
  }

  @Test
  @DisplayName("attaches at most one suppressed exception per suppression reason")
  void deduplicatesSuppressedExceptionsByReason() {
    ZetaSuppressedException first = new ZetaSuppressedException("a", Reason.TIMEOUT);
    ZetaSuppressedException sameReason = new ZetaSuppressedException("b", Reason.TIMEOUT);
    ZetaSuppressedException otherReason = new ZetaSuppressedException("c", Reason.BREAKER_OPEN);

    BatchFailures failures = new BatchFailures(first);
    failures.record(sameReason);
    failures.record(otherReason);

    Throwable thrown = rethrow(failures);
    assertThat(thrown).isSameAs(first);
    assertThat(thrown.getSuppressed()).containsExactly(otherReason);
  }

  @Test
  @DisplayName("promotes a fatal Error over an earlier RuntimeException and keeps the primary first")
  void promotesFatalErrorOverRuntimeException() {
    IllegalStateException runtime = new IllegalStateException("runtime");
    AssertionError fatal = new AssertionError("fatal");
    IllegalArgumentException later = new IllegalArgumentException("later");

    BatchFailures failures = new BatchFailures(runtime);
    failures.record(fatal);
    failures.record(later);

    Throwable thrown = rethrow(failures);
    assertThat(thrown).isSameAs(fatal);
    assertThat(thrown.getSuppressed()).containsExactly(runtime, later);
  }

  @Test
  @DisplayName("keeps the first fatal Error primary over a later Error")
  void keepsFirstErrorAsPrimary() {
    AssertionError first = new AssertionError("first");
    OutOfMemoryError later = new OutOfMemoryError("later");

    BatchFailures failures = new BatchFailures(first);
    failures.record(later);

    Throwable thrown = rethrow(failures);
    assertThat(thrown).isSameAs(first);
    assertThat(thrown.getSuppressed()).containsExactly(later);
  }

  private static Throwable rethrow(BatchFailures failures) {
    try {
      failures.rethrow();
    } catch (RuntimeException | Error thrown) {
      return thrown;
    }
    throw new AssertionError("rethrow() must throw the surviving primary failure");
  }
}
