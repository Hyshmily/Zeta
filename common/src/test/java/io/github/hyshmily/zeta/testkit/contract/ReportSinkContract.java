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
package io.github.hyshmily.zeta.testkit.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.transport.ReportSink;
import org.junit.jupiter.api.Test;

/** Reusable contract tests for {@link ReportSink} implementations. */
public interface ReportSinkContract {
  /** Creates a sink ready to accept report batches. */
  ReportSink createSink();

  /** Creates a sink configured to refuse report batches (no link or backpressure). */
  ReportSink createRejectingSink();

  @Test
  default void publishReturnsWithoutThrowing() {
    ReportSink sink = createSink();
    ReportMessage message = new ReportMessage(
      1L,
      "test-app",
      1_700_000_000_000L,
      1L,
      new String[] { "contract:report" },
      new long[] { 5L },
      1
    );
    assertThatCode(() -> sink.publish("worker-1", message)).doesNotThrowAnyException();
  }

  @Test
  default void rejectionReturnsFalseWithoutThrowing() {
    ReportSink sink = createRejectingSink();
    ReportMessage message = new ReportMessage(
      2L,
      "test-app",
      1_700_000_000_000L,
      1L,
      new String[] { "contract:backpressure" },
      new long[] { 3L },
      1
    );
    assertThatCode(() -> assertThat(sink.publish("worker-1", message)).isFalse()).doesNotThrowAnyException();
  }

  @Test
  default void publishDoesNotMutatePayloadArrays() {
    ReportSink sink = createSink();
    String[] keys = new String[] { "k1", "k2" };
    long[] counts = new long[] { 10L, 20L };
    String[] keysBefore = keys.clone();
    long[] countsBefore = counts.clone();
    ReportMessage message = new ReportMessage(3L, "test-app", 1_700_000_000_000L, 1L, keys, counts, 2);
    sink.publish("worker-1", message);
    assertThat(keys).containsExactly(keysBefore);
    assertThat(counts).containsExactly(countsBefore);
  }
}
