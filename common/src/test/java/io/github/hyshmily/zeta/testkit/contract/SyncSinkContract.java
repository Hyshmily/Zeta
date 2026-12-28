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

import io.github.hyshmily.zeta.testkit.mother.WireFrameMother;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import org.junit.jupiter.api.Test;

/** Reusable contract tests for {@link SyncSink} implementations. */
public interface SyncSinkContract {
  /** Creates a sink ready to accept frames. */
  SyncSink createSink();

  /** Creates a sink configured to refuse frames (disconnected, full, or drop mode). */
  SyncSink createRejectingSink();

  @Test
  default void sendReturnsNonNegativeCount() {
    SyncSink sink = createSink();
    int accepted = sink.send(WireFrameMother.syncInvalidate("contract:sync", 1L));
    assertThat(accepted).isNotNegative();
  }

  @Test
  default void rejectionReturnsZeroWithoutThrowing() {
    SyncSink sink = createRejectingSink();
    WireFrame frame = WireFrameMother.syncInvalidate("contract:drop", 2L);
    assertThatCode(() -> assertThat(sink.send(frame)).isZero()).doesNotThrowAnyException();
  }

  @Test
  default void sendDoesNotMutateFrameBytes() {
    SyncSink sink = createSink();
    WireFrame frame = WireFrameMother.syncInvalidate("contract:immutable", 3L);
    byte[] before = frame.bytes().clone();
    sink.send(frame);
    assertThat(frame.bytes()).containsExactly(before);
  }
}
