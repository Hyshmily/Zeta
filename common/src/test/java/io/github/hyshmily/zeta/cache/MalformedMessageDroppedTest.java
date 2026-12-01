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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.DecisionStamp;
import io.github.hyshmily.zeta.sync.local.SyncType;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * design decisions: version stamps: a message without a usable stamp is unorderable and must be
 * dropped at the wire boundary instead of being treated as "version zero". A frame that ends before
 * its declared fields is not a message at all and fails the decode, which the transport guard turns
 * into a dropped frame.
 */
class MalformedMessageDroppedTest {

  @Test
  @DisplayName("a sync message without a positive version never reaches a receiver")
  void syncNonPositiveVersion_droppedAtDecodeBoundary() {
    WireFrame zero = WireCodec.encodeSync("app", "inst-1", 1L, SyncType.INVALIDATE, 1L, 0L, "k");
    WireFrame negative = WireCodec.encodeSync("app", "inst-1", 1L, SyncType.INVALIDATE, 1L, -5L, "k");

    assertThat(WireCodec.decodeSync(zero, app -> true, "inst-2")).isNull();
    assertThat(WireCodec.decodeSync(negative, app -> true, "inst-2")).isNull();
  }

  @Test
  @DisplayName("a worker decision without a positive version never reaches a handler")
  void workerNonPositiveVersion_droppedAtDecodeBoundary() {
    WorkerDecision zero = new WorkerDecision(1L, "k", new DecisionStamp(0L, "worker-1", 1L, DecisionKind.HOT));
    WorkerDecision negative = new WorkerDecision(1L, "k", new DecisionStamp(-1L, "worker-1", 1L, DecisionKind.COOL));

    assertThat(WireCodec.decodeDecision(decisionFrame(zero, "app"), app -> true)).isNull();
    assertThat(WireCodec.decodeDecision(decisionFrame(negative, "app"), app -> true)).isNull();
  }

  @Test
  @DisplayName("a frame truncated inside its structure fails the decode instead of importing a prefix")
  void aTruncatedFrameFailsTheDecode() {
    byte[] full = WireCodec.encodeSync("app", "inst-1", 1L, SyncType.INVALIDATE, 1L, 5L, "key").bytes();
    WireFrame truncated = new WireFrame(java.util.Arrays.copyOf(full, full.length - 1));

    assertThatThrownBy(() -> WireCodec.decodeSync(truncated, app -> true, "inst-2"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Malformed string length");
  }

  /** Encodes a decision frame from the decoded shape the tests build. */
  private static WireFrame decisionFrame(WorkerDecision decision, String appName) {
    DecisionStamp stamp = decision.stamp();
    return WireCodec.encodeDecision(
      decision.cacheKey(),
      stamp.kind(),
      stamp.decisionVersion(),
      stamp.decisionEpoch(),
      decision.id(),
      stamp.decisionNodeId(),
      appName
    );
  }
}
