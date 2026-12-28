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
package io.github.hyshmily.zeta.transport.grpc.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import io.grpc.MethodDescriptor;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import org.junit.jupiter.api.Test;

/**
 * Pins the opaque frame marshaller contract: round-trip fidelity, length-known drainable outbound
 * streams, empty-message refusal, and hard ceiling enforcement for both known and unknown lengths.
 */
@ZetaUnitTest
class WireFrameMarshallerTest {

  private final MethodDescriptor.Marshaller<WireFrame> marshaller = TransportMethods.UPLINK.getRequestMarshaller();

  @Test
  void frameSurvivesBindingUnchanged() throws IOException {
    WorkerDecision decision = new WorkerDecision(
      "user:42",
      new DecisionStamp(9L, "worker-1", 17L, DecisionKind.HOT),
      3L
    );
    WireFrame original = WireCodec.encodeDecision("user:42", DecisionKind.HOT, 9L, 17L, 3L, "worker-1", "order");

    byte[] wire = marshaller.stream(original).readAllBytes();
    WireFrame decoded = marshaller.parse(new ByteArrayInputStream(wire));

    assertThat(decoded.tag()).isEqualTo(WireFrame.TAG_DECISION);
    assertThat(decoded.bytes()).isEqualTo(original.bytes());
    assertThat(WireCodec.decodeDecision(decoded, app -> true)).isEqualTo(decision);
  }

  @Test
  void outboundStreamIsLengthKnownAndDrainable() throws IOException {
    InputStream stream = marshaller.stream(
      WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "w-1", 2L, "order"))
    );

    assertThat(stream).isInstanceOf(KnownLength.class).isInstanceOf(Drainable.class);
    assertThat(stream.available()).isPositive();
  }

  @Test
  void emptyMessageIsRefused() {
    assertThatThrownBy(() -> marshaller.parse(new ByteArrayInputStream(new byte[0]))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void knownLengthMessageAboveCeilingIsRefusedBeforeAllocation() {
    InputStream oversized = new OversizedKnownLengthStream(WireFrame.MAX_FRAME_BYTES + 1);
    assertThatThrownBy(() -> marshaller.parse(oversized)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void unknownLengthMessageAboveCeilingIsRefused() {
    InputStream oversized = new RepeatingStream(WireFrame.MAX_FRAME_BYTES + 1);
    assertThatThrownBy(() -> marshaller.parse(oversized)).isInstanceOf(IllegalArgumentException.class);
  }

  private static final class OversizedKnownLengthStream extends InputStream implements KnownLength {

    private final int length;

    private OversizedKnownLengthStream(int length) {
      this.length = length;
    }

    @Override
    public int read() {
      return -1;
    }

    @Override
    public int available() {
      return length;
    }
  }

  private static final class RepeatingStream extends InputStream {

    private int remaining;

    private RepeatingStream(int remaining) {
      this.remaining = remaining;
    }

    @Override
    public int read() {
      if (remaining <= 0) {
        return -1;
      }
      remaining--;
      return WireFrame.TAG_REPORT & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) {
      if (remaining <= 0) {
        return -1;
      }
      int count = Math.min(len, remaining);
      remaining -= count;
      return count;
    }
  }
}
