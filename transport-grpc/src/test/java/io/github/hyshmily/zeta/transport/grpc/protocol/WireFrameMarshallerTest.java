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

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.DecisionStamp;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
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
 * The gRPC binding is a byte pipe: one frame travels as one opaque array, the outbound stream lets
 * gRPC write it without a copy, and a message without a frame is refused instead of becoming an
 * empty frame.
 */
class WireFrameMarshallerTest {

  private final MethodDescriptor.Marshaller<WireFrame> marshaller = TransportMethods.UPLINK.getRequestMarshaller();

  @Test
  void aFrameSurvivesTheBindingUnchanged() throws IOException {
    WorkerDecision decision = new WorkerDecision(
      3L,
      "user:42",
      new DecisionStamp(9L, "worker-1", 17L, DecisionKind.HOT)
    );
    WireFrame original = WireCodec.encodeDecision("user:42", DecisionKind.HOT, 9L, 17L, 3L, "worker-1", "order");

    byte[] wire = marshaller.stream(original).readAllBytes();
    WireFrame decoded = marshaller.parse(new ByteArrayInputStream(wire));

    assertThat(decoded.tag()).isEqualTo(WireFrame.TAG_DECISION);
    assertThat(decoded.bytes()).isEqualTo(original.bytes());
    assertThat(WireCodec.decodeDecision(decoded, app -> true)).isEqualTo(decision);
  }

  @Test
  void theOutboundStreamIsLengthKnownAndDrainable() throws IOException {
    InputStream stream = marshaller.stream(
      WireCodec.encodeHeartbeat(
        new io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage(1L, "w-1", 2L, true, "order")
      )
    );

    assertThat(stream).isInstanceOf(KnownLength.class);
    assertThat(stream).isInstanceOf(Drainable.class);
    assertThat(stream.available()).isPositive();
  }

  @Test
  void anEmptyMessageIsRefused() {
    assertThatThrownBy(() -> marshaller.parse(new ByteArrayInputStream(new byte[0]))).isInstanceOf(
      IllegalArgumentException.class
    );
  }
}
