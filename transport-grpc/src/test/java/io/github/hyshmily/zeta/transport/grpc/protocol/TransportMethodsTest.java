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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.Context;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Unit tests for {@link TransportMethods} descriptors, handshake metadata, and marshallers. */
@ZetaUnitTest
class TransportMethodsTest {

  private final MethodDescriptor.Marshaller<TransportMethods.Empty> emptyMarshaller =
    TransportMethods.DOWNLINK.getRequestMarshaller();
  private final MethodDescriptor.Marshaller<TransportMethods.Ack> ackMarshaller =
    TransportMethods.UPLINK.getResponseMarshaller();
  private final MethodDescriptor.Marshaller<WireFrame> frameMarshaller = TransportMethods.UPLINK.getRequestMarshaller();

  @Test
  void methodDescriptorsMatchProtocolContract() {
    assertThat(TransportMethods.SERVICE).isEqualTo("io.github.hyshmily.zeta.transport.v8.Transport");
    assertThat(TransportMethods.UPLINK.getType()).isEqualTo(MethodDescriptor.MethodType.CLIENT_STREAMING);
    assertThat(TransportMethods.UPLINK.getFullMethodName()).isEqualTo(TransportMethods.SERVICE + "/Uplink");
    assertThat(TransportMethods.DOWNLINK.getType()).isEqualTo(MethodDescriptor.MethodType.SERVER_STREAMING);
    assertThat(TransportMethods.DOWNLINK.getFullMethodName()).isEqualTo(TransportMethods.SERVICE + "/Downlink");
  }

  @Test
  void handshakeHeadersPreserveUtf8AndReturnFreshInstances() {
    String tenant = "订单服务 / order-app:v1";
    String instance = "节点-01 host";

    Metadata first = TransportMethods.handshakeHeaders(tenant, instance);
    Metadata second = TransportMethods.handshakeHeaders("other", "inst-2");

    assertThat(first.get(TransportMethods.APP_NAME)).isEqualTo(tenant);
    assertThat(first.get(TransportMethods.INSTANCE_ID)).isEqualTo(instance);
    assertThat(second.get(TransportMethods.APP_NAME)).isEqualTo("other");
    assertThat(second.get(TransportMethods.INSTANCE_ID)).isEqualTo("inst-2");
    assertThat(first).isNotSameAs(second);
  }

  @Test
  void peerInstanceIdContextKeyDefaultsToNullAndBindsInsideContext() {
    assertThat(TransportMethods.PEER_INSTANCE_ID.get()).isNull();
    Context bound = Context.current().withValue(TransportMethods.PEER_INSTANCE_ID, "app-9");
    Context previous = bound.attach();
    try {
      assertThat(TransportMethods.PEER_INSTANCE_ID.get()).isEqualTo("app-9");
    } finally {
      bound.detach(previous);
    }
    assertThat(TransportMethods.PEER_INSTANCE_ID.get()).isNull();
  }

  @Test
  void emptyMarshallerRoundTripsZeroBytesAndRejectsPayload() throws IOException {
    InputStream stream = emptyMarshaller.stream(TransportMethods.Empty.INSTANCE);
    assertThat(stream).isInstanceOf(KnownLength.class).isInstanceOf(Drainable.class);
    assertThat(stream.available()).isZero();
    assertThat(emptyMarshaller.parse(stream)).isEqualTo(TransportMethods.Empty.INSTANCE);

    assertThatThrownBy(() -> emptyMarshaller.parse(new ByteArrayInputStream(new byte[] { 1 }))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @ParameterizedTest
  @ValueSource(ints = { Integer.MIN_VALUE, -1, 0, 1, 1024, Integer.MAX_VALUE })
  void ackMarshallerRoundTripsAllIntValues(int accepted) {
    TransportMethods.Ack original = new TransportMethods.Ack(accepted);

    InputStream stream = ackMarshaller.stream(original);
    assertThat(ackMarshaller.parse(stream)).isEqualTo(original);
  }

  @Test
  void ackMarshallerRejectsInvalidLengths() {
    assertThatThrownBy(() -> ackMarshaller.parse(new ByteArrayInputStream(new byte[0]))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> ackMarshaller.parse(new ByteArrayInputStream(new byte[] { 1, 2, 3 }))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> ackMarshaller.parse(new ByteArrayInputStream(new byte[] { 1, 2, 3, 4, 5 }))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void bytesInputStreamHandlesPartialReadsZeroReadsAndSingleDrain() throws IOException {
    WireFrame original = new WireFrame(new byte[] { WireFrame.TAG_REPORT, 10, 20, 30, (byte) 0xFE });
    InputStream stream = frameMarshaller.stream(original);
    assertThat(stream.available()).isEqualTo(5);
    assertThat(stream.read()).isEqualTo(WireFrame.TAG_REPORT & 0xFF);
    byte[] buf = new byte[2];
    assertThat(stream.read(buf, 0, 0)).isZero();
    assertThat(stream.read(buf, 0, 2)).isEqualTo(2);
    assertThat(buf).containsExactly((byte) 10, (byte) 20);

    ByteArrayOutputStream target = new ByteArrayOutputStream();
    Drainable drainable = (Drainable) stream;
    assertThat(drainable.drainTo(target)).isEqualTo(2);
    assertThat(target.toByteArray()).containsExactly((byte) 30, (byte) 0xFE);
    assertThat(drainable.drainTo(target)).isZero();
    assertThat(stream.read()).isEqualTo(-1);
    assertThat(stream.read(buf, 0, 1)).isEqualTo(-1);
  }

  @Test
  void wireFrameMarshallerHandlesUnknownLengthAndTruncatedStreams() {
    byte[] payload = { WireFrame.TAG_SYNC, 1, 2, 3, 4 };
    InputStream unknownLength = new FilterInputStream(new ByteArrayInputStream(payload)) {};
    WireFrame decoded = frameMarshaller.parse(unknownLength);
    assertThat(decoded.bytes()).isEqualTo(payload);

    InputStream truncated = new InputStream() {
      private int pos;

      @Override
      public int read() {
        return pos++ < 2 ? 1 : -1;
      }

      @Override
      public int available() {
        return 5 - pos;
      }
    };
    InputStream truncatedKnownLength = new KnownLengthStream(truncated);
    assertThatThrownBy(() -> frameMarshaller.parse(truncatedKnownLength)).isInstanceOf(IllegalArgumentException.class);
  }

  private static final class KnownLengthStream extends FilterInputStream implements KnownLength {

    private KnownLengthStream(InputStream in) {
      super(in);
    }
  }
}
