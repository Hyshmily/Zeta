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

import io.github.hyshmily.zeta.transport.wire.ByteReader;
import io.github.hyshmily.zeta.transport.wire.ByteWriter;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import io.grpc.MethodDescriptor;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;

/**
 * The two RPCs of the transport, hand-declared so the module needs no protobuf compiler: a
 * client-streaming {@link #UPLINK} that carries reports and cache-sync frames up, and a
 * server-streaming {@link #DOWNLINK} that carries decisions and heartbeats down.
 *
 * <p>Splitting the directions into two HTTP/2 streams is what keeps a report batch from delaying a
 * HOT decision: the downlink stream has its own flow-control window and its own frame queue.
 *
 * <p>The message type is the plane-neutral {@link WireFrame}: gRPC moves one already-encoded frame
 * and never inspects it, so all layout knowledge stays in
 * {@link io.github.hyshmily.zeta.transport.wire.WireCodec}.
 *
 * <p>{@code Hello} is the downlink handshake. It names the tenant and the instance, so a session
 * exists before the first decision is routed to it.
 */
public final class TransportMethods {

  /**
   * Fully-qualified gRPC service name. The {@code v4} segment makes a mixed-version peer fail with
   * {@code UNIMPLEMENTED} instead of connecting and then feeding its frames to a decoder that reads
   * a different layout; both ends of a deployment must carry the same service name.
   */
  public static final String SERVICE = "io.github.hyshmily.zeta.transport.v4.Transport";

  /** Reports and cache-sync frames travel App to Worker on this stream. */
  public static final MethodDescriptor<WireFrame, Ack> UPLINK = MethodDescriptor.<WireFrame, Ack>newBuilder()
    .setType(MethodDescriptor.MethodType.CLIENT_STREAMING)
    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "Uplink"))
    .setRequestMarshaller(new WireFrameMarshaller())
    .setResponseMarshaller(new AckMarshaller())
    .build();

  /** Decisions and heartbeats travel Worker to App on this stream. */
  public static final MethodDescriptor<Hello, WireFrame> DOWNLINK = MethodDescriptor.<Hello, WireFrame>newBuilder()
    .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "Downlink"))
    .setRequestMarshaller(new HelloMarshaller())
    .setResponseMarshaller(new WireFrameMarshaller())
    .build();

  private TransportMethods() {}

  /**
   * The downlink handshake: which tenant, and which App instance within it.
   *
   * @param appName    the tenant key; the Worker fan-out is scoped to it
   * @param instanceId this App instance's stable id, unique per process
   */
  public record Hello(String appName, String instanceId) {}

  /**
   * The uplink summary returned when the client closes its stream.
   *
   * @param accepted frames the Worker dispatched to a plane handler
   */
  public record Ack(int accepted) {}

  /** Pass-through marshaller: one frame is one opaque byte array. */
  private static final class WireFrameMarshaller implements MethodDescriptor.Marshaller<WireFrame> {

    @Override
    public InputStream stream(WireFrame value) {
      return new BytesInputStream(value.bytes());
    }

    @Override
    public WireFrame parse(InputStream stream) {
      return new WireFrame(readBytes(stream));
    }
  }

  /** Binary marshaller for the small handshake message. */
  private static final class HelloMarshaller implements MethodDescriptor.Marshaller<Hello> {

    @Override
    public InputStream stream(Hello value) {
      ByteWriter writer = new ByteWriter(64);
      writer.writeString(value.appName());
      writer.writeString(value.instanceId());
      return new BytesInputStream(writer.toByteArray());
    }

    @Override
    public Hello parse(InputStream stream) {
      byte[] bytes = readBytes(stream);
      ByteReader reader = new ByteReader(bytes, 0, bytes.length);
      return new Hello(reader.readString(), reader.readString());
    }
  }

  /** Binary marshaller for the uplink acknowledgement. */
  private static final class AckMarshaller implements MethodDescriptor.Marshaller<Ack> {

    @Override
    public InputStream stream(Ack value) {
      ByteWriter writer = new ByteWriter(Integer.BYTES);
      writer.writeInt(value.accepted());
      return new BytesInputStream(writer.toByteArray());
    }

    @Override
    public Ack parse(InputStream stream) {
      byte[] bytes = readBytes(stream);
      ByteReader reader = new ByteReader(bytes, 0, bytes.length);
      return new Ack(reader.readInt());
    }
  }

  /**
   * Reads one whole gRPC message into a single array, avoiding
   * {@link InputStream#readAllBytes()}'s intermediate 8 KiB chunks for a large frame.
   *
   * @param stream the message stream
   * @return the bytes; empty when the peer sent no payload
   */
  private static byte[] readBytes(InputStream stream) {
    try {
      if (!(stream instanceof KnownLength)) {
        return stream.readAllBytes();
      }
      // gRPC hands over a KnownLength stream whose available() is exactly the message length.
      int length = stream.available();
      byte[] out = new byte[length];
      int offset = 0;
      while (offset < length) {
        int read = stream.read(out, offset, length - offset);
        if (read < 0) {
          throw new IllegalArgumentException("Truncated transport message");
        }
        offset += read;
      }
      return out;
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot read a transport message", e);
    }
  }

  /** A byte-array stream that lets gRPC write the message without an extra copy. */
  private static final class BytesInputStream extends ByteArrayInputStream implements KnownLength, Drainable {

    BytesInputStream(byte[] buffer) {
      super(buffer);
    }

    @Override
    public int drainTo(OutputStream target) throws IOException {
      int remaining = count - pos;
      if (remaining > 0) {
        target.write(buf, pos, remaining);
        pos = count;
      }
      return remaining;
    }
  }
}
