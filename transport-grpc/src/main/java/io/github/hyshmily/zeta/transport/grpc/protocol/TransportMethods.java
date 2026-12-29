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

import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.grpc.Context;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * The two RPCs of the transport, hand-declared so the module needs no protobuf compiler: a
 * client-streaming {@link #UPLINK} carrying reports, sync frames, and additive subscription
 * updates, and a server-streaming {@link #DOWNLINK} opened with an initial subscription frame and
 * carrying decisions, heartbeats, sync relays, hot snapshots, and batch bundles.
 *
 * <p>Both RPCs carry the tenant, pool group, and instance id in UTF-8 {@code -bin} call metadata
 * validated by {@code TenantGate} in {@code startCall} before any frame is granted or deframed.
 */
@Internal
public final class TransportMethods {

  /** Fully-qualified gRPC service name; both ends of a deployment must carry the same version. */
  public static final String SERVICE = "io.github.hyshmily.zeta.transport.v9.Transport";

  private static final Metadata.BinaryMarshaller<String> UTF8 = new Metadata.BinaryMarshaller<>() {
    @Override
    public byte[] toBytes(String value) {
      return value.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public String parseBytes(byte[] serialized) {
      return new String(serialized, StandardCharsets.UTF_8);
    }
  };

  /** Optional shared bearer token header sent when {@code zeta.transport.auth-tokens} is configured. */
  public static final Metadata.Key<String> AUTH_TOKEN = Metadata.Key.of(
    TransportProperties.AUTH_HEADER,
    Metadata.ASCII_STRING_MARSHALLER
  );

  /** The sender's {@code zeta.app-name}, as call metadata. */
  public static final Metadata.Key<String> APP_NAME = Metadata.Key.of("x-zeta-app-name-bin", UTF8);

  /** The sender's {@code zeta.group}, as call metadata. */
  public static final Metadata.Key<String> GROUP = Metadata.Key.of("x-zeta-group-bin", UTF8);

  /** The sender's instance id, as call metadata. */
  public static final Metadata.Key<String> INSTANCE_ID = Metadata.Key.of("x-zeta-instance-id-bin", UTF8);

  /** Peer app name bound by {@code TenantGate} in {@code startCall} for both RPCs. */
  public static final Context.Key<String> PEER_APP_NAME = Context.key("zeta-peer-app-name");

  /** Peer pool group bound by {@code TenantGate} in {@code startCall} for both RPCs. */
  public static final Context.Key<String> PEER_GROUP = Context.key("zeta-peer-group");

  /** Peer instance id bound by {@code TenantGate} in {@code startCall} for both RPCs. */
  public static final Context.Key<String> PEER_INSTANCE_ID = Context.key("zeta-peer-instance-id");

  private static final byte[] EMPTY_BYTES = new byte[0];

  /** One four-byte counter; any other length is a protocol error. */
  private static final int ACK_MAX_BYTES = Integer.BYTES;

  /** Chunk size for a stream that cannot report its length up front. */
  private static final int READ_CHUNK_BYTES = 8 * 1024;

  /** Reports, sync frames, and additive subscription updates travel App to Worker on this stream. */
  public static final MethodDescriptor<WireFrame, Ack> UPLINK = MethodDescriptor.<WireFrame, Ack>newBuilder()
    .setType(MethodDescriptor.MethodType.CLIENT_STREAMING)
    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "Uplink"))
    .setRequestMarshaller(WireFrameMarshaller.INSTANCE)
    .setResponseMarshaller(AckMarshaller.INSTANCE)
    .build();

  /**
   * Decisions, heartbeats, sync relays, hot snapshots, and batch bundles travel Worker to App on
   * this stream, opened by an initial {@link WireFrame#TAG_SUBSCRIBE} request frame.
   */
  public static final MethodDescriptor<WireFrame, WireFrame> DOWNLINK = MethodDescriptor.<
    WireFrame,
    WireFrame
  >newBuilder()
    .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "Downlink"))
    .setRequestMarshaller(WireFrameMarshaller.INSTANCE)
    .setResponseMarshaller(WireFrameMarshaller.INSTANCE)
    .build();

  private TransportMethods() {}

  /**
   * Builds the handshake metadata carried on every call this App opens.
   *
   * @param appName    the tenant key this App serves
   * @param group      the Worker pool group this App connects to
   * @param instanceId this App instance's stable id
   * @return fresh headers safe to merge into call metadata
   */
  public static Metadata handshakeHeaders(String appName, String group, String instanceId) {
    Metadata headers = new Metadata();
    headers.put(APP_NAME, appName);
    headers.put(GROUP, group);
    headers.put(INSTANCE_ID, instanceId);
    return headers;
  }

  /**
   * The uplink summary returned when the client closes its stream.
   *
   * @param accepted frames the Worker processed
   */
  public record Ack(int accepted) {}

  /** Pass-through marshaller: one frame is one opaque byte array. */
  private enum WireFrameMarshaller implements MethodDescriptor.Marshaller<WireFrame> {
    INSTANCE;

    @Override
    public InputStream stream(WireFrame value) {
      return new BytesInputStream(value.bytes());
    }

    @Override
    public WireFrame parse(InputStream stream) {
      // The configured inbound limit is enforced by gRPC on the server and GrpcTransport.send on the client.
      return new WireFrame(readBytes(stream, WireFrame.MAX_FRAME_BYTES));
    }
  }

  /** Binary marshaller for the uplink acknowledgement. */
  private enum AckMarshaller implements MethodDescriptor.Marshaller<Ack> {
    INSTANCE;

    @Override
    public InputStream stream(Ack value) {
      int n = value.accepted();
      return new BytesInputStream(new byte[] { (byte) (n >>> 24), (byte) (n >>> 16), (byte) (n >>> 8), (byte) n });
    }

    @Override
    public Ack parse(InputStream stream) {
      byte[] bytes = readBytes(stream, ACK_MAX_BYTES);
      if (bytes.length != Integer.BYTES) {
        throw new IllegalArgumentException(
          "Malformed Ack message: expected " + Integer.BYTES + " bytes, got " + bytes.length
        );
      }
      int accepted =
        ((bytes[0] & 0xFF) << 24) | ((bytes[1] & 0xFF) << 16) | ((bytes[2] & 0xFF) << 8) | (bytes[3] & 0xFF);
      return new Ack(accepted);
    }
  }

  /**
   * Reads one whole gRPC message into a single array bounded by {@code maxBytes}.
   *
   * @param stream   the message stream
   * @param maxBytes the protocol ceiling for this message type
   * @return the bytes; empty when the peer sent no payload
   */
  private static byte[] readBytes(InputStream stream, int maxBytes) {
    try {
      if (stream instanceof KnownLength) {
        int length = stream.available();
        if (length < 0 || length > maxBytes) {
          throw new IllegalArgumentException("Transport message length " + length + " exceeds " + maxBytes);
        }
        if (length == 0) {
          return EMPTY_BYTES;
        }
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
      }

      byte[] chunk = new byte[Math.max(1, Math.min(READ_CHUNK_BYTES, maxBytes))];
      ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, READ_CHUNK_BYTES));
      int total = 0;
      for (;;) {
        // Read at most one byte past maxBytes so an oversized message fails without buffering its tail.
        int read = stream.read(chunk, 0, Math.min(chunk.length, maxBytes - total + 1));
        if (read < 0) {
          return out.toByteArray();
        }
        total += read;
        if (total > maxBytes) {
          throw new IllegalArgumentException("Transport message exceeds " + maxBytes + " bytes");
        }
        out.write(chunk, 0, read);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot read a transport message", e);
    }
  }

  /** Byte-array stream letting gRPC drain the frame without synchronization or an extra copy. */
  private static final class BytesInputStream extends InputStream implements KnownLength, Drainable {

    private final byte[] buf;
    private int pos;

    BytesInputStream(byte[] buffer) {
      this.buf = buffer;
    }

    @Override
    public int read() {
      return pos < buf.length ? buf[pos++] & 0xFF : -1;
    }

    @Override
    public int read(byte[] b, int off, int len) {
      Objects.checkFromIndexSize(off, len, b.length);
      if (len == 0) {
        return 0;
      }
      int remaining = buf.length - pos;
      if (remaining <= 0) {
        return -1;
      }
      int copy = Math.min(len, remaining);
      System.arraycopy(buf, pos, b, off, copy);
      pos += copy;
      return copy;
    }

    @Override
    public int available() {
      return buf.length - pos;
    }

    @Override
    public int drainTo(OutputStream target) throws IOException {
      int remaining = buf.length - pos;
      if (remaining > 0) {
        target.write(buf, pos, remaining);
        pos = buf.length;
      }
      return remaining;
    }
  }
}
