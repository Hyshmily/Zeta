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
 * client-streaming {@link #UPLINK} that carries reports and cache-sync frames up, and a
 * server-streaming {@link #DOWNLINK} that carries decisions and heartbeats down.
 *
 * <p>The message type is the plane-neutral {@link WireFrame}: gRPC moves one already-encoded frame
 * and never inspects it, so all layout knowledge stays in
 * {@link io.github.hyshmily.zeta.transport.wire.WireCodec}.
 *
 * <p>Both RPCs authenticate in {@code startCall} through {@link #handshakeHeaders}: every request
 * carries the tenant key and instance id in call metadata before the Worker grants or opens a
 * stream, so an App that names the wrong tenant is refused without a frame or request payload
 * ever being deframed for it.
 *
 * <p>The metadata values travel as {@code -bin} headers so any legal {@code zeta.app-name} — UTF-8,
 * spaces, punctuation — survives the wire unchanged.
 */
@Internal
public final class TransportMethods {

  /**
   * Fully-qualified gRPC service name. The {@code v8} segment isolates callers using frame and
   * refresh batching plus the metadata handshake on both streams from peers on older contracts with
   * {@code UNIMPLEMENTED}; both ends of a deployment must carry the same service name.
   */
  public static final String SERVICE = "io.github.hyshmily.zeta.transport.v8.Transport";

  /** UTF-8 transport for the handshake metadata: a binary header carries the string as raw bytes. */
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

  /** The sender's instance id, as call metadata. */
  public static final Metadata.Key<String> INSTANCE_ID = Metadata.Key.of("x-zeta-instance-id-bin", UTF8);

  /** Peer app name bound by {@code TenantGate} in {@code startCall} for both RPCs. */
  public static final Context.Key<String> PEER_APP_NAME = Context.key("zeta-peer-app-name");

  /** Peer instance id bound by {@code TenantGate} in {@code startCall} for both RPCs. */
  public static final Context.Key<String> PEER_INSTANCE_ID = Context.key("zeta-peer-instance-id");

  private static final byte[] EMPTY_BYTES = new byte[0];

  /** One four-byte counter; any other length is a protocol error. */
  private static final int ACK_MAX_BYTES = Integer.BYTES;

  /** Chunk size for a stream that cannot report its length up front. */
  private static final int READ_CHUNK_BYTES = 8 * 1024;

  /**
   * Reports and cache-sync frames travel App to Worker on this stream, with the tenant named in the
   * call metadata.
   */
  public static final MethodDescriptor<WireFrame, Ack> UPLINK = MethodDescriptor.<WireFrame, Ack>newBuilder()
    .setType(MethodDescriptor.MethodType.CLIENT_STREAMING)
    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "Uplink"))
    .setRequestMarshaller(WireFrameMarshaller.INSTANCE)
    .setResponseMarshaller(AckMarshaller.INSTANCE)
    .build();

  /** Decisions, heartbeats, sync relays and hot snapshots travel Worker to App on this stream. */
  public static final MethodDescriptor<Empty, WireFrame> DOWNLINK = MethodDescriptor.<Empty, WireFrame>newBuilder()
    .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
    .setFullMethodName(MethodDescriptor.generateFullMethodName(SERVICE, "Downlink"))
    .setRequestMarshaller(EmptyMarshaller.INSTANCE)
    .setResponseMarshaller(WireFrameMarshaller.INSTANCE)
    .build();

  private TransportMethods() {}

  /**
   * Builds the metadata every call this App opens carries: the tenant and the instance id.
   *
   * <p>The Worker validates both headers in {@code startCall} on both {@link #UPLINK} and
   * {@link #DOWNLINK} before admitting the call.
   *
   * @param appName    the tenant key this App serves
   * @param instanceId this App instance's stable id
   * @return fresh headers, safe to merge into one call's metadata
   */
  public static Metadata handshakeHeaders(String appName, String instanceId) {
    Metadata headers = new Metadata();
    headers.put(APP_NAME, appName);
    headers.put(INSTANCE_ID, instanceId);
    return headers;
  }

  /** Zero-byte request sentinel for the server-streaming downlink. */
  public enum Empty {
    INSTANCE,
  }

  /**
   * The uplink summary returned when the client closes its stream.
   *
   * @param accepted frames the Worker dispatched to a plane handler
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
      // The reader must have a hard bound before it sizes an array; the configured inbound limit is
      // enforced by gRPC on the server and by GrpcTransport.send on the client.
      return new WireFrame(readBytes(stream, WireFrame.MAX_FRAME_BYTES));
    }
  }

  /** Zero-byte marshaller for the downlink request sentinel. */
  private enum EmptyMarshaller implements MethodDescriptor.Marshaller<Empty> {
    INSTANCE;

    @Override
    public InputStream stream(Empty value) {
      return new BytesInputStream(EMPTY_BYTES);
    }

    @Override
    public Empty parse(InputStream stream) {
      try {
        if (stream.read() != -1) {
          throw new IllegalArgumentException("Unexpected payload in Empty message");
        }
        return Empty.INSTANCE;
      } catch (IOException e) {
        throw new UncheckedIOException("Cannot read a transport message", e);
      }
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
   * Reads one whole gRPC message into a single array, bounded by the protocol's own ceiling.
   *
   * <p>A length-reporting stream allocates exactly its declared length, which is why the ceiling is
   * checked before the allocation. A stream that cannot report its length is read in chunks no wider
   * than the remaining ceiling, and stopped at the ceiling instead of buffering an unbounded message.
   *
   * @param stream   the message stream
   * @param maxBytes the protocol's ceiling for this message type
   * @return the bytes; empty when the peer sent no payload
   */
  private static byte[] readBytes(InputStream stream, int maxBytes) {
    try {
      if (stream instanceof KnownLength) {
        // gRPC hands over a KnownLength stream whose available() is exactly the message length.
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

      ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, READ_CHUNK_BYTES));
      byte[] chunk = new byte[Math.max(1, Math.min(READ_CHUNK_BYTES, maxBytes))];

      int total = 0;
      for (;;) {
        // Never read more than one byte past the ceiling: an oversized message is rejected without
        // buffering its tail, and the buffer starts at a sane capacity instead of the 32-byte default.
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

  /** A byte-array stream that lets gRPC write the message without synchronization or an extra copy. */
  private static final class BytesInputStream extends InputStream implements KnownLength, Drainable {

    private final byte[] buf;
    private int pos;

    BytesInputStream(byte[] buffer) {
      this.buf = buffer;
    }

    @Override
    public int read() {
      return pos < buf.length ? (buf[pos++] & 0xFF) : -1;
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
