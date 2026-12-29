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
package io.github.hyshmily.zeta.transport.wire;

import io.github.hyshmily.zeta.util.Internal;
import java.util.Arrays;
import java.util.Objects;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * One encoded transport frame: the plane tag in {@code bytes[0]}, the plane's fields behind it.
 *
 * <p>The frame is the unit a transport moves and shares. A Worker fan-out hands the same instance to
 * every session of a tenant, so the bytes are encoded once per message rather than once per
 * receiver; the transport inspects the tag and, on {@link #TAG_SYNC} fan-out, peeks the routing
 * header through {@link WireCodec#peekSyncRoute}.
 *
 * <p>The array is immutable by contract: it is created by a {@link WireCodec} encoder and never
 * written again, which is what makes it safe to share across threads.
 */
@Internal
public record WireFrame(byte[] bytes) {
  /** Tag of an App-to-Worker access report. */
  public static final byte TAG_REPORT = 1;

  /** Tag of an App-to-App cache-sync message. */
  public static final byte TAG_SYNC = 2;

  /** Tag of a Worker-to-App heat decision. */
  public static final byte TAG_DECISION = 3;

  /** Tag of a Worker-to-App liveness heartbeat. */
  public static final byte TAG_HEARTBEAT = 4;

  /**
   * Tag of a Worker-to-App snapshot of the live HOT set, sent when a downlink opens. It is what a
   * newly scaled or reconnected App needs to learn the heat it missed while it was not connected.
   */
  public static final byte TAG_HOT_SNAPSHOT = 5;

  /**
   * Tag of a Worker-to-App bundle carrying multiple non-batch frames encoded by
   * {@link WireCodec#encodeFrameBatch}.
   */
  public static final byte TAG_BATCH = 6;

  /** Tag of an App-to-Worker prefix subscription frame. */
  public static final byte TAG_SUBSCRIBE = 7;

  /** One past the highest tag; the size a tag-indexed handler table needs. */
  public static final int TAG_COUNT = 8;

  /**
   * Strongly typed plane tags carried as the first byte of every {@link WireFrame}.
   */
  public enum Tag {
    REPORT(TAG_REPORT),
    SYNC(TAG_SYNC),
    DECISION(TAG_DECISION),
    HEARTBEAT(TAG_HEARTBEAT),
    HOT_SNAPSHOT(TAG_HOT_SNAPSHOT),
    BATCH(TAG_BATCH),
    SUBSCRIBE(TAG_SUBSCRIBE);

    private final byte code;

    Tag(byte code) {
      this.code = code;
    }

    /** Returns the raw one-byte wire tag. */
    public byte code() {
      return code;
    }
  }

  /**
   * Hard ceiling on one encoded frame. A reader must bound the array it sizes before it knows
   * anything about the payload, and a configured inbound limit above this would ask the marshaller
   * to read past the stream instead of rejecting one frame.
   */
  public static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;

  /**
   * Wraps one already-encoded frame.
   *
   * @param bytes the encoded frame, at least one byte, whose first byte is a plane tag
   */
  public WireFrame {
    Objects.requireNonNull(bytes, "bytes must not be null");
    if (bytes.length == 0) {
      throw new IllegalArgumentException("a wire frame needs at least its tag byte");
    }
  }

  /**
   * Returns the plane tag.
   *
   * @return the tag, one of the {@code TAG_*} constants
   */
  public byte tag() {
    return bytes[0];
  }

  /**
   * Returns the encoded frame length.
   *
   * @return the number of bytes including the tag
   */
  public int size() {
    return bytes.length;
  }

  @Override
  public boolean equals(@Nullable Object other) {
    return this == other || (other instanceof WireFrame frame && Arrays.equals(bytes, frame.bytes));
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(bytes);
  }

  @Override
  @NonNull
  public String toString() {
    return "WireFrame[tag=" + tag() + ", size=" + bytes.length + "]";
  }
}
