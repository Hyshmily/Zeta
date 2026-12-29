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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import org.jspecify.annotations.Nullable;

/**
 * A cursor over one frame's bytes, in the layout {@link ByteWriter} writes.
 *
 * <p>Every bounds, truncation, varint, and string-length violation throws
 * {@link IllegalArgumentException}.
 */
@Internal
public final class ByteReader {

  private static final VarHandle BIG_ENDIAN_LONG = MethodHandles.byteArrayViewVarHandle(
    long[].class,
    ByteOrder.BIG_ENDIAN
  );

  private final byte[] buffer;
  private int position;

  /**
   * Creates a reader over one frame's array.
   *
   * @param buffer the frame bytes
   * @param offset the first byte to read
   * @throws IllegalArgumentException when {@code offset} lies outside {@code [0, buffer.length]}
   */
  public ByteReader(byte[] buffer, int offset) {
    if (offset < 0 || offset > buffer.length) {
      throw new IllegalArgumentException("Invalid reader offset: " + offset);
    }
    this.buffer = buffer;
    this.position = offset;
  }

  /**
   * Returns the unread byte count.
   *
   * @return {@code buffer.length - position}
   */
  public int remaining() {
    return buffer.length - position;
  }

  /** Returns the current cursor offset inside the backing buffer. */
  int position() {
    return position;
  }

  /** Advances the cursor by {@code count} unread bytes. */
  void skip(int count) {
    require(count);
    position += count;
  }

  /**
   * Reads one byte.
   *
   * @return the byte, sign-extended
   * @throws IllegalArgumentException when no unread byte remains
   */
  public byte readByte() {
    require(1);
    return buffer[position++];
  }

  /**
   * Reads one eight-byte big-endian long.
   *
   * @return the value
   * @throws IllegalArgumentException when fewer than eight bytes remain
   */
  public long readLong() {
    require(Long.BYTES);
    long value = (long) BIG_ENDIAN_LONG.get(buffer, position);
    position += Long.BYTES;
    return value;
  }

  /**
   * Reads one unsigned varint.
   *
   * @return the value
   * @throws IllegalArgumentException when the encoding is truncated or longer than an int permits
   */
  public int readVarInt() {
    require(1);
    byte first = buffer[position++];
    if (first >= 0) {
      return first;
    }
    int result = first & 0x7F;
    for (int shift = 7; shift < Integer.SIZE; shift += 7) {
      if (position >= buffer.length) {
        throw new IllegalArgumentException("Truncated varint");
      }
      byte next = buffer[position++];
      // The fifth group carries only four payload bits: anything above them would be shifted out of
      // the int and silently truncate the value.
      if (shift == 28 && (next & 0xF0) != 0) {
        throw new IllegalArgumentException("Malformed varint");
      }
      result |= (next & 0x7F) << shift;
      if ((next & 0x80) == 0) {
        return result;
      }
    }
    throw new IllegalArgumentException("Malformed varint");
  }

  /**
   * Reads one unsigned varlong.
   *
   * @return the value
   * @throws IllegalArgumentException when the encoding is truncated or longer than a long permits
   */
  public long readVarLong() {
    require(1);
    byte first = buffer[position++];
    if (first >= 0) {
      return first;
    }
    long result = first & 0x7FL;
    for (int shift = 7; shift < Long.SIZE; shift += 7) {
      if (position >= buffer.length) {
        throw new IllegalArgumentException("Truncated varlong");
      }
      byte next = buffer[position++];
      // The tenth group carries a single payload bit: the rest would shift past bit 63 and be lost.
      if (shift == 63 && (next & 0xFE) != 0) {
        throw new IllegalArgumentException("Malformed varlong");
      }
      result |= (long) (next & 0x7F) << shift;
      if ((next & 0x80) == 0) {
        return result;
      }
    }
    throw new IllegalArgumentException("Malformed varlong");
  }

  /**
   * Reads a non-null string.
   *
   * @return the text
   * @throws IllegalArgumentException when the declared byte length cannot fit the frame
   */
  public String readString() {
    return readStringBytes(readVarInt());
  }

  /**
   * Reads a nullable string written by {@link ByteWriter#writeNullableString(String)}.
   *
   * @return the text, or {@code null}
   * @throws IllegalArgumentException when the declared byte length cannot fit the frame
   */
  public @Nullable String readNullableString() {
    int encoded = readVarInt();
    // A negative encoding would subtract into Integer.MIN_VALUE-adjacent lengths; only a positive
    // count can describe a stored string.
    if (encoded < 0) {
      throw new IllegalArgumentException("Malformed nullable string length: " + encoded);
    }
    return encoded == 0 ? null : readStringBytes(encoded - 1);
  }

  private void require(int count) {
    if (count < 0 || position > buffer.length - count) {
      throw new IllegalArgumentException("Truncated wire frame");
    }
  }

  private String readStringBytes(int length) {
    if (length < 0 || length > remaining()) {
      throw new IllegalArgumentException("Malformed string length: " + length);
    }
    String value = new String(buffer, position, length, StandardCharsets.UTF_8);
    position += length;
    return value;
  }
}
