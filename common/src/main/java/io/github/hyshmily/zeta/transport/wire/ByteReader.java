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
import java.nio.charset.StandardCharsets;
import org.jspecify.annotations.Nullable;

/**
 * A cursor over one frame's bytes, in the layout {@link ByteWriter} writes.
 *
 * <p>Reads are unchecked by design: a truncated frame runs past the array end and the resulting
 * {@link IndexOutOfBoundsException} drops the frame at the one transport guard. The single
 * structural check is a string's declared length, because that length also moves the cursor — a
 * negative or oversized value would silently misalign every field behind it instead of failing.
 */
@Internal
public final class ByteReader {

  private final byte[] buffer;
  private int position;

  /**
   * Creates a reader over one frame's array.
   *
   * @param buffer the frame bytes
   * @param offset the first byte to read
   */
  public ByteReader(byte[] buffer, int offset) {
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

  /**
   * Reads one byte.
   *
   * @return the byte, sign-extended
   */
  public byte readByte() {
    return buffer[position++];
  }

  /**
   * Reads one four-byte big-endian int.
   *
   * @return the value
   */
  public int readInt() {
    int value =
      ((buffer[position] & 0xFF) << 24) |
      ((buffer[position + 1] & 0xFF) << 16) |
      ((buffer[position + 2] & 0xFF) << 8) |
      (buffer[position + 3] & 0xFF);
    position += Integer.BYTES;
    return value;
  }

  /**
   * Reads one eight-byte big-endian long.
   *
   * @return the value
   */
  public long readLong() {
    long value =
      ((buffer[position] & 0xFFL) << 56) |
      ((buffer[position + 1] & 0xFFL) << 48) |
      ((buffer[position + 2] & 0xFFL) << 40) |
      ((buffer[position + 3] & 0xFFL) << 32) |
      ((buffer[position + 4] & 0xFFL) << 24) |
      ((buffer[position + 5] & 0xFFL) << 16) |
      ((buffer[position + 6] & 0xFFL) << 8) |
      (buffer[position + 7] & 0xFFL);
    position += Long.BYTES;
    return value;
  }

  /**
   * Reads one unsigned varint.
   *
   * @return the value
   * @throws IllegalArgumentException when the encoding is longer than an int permits
   */
  public int readVarInt() {
    int result = 0;
    for (int shift = 0; shift < Integer.SIZE; shift += 7) {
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
   * @throws IllegalArgumentException when the encoding is longer than a long permits
   */
  public long readVarLong() {
    long result = 0L;
    for (int shift = 0; shift < Long.SIZE; shift += 7) {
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

  private String readStringBytes(int length) {
    if (length < 0 || length > remaining()) {
      throw new IllegalArgumentException("Malformed string length: " + length);
    }
    String value = new String(buffer, position, length, StandardCharsets.UTF_8);
    position += length;
    return value;
  }
}
