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
import java.util.Arrays;
import org.jspecify.annotations.Nullable;

/**
 * A grow-on-demand binary writer for the wire layout: fixed-width big-endian numbers, unsigned
 * varints for lengths and counts, UTF-8 strings with a varint byte length.
 *
 * <p>One writer builds one frame and is then discarded. {@link #toByteArray()} always copies;
 * {@link #takeBytes()} returns the internal buffer when the writer was sized exactly, which is how
 * the codec encoders avoid a full-frame copy per message.
 */
@Internal
public final class ByteWriter {

  private static final VarHandle BIG_ENDIAN_LONG = MethodHandles.byteArrayViewVarHandle(
    long[].class,
    ByteOrder.BIG_ENDIAN
  );

  private byte[] buffer;
  private int position;

  /**
   * Creates a writer with room for {@code initialCapacity} bytes before the first growth.
   *
   * @param initialCapacity the initial buffer size, at least one byte
   */
  public ByteWriter(int initialCapacity) {
    this.buffer = new byte[Math.max(1, initialCapacity)];
  }

  /**
   * Writes one byte.
   *
   * @param value the byte value; only the low eight bits are written
   */
  public void writeByte(int value) {
    ensure(1);
    buffer[position++] = (byte) value;
  }

  /**
   * Copies raw bytes verbatim into the buffer.
   *
   * @param value the bytes to append, never {@code null}
   */
  public void writeBytes(byte[] value) {
    int len = value.length;
    if (len == 0) {
      return;
    }
    ensure(len);
    System.arraycopy(value, 0, buffer, position, len);
    position += len;
  }

  /**
   * Writes one eight-byte big-endian long.
   *
   * @param value the value
   */
  public void writeLong(long value) {
    ensure(Long.BYTES);
    BIG_ENDIAN_LONG.set(buffer, position, value);
    position += Long.BYTES;
  }

  /**
   * Writes one unsigned varint.
   *
   * @param value the non-negative value
   */
  public void writeVarInt(int value) {
    if ((value & ~0x7F) == 0) {
      ensure(1);
      buffer[position++] = (byte) value;
      return;
    }
    ensure(varIntSize(value));
    while ((value & ~0x7F) != 0) {
      buffer[position++] = (byte) ((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    buffer[position++] = (byte) value;
  }

  /**
   * Writes one unsigned varlong.
   *
   * @param value the non-negative value
   */
  public void writeVarLong(long value) {
    if ((value & ~0x7FL) == 0L) {
      ensure(1);
      buffer[position++] = (byte) value;
      return;
    }
    ensure(varLongSize(value));
    while ((value & ~0x7FL) != 0L) {
      buffer[position++] = (byte) (((int) value & 0x7F) | 0x80);
      value >>>= 7;
    }
    buffer[position++] = (byte) value;
  }

  /**
   * Writes a non-null string: its UTF-8 byte length as a varint, then the bytes.
   *
   * @param value the text, never {@code null}
   */
  public void writeString(String value) {
    writeStringBytes(value, 0);
  }

  /**
   * Writes a nullable string. {@code null} travels as the varint {@code 0} and a non-null value as
   * {@code length + 1}, so the two cases need no separate presence byte.
   *
   * @param value the text, or {@code null}
   */
  public void writeNullableString(@Nullable String value) {
    if (value == null) {
      writeVarInt(0);
      return;
    }
    writeStringBytes(value, 1);
  }

  /**
   * Returns the written bytes as a new array.
   *
   * @return the frame body, never the writer's internal buffer
   */
  public byte[] toByteArray() {
    return Arrays.copyOf(buffer, position);
  }

  /**
   * Returns the frame body and transfers ownership of the internal buffer to the caller: this
   * writer must not be written to again after this call.
   *
   * <p>An encoder that sized its writer exactly (using {@link #utf8Length} and the varint size
   * helpers) receives the buffer without the extra copy {@link #toByteArray()} always pays; a
   * caller that over-sized pays one trimming copy at most.
   *
   * @return the frame body, owned by the caller
   */
  public byte[] takeBytes() {
    return position == buffer.length ? buffer : Arrays.copyOf(buffer, position);
  }

  /**
   * Writes one string with a length bias, copying ASCII straight out of the {@link String} when the
   * biased length fits in a one- or two-byte varint so cache keys avoid intermediate arrays.
   *
   * @param value      the text
   * @param lengthBias {@code 0} for a plain string, {@code 1} for the nullable encoding
   */
  private void writeStringBytes(String value, int lengthBias) {
    int length = value.length();
    if (length < 0x4000 - lengthBias) {
      int biased = length + lengthBias;
      boolean oneByteLen = biased < 0x80;
      int lenBytes = oneByteLen ? 1 : 2;
      ensure(lenBytes + length);
      int lenPos = position;
      position += lenBytes;
      for (int i = 0; i < length; i++) {
        char c = value.charAt(i);
        if (c >= 0x80) {
          position = lenPos;
          writeUtf8(value, lengthBias);
          return;
        }
        buffer[position++] = (byte) c;
      }
      if (oneByteLen) {
        buffer[lenPos] = (byte) biased;
      } else {
        buffer[lenPos] = (byte) ((biased & 0x7F) | 0x80);
        buffer[lenPos + 1] = (byte) (biased >>> 7);
      }
      return;
    }
    writeUtf8(value, lengthBias);
  }

  private void writeUtf8(String value, int lengthBias) {
    int utf8Bytes = utf8Length(value);
    writeVarInt(utf8Bytes + lengthBias);
    ensure(utf8Bytes);
    int length = value.length();
    for (int i = 0; i < length; i++) {
      char c = value.charAt(i);
      if (c < 0x80) {
        buffer[position++] = (byte) c;
      } else if (c < 0x800) {
        buffer[position++] = (byte) (0xC0 | (c >>> 6));
        buffer[position++] = (byte) (0x80 | (c & 0x3F));
      } else if (Character.isSurrogate(c)) {
        if (Character.isHighSurrogate(c) && i + 1 < length && Character.isLowSurrogate(value.charAt(i + 1))) {
          int cp = Character.toCodePoint(c, value.charAt(++i));
          buffer[position++] = (byte) (0xF0 | (cp >>> 18));
          buffer[position++] = (byte) (0x80 | ((cp >>> 12) & 0x3F));
          buffer[position++] = (byte) (0x80 | ((cp >>> 6) & 0x3F));
          buffer[position++] = (byte) (0x80 | (cp & 0x3F));
        } else {
          buffer[position++] = (byte) '?';
        }
      } else {
        buffer[position++] = (byte) (0xE0 | (c >>> 12));
        buffer[position++] = (byte) (0x80 | ((c >>> 6) & 0x3F));
        buffer[position++] = (byte) (0x80 | (c & 0x3F));
      }
    }
  }

  private void ensure(int extra) {
    int required = position + extra;
    if (required > buffer.length) {
      buffer = Arrays.copyOf(buffer, Math.max(required, buffer.length << 1));
    }
  }

  /**
   * Returns the exact UTF-8 byte length of {@code value} without allocating an intermediate array.
   *
   * @param value the text, never {@code null}
   * @return UTF-8 encoded length in bytes, matching {@code value.getBytes(UTF_8).length}
   */
  public static int utf8Length(String value) {
    int len = value.length();
    int bytes = len;
    for (int i = 0; i < len; i++) {
      char c = value.charAt(i);
      if (c < 0x80) {
        continue;
      }
      if (c < 0x800) {
        bytes++;
      } else if (Character.isSurrogate(c)) {
        if (Character.isHighSurrogate(c) && i + 1 < len && Character.isLowSurrogate(value.charAt(i + 1))) {
          bytes += 2;
          i++;
        }
        // Unpaired surrogate maps to '?' (1 byte), already counted in `bytes = len`.
      } else {
        bytes += 2;
      }
    }
    return bytes;
  }

  /**
   * Returns the encoded byte length of an unsigned varint for {@code value}.
   *
   * @param value the non-negative value
   * @return 1 through 5 bytes
   */
  public static int varIntSize(int value) {
    if ((value & ~0x7F) == 0) {
      return 1;
    }
    if ((value & ~0x3FFF) == 0) {
      return 2;
    }
    if ((value & ~0x1FFFFF) == 0) {
      return 3;
    }
    if ((value & ~0xFFFFFFF) == 0) {
      return 4;
    }
    return 5;
  }

  /**
   * Returns the encoded byte length of an unsigned varlong for {@code value}.
   *
   * @param value the non-negative value
   * @return 1 through 10 bytes
   */
  public static int varLongSize(long value) {
    return value == 0L ? 1 : (70 - Long.numberOfLeadingZeros(value)) / 7;
  }

  /**
   * Returns the encoded byte length of a plain non-null string: its length varint plus its UTF-8
   * bytes.
   *
   * @param value the text, never {@code null}
   * @return the exact byte count {@link #writeString(String)} writes
   */
  public static int encodedStringSize(String value) {
    int bytes = utf8Length(value);
    return varIntSize(bytes) + bytes;
  }

  /**
   * Returns the encoded byte length of a nullable string: {@code 1} for {@code null}, otherwise the
   * length-plus-one varint plus its UTF-8 bytes.
   *
   * @param value the text, or {@code null}
   * @return the exact byte count {@link #writeNullableString(String)} writes
   */
  public static int encodedNullableStringSize(@Nullable String value) {
    if (value == null) {
      return 1;
    }
    int bytes = utf8Length(value);
    return varIntSize(bytes + 1) + bytes;
  }
}
