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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Round-trip, sizing, UTF-8, and buffer-growth tests for {@link ByteWriter}. */
@ZetaUnitTest
class ByteWriterTest {

  @Test
  void varIntBoundariesRoundTripAndMatchReportedSize() {
    int[] values = {
      0,
      1,
      127,
      128,
      (1 << 14) - 1,
      1 << 14,
      (1 << 21) - 1,
      1 << 21,
      (1 << 28) - 1,
      1 << 28,
      Integer.MAX_VALUE,
      Integer.MIN_VALUE,
    };
    for (int value : values) {
      ByteWriter writer = new ByteWriter(0);
      writer.writeVarInt(value);
      byte[] bytes = writer.takeBytes();

      assertThat(bytes.length).as("varIntSize(%d)", value).isEqualTo(ByteWriter.varIntSize(value));
      ByteReader reader = new ByteReader(bytes, 0);
      assertThat(reader.readVarInt()).as("round-trip %d", value).isEqualTo(value);
      assertThat(reader.remaining()).isZero();
    }
  }

  @Test
  void varLongBoundariesRoundTripAndMatchReportedSize() {
    long[] values = {
      0L,
      1L,
      127L,
      128L,
      (1L << 14) - 1L,
      1L << 14,
      (1L << 21) - 1L,
      1L << 21,
      (1L << 28) - 1L,
      1L << 28,
      (1L << 35) - 1L,
      1L << 35,
      (1L << 42) - 1L,
      1L << 42,
      (1L << 49) - 1L,
      1L << 49,
      (1L << 56) - 1L,
      1L << 56,
      Long.MAX_VALUE,
      Long.MIN_VALUE,
      -1L,
    };
    for (long value : values) {
      ByteWriter writer = new ByteWriter(1);
      writer.writeVarLong(value);
      byte[] bytes = writer.takeBytes();

      assertThat(bytes.length).as("varLongSize(%d)", value).isEqualTo(ByteWriter.varLongSize(value));
      ByteReader reader = new ByteReader(bytes, 0);
      assertThat(reader.readVarLong()).as("round-trip %d", value).isEqualTo(value);
      assertThat(reader.remaining()).isZero();
    }
  }

  @Test
  void fixedWidthByteAndLongRoundTripInBigEndianOrder() {
    long[] values = { 0L, 1L, -1L, Long.MAX_VALUE, Long.MIN_VALUE, 0x0102030405060708L };
    ByteWriter writer = new ByteWriter(1);
    writer.writeByte(0x1AB);
    for (long value : values) {
      writer.writeLong(value);
    }
    byte[] bytes = writer.takeBytes();

    assertThat(bytes[0]).isEqualTo((byte) 0xAB);
    ByteReader reader = new ByteReader(bytes, 1);
    for (long expected : values) {
      assertThat(reader.readLong()).isEqualTo(expected);
    }
    assertThat(reader.remaining()).isZero();
  }

  @Test
  void stringsMatchUtf8LengthAndHandleMultibyteSurrogatesAndFastPathBoundary() {
    String[] samples = {
      "",
      "ascii",
      "a".repeat(126),
      "a".repeat(127),
      "a".repeat(128),
      "a".repeat(16382),
      "a".repeat(16383),
      "a".repeat(16384),
      "café-naïve-Δ",
      "热点缓存key:42",
      "fire-\uD83D\uDD25-rocket-\uD83D\uDE80",
      "mix-" + "x".repeat(125) + "中",
      "mix-" + "x".repeat(200) + "中",
    };
    for (String sample : samples) {
      assertThat(ByteWriter.utf8Length(sample)).isEqualTo(sample.getBytes(StandardCharsets.UTF_8).length);

      ByteWriter plain = new ByteWriter(1);
      plain.writeString(sample);
      byte[] plainBytes = plain.takeBytes();
      assertThat(plainBytes).hasSize(ByteWriter.encodedStringSize(sample));
      assertThat(new ByteReader(plainBytes, 0).readString()).isEqualTo(sample);

      ByteWriter nullable = new ByteWriter(1);
      nullable.writeNullableString(sample);
      byte[] nullableBytes = nullable.takeBytes();
      assertThat(nullableBytes).hasSize(ByteWriter.encodedNullableStringSize(sample));
      assertThat(new ByteReader(nullableBytes, 0).readNullableString()).isEqualTo(sample);
    }

    String unpaired = "a\uD83Db\uDD25c";
    assertThat(ByteWriter.utf8Length(unpaired)).isEqualTo(unpaired.getBytes(StandardCharsets.UTF_8).length);
    ByteWriter writer = new ByteWriter(1);
    writer.writeString(unpaired);
    assertThat(new ByteReader(writer.takeBytes(), 0).readString()).isEqualTo("a?b?c");
  }

  @Test
  void nullableStringEncodesNullAsSingleZeroByte() {
    ByteWriter writer = new ByteWriter(4);
    writer.writeNullableString(null);
    byte[] bytes = writer.takeBytes();

    assertThat(ByteWriter.encodedNullableStringSize(null)).isOne();
    assertThat(bytes).containsExactly((byte) 0);
    assertThat(new ByteReader(bytes, 0).readNullableString()).isNull();
  }

  @Test
  void bufferGrowsFromTinyCapacityAndDistinguishesToByteArrayFromTakeBytes() {
    ByteWriter writer = new ByteWriter(1);
    String longText = "zeta-".repeat(200);
    writer.writeString(longText);

    byte[] copy1 = writer.toByteArray();
    byte[] copy2 = writer.toByteArray();
    assertThat(copy1).isNotSameAs(copy2).containsExactly(copy2);

    byte[] taken = writer.takeBytes();
    assertThat(taken).containsExactly(copy1);
    assertThat(new ByteReader(taken, 0).readString()).isEqualTo(longText);
  }
}
