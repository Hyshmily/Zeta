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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

/** Pins overflow, length, offset, and truncation checks in {@link ByteReader}. */
@ZetaUnitTest
class ByteReaderTest {

  @Test
  void readVarIntRejectsFifthByteHighBitOverflow() {
    byte[][] overflows = {
      { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x10 },
      { (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80 },
      { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x1F },
      { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF },
    };
    for (byte[] encoded : overflows) {
      ByteReader reader = new ByteReader(encoded, 0);
      assertThatThrownBy(reader::readVarInt)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Malformed varint");
    }
  }

  @Test
  void readVarIntReadsMaxPositiveAndRawAllOnesPattern() {
    ByteReader maxPositive = new ByteReader(new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x07 }, 0);
    assertThat(maxPositive.readVarInt()).isEqualTo(Integer.MAX_VALUE);
    assertThat(maxPositive.remaining()).isZero();

    ByteReader negativeOne = new ByteReader(new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F }, 0);
    assertThat(negativeOne.readVarInt()).isEqualTo(-1);
  }

  @Test
  void readVarLongRejectsTenthByteHighBitOverflow() {
    byte[][] overflows = {
      {
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        0x02,
      },
      {
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        0x02,
      },
      {
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
      },
    };
    for (byte[] encoded : overflows) {
      ByteReader reader = new ByteReader(encoded, 0);
      assertThatThrownBy(reader::readVarLong)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Malformed varlong");
    }
  }

  @Test
  void readVarLongReadsMaxPositiveNineBytesAndMinValueTenBytes() {
    ByteReader maxPositive = new ByteReader(
      new byte[] {
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        (byte) 0xFF,
        0x7F,
      },
      0
    );
    assertThat(maxPositive.readVarLong()).isEqualTo(Long.MAX_VALUE);
    assertThat(maxPositive.remaining()).isZero();

    ByteReader minValue = new ByteReader(
      new byte[] {
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        (byte) 0x80,
        0x01,
      },
      0
    );
    assertThat(minValue.readVarLong()).isEqualTo(Long.MIN_VALUE);
    assertThat(minValue.remaining()).isZero();
  }

  @Test
  void readStringRejectsNegativeAndOversizedLengths() {
    byte[] negativeLength = { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F };
    assertThatThrownBy(() -> new ByteReader(negativeLength, 0).readString())
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Malformed string length");

    assertThatThrownBy(() -> new ByteReader(new byte[] { 0x05, 'a', 'b' }, 0).readString())
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Malformed string length");
  }

  @Test
  void readNullableStringHandlesNullEmptyAndRejectsInvalidLengths() {
    assertThat(new ByteReader(new byte[] { 0x00 }, 0).readNullableString()).isNull();
    assertThat(new ByteReader(new byte[] { 0x01 }, 0).readNullableString()).isEmpty();

    byte[] negativeLength = { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x0F };
    assertThatThrownBy(() -> new ByteReader(negativeLength, 0).readNullableString())
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Malformed nullable string length");

    assertThatThrownBy(() -> new ByteReader(new byte[] { 0x04, 'a' }, 0).readNullableString())
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Malformed string length");
  }

  @Test
  void readStringReplacesInvalidUtf8WithoutMisaligningCursor() {
    ByteReader reader = new ByteReader(new byte[] { 0x02, (byte) 0xFF, (byte) 0xFE, 0x42 }, 0);

    assertThat(reader.readString()).isEqualTo("\uFFFD\uFFFD");
    assertThat(reader.readByte()).isEqualTo((byte) 0x42);
    assertThat(reader.remaining()).isZero();
  }

  @Test
  void readsRespectInitialOffsetAndThrowOnTruncation() {
    ByteReader reader = new ByteReader(new byte[] { 0x09, 0x7F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01 }, 1);
    assertThat(reader.remaining()).isEqualTo(9);
    assertThat(reader.readByte()).isEqualTo((byte) 0x7F);
    assertThat(reader.readLong()).isEqualTo(1L);
    assertThat(reader.remaining()).isZero();

    assertThatThrownBy(reader::readByte).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ByteReader(new byte[] { 0x01, 0x02 }, 0).readLong()).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new ByteReader(new byte[] { (byte) 0x80 }, 0).readVarInt()).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new ByteReader(new byte[] { 0x01 }, -1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ByteReader(new byte[] { 0x01 }, 2)).isInstanceOf(IllegalArgumentException.class);
  }
}
