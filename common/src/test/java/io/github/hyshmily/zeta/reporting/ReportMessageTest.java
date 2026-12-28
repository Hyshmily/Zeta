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
package io.github.hyshmily.zeta.reporting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

/** Pins the parallel-array contract: {@code size} addresses both arrays and nothing else. */
@ZetaUnitTest
class ReportMessageTest {

  @Test
  void exposesTheValidPrefixOfBothArrays() {
    ReportMessage message = new ReportMessage(
      0L,
      "app1",
      1000L,
      0L,
      new String[] { "key1", "key2" },
      new long[] { 5L, 3L },
      2
    );

    assertThat(message.appName()).isEqualTo("app1");
    assertThat(message.timestamp()).isEqualTo(1000L);
    assertThat(message.keys()).containsExactly("key1", "key2");
    assertThat(message.counts()).containsExactly(5L, 3L);
    assertThat(message.size()).isEqualTo(2);
  }

  @Test
  void anEmptyBatchIsValid() {
    ReportMessage message = new ReportMessage(0L, "app1", 1000L, 0L, new String[0], new long[0], 0);

    assertThat(message.size()).isZero();
    assertThat(message.keys()).isEmpty();
    assertThat(message.counts()).isEmpty();
  }

  @Test
  void aLargerBackingArrayIsAllowedBecauseTheReporterGrowsByDoubling() {
    ReportMessage message = new ReportMessage(
      0L,
      "app1",
      1000L,
      0L,
      new String[] { "key1", null },
      new long[] { 5L, 0L },
      1
    );

    assertThat(message.size()).isEqualTo(1);
  }

  @Test
  void aSizeBeyondEitherArrayIsRejectedAtConstruction() {
    assertThatThrownBy(() -> new ReportMessage(0L, "app", 1L, 0L, new String[1], new long[2], 2))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("size 2");
    assertThatThrownBy(() -> new ReportMessage(0L, "app", 1L, 0L, new String[2], new long[1], 2))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("size 2");
  }

  @Test
  void nullArraysAndANullAppNameAreRejected() {
    assertThatThrownBy(() -> new ReportMessage(0L, null, 1L, 0L, new String[0], new long[0], 0)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> new ReportMessage(0L, "app", 1L, 0L, null, new long[0], 0)).isInstanceOf(
      NullPointerException.class
    );
    assertThatThrownBy(() -> new ReportMessage(0L, "app", 1L, 0L, new String[0], null, 0)).isInstanceOf(
      NullPointerException.class
    );
  }

  @Test
  void aNegativeTimestampIsAcceptedBecauseTheWorkerOwnsTheStalenessPolicy() {
    ReportMessage message = new ReportMessage(0L, "app", -1L, 0L, new String[0], new long[0], 0);

    assertThat(message.timestamp()).isNegative();
  }

  @Test
  void aVeryLongAppNameIsAccepted() {
    String longName = "a".repeat(10_000);
    ReportMessage message = new ReportMessage(0L, longName, 1L, 0L, new String[0], new long[0], 0);

    assertThat(message.appName()).isEqualTo(longName);
  }
}
