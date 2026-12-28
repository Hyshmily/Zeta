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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins the report frame budget: an entry-count cap alone lets a long-keyed shard become a frame the
 * transport refuses whole, so every frame is also bounded by encoded bytes — header included.
 */
@DisplayName("Report frame budget")
@ZetaUnitTest
class KeyReporterFrameBudgetTest {

  private static final String APP = "my-app";

  /** Worst-case encoded size of one 100-char key plus its count, per {@code encodedEntryBytes}. */
  private static final int ENTRY_BYTES = 3 * 100 + 14;

  /** Worst-case header the budget has to reserve before the first entry. */
  private static final int HEADER_BYTES = 35 + 3 * APP.length();

  /** Entries a frame holds when every entry costs {@code entryBytes}: the budget is a ceiling. */
  private static int entriesPerFullFrame(int entryBytes) {
    return (ReportMessage.MAX_FRAME_BYTES - HEADER_BYTES) / entryBytes;
  }

  @Test
  @DisplayName("long keys are split into frames the transport accepts, and every entry is framed")
  void longKeysAreSplitIntoByteBoundedFrames() {
    String[] keys = new String[4000];
    Arrays.fill(keys, "k".repeat(100));

    List<Integer> frames = new ArrayList<>();
    int offset = 0;
    while (offset < keys.length) {
      int size = DefaultKeyReporter.frameSize(keys, offset, keys.length - offset, APP.length());
      assertThat(size).as("a frame must always make progress").isPositive();
      frames.add(size);
      offset += size;
    }

    assertThat(offset).as("every entry is addressed exactly once").isEqualTo(keys.length);
    assertThat(frames.subList(0, frames.size() - 1))
      .as("each frame stops at the byte budget, not at the entry cap")
      .allSatisfy(size -> assertThat(size).isEqualTo(entriesPerFullFrame(ENTRY_BYTES)));
  }

  /**
   * The frame the budget promises must actually encode within the transport's limit: the header
   * counted here is the one {@link WireCodec#encodeReport} writes.
   */
  @Test
  @DisplayName("a frame filled to the budget encodes within the transport's size limit")
  void aFullFrameStaysWithinTheEncodedLimit() {
    String[] keys = new String[4000];
    Arrays.fill(keys, "k".repeat(100));
    int size = DefaultKeyReporter.frameSize(keys, 0, keys.length, APP.length());

    long[] counts = new long[keys.length];
    Arrays.fill(counts, 1L);
    ReportMessage message = new ReportMessage(1L, APP, System.currentTimeMillis(), 1L, keys, counts, size);

    assertThat(WireCodec.encodeReport(message).bytes().length).isLessThanOrEqualTo(ReportMessage.MAX_FRAME_BYTES);
  }

  @Test
  @DisplayName("a key larger than the whole budget still gets a frame of its own")
  void aSingleOversizedKeyIsNotDroppedSilently() {
    String[] keys = { "x".repeat(4 * ReportMessage.MAX_FRAME_BYTES) };

    assertThat(DefaultKeyReporter.frameSize(keys, 0, 1, APP.length())).isEqualTo(1);
  }

  @Test
  @DisplayName("the frame never exceeds the entry cap the decoder accepts")
  void aFrameNeverDeclaresMoreEntriesThanTheDecoderAccepts() {
    String[] keys = new String[ReportMessage.MAX_ENTRIES + 10];
    Arrays.fill(keys, "k");

    int size = DefaultKeyReporter.frameSize(keys, 0, keys.length, APP.length());

    assertThat(size)
      .isEqualTo(entriesPerFullFrame(3 + 14))
      .isLessThanOrEqualTo(ReportMessage.MAX_ENTRIES);
  }
}
