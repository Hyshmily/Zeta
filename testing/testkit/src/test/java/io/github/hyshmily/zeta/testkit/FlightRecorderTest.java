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
package io.github.hyshmily.zeta.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.diag.FlightRecorder;
import io.github.hyshmily.zeta.testkit.diag.FlightRecorder.Entry;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Verifies bounded wrap-around, timeline formatting, and clearing in {@link FlightRecorder}. */
@ZetaUnitTest
class FlightRecorderTest {

  @Test
  void wrapsRingBufferAtCapacityKeepingNewestEntriesInOrder() {
    FlightRecorder recorder = new FlightRecorder();
    int total = FlightRecorder.CAPACITY + 25;
    for (int i = 0; i < total; i++) {
      recorder.record("evt", "item-" + i);
    }
    List<Entry> snapshot = recorder.snapshot();
    assertThat(snapshot).hasSize(FlightRecorder.CAPACITY);
    assertThat(snapshot.get(0).seq()).isEqualTo(25L);
    assertThat(snapshot.get(0).detail()).isEqualTo("item-25");
    assertThat(snapshot.get(snapshot.size() - 1).seq()).isEqualTo(total - 1L);
    assertThat(snapshot.get(snapshot.size() - 1).detail()).isEqualTo("item-" + (total - 1));
  }

  @Test
  void formatsTimelineAndClearsState() {
    FlightRecorder recorder = new FlightRecorder();
    assertThat(recorder.formatTimeline()).contains("no flight-recorder events");

    recorder.record("gate", "arrived");
    recorder.record("gate", "released");
    assertThat(recorder.formatTimeline())
      .contains("#0 +0.000ms [gate] arrived")
      .contains("#1 +")
      .contains("[gate] released");

    recorder.clear();
    assertThat(recorder.snapshot()).isEmpty();
    recorder.record("reset", "fresh");
    assertThat(recorder.snapshot().get(0).seq()).isZero();
  }
}
