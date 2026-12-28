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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.junit.jupiter.api.Test;

/** Five-level bucket cascades and multi-rotation rollover past the {@code 524,288 ms} horizon. */
@ZetaContractTest
class TimerWheelCascadeAndHorizonTest {

  private static final long LEVEL_4_SPAN_MS = 524_288L;
  private static final HotKeyRule RULE = new HotKeyRule("test", MatchType.PREFIX, "k", 0, 0, 1, 0L, 0L, 60_000L, null);
  private static final RuleBinding BINDING = Objects.requireNonNull(
    new RuleResolver(RuleSet.of(List.of(), RULE), 4, new WorkerDetectionMetrics(null)).binding(RULE.id())
  );

  private static HE entry(String key, long dueMs) {
    HE entry = new HE(key, BINDING, 0L, 1L);
    entry.nextCheckAt = dueMs;
    return entry;
  }

  @Test
  void cascadesAcrossAllFiveLevelBoundariesAtExactMilliseconds() {
    TimeSource.freeze(1L, 0L);
    try {
      long[] boundaries = {
        1L,
        63L,
        64L,
        65L,
        4_095L,
        4_096L,
        4_097L,
        131_071L,
        131_072L,
        131_073L,
        524_287L,
        524_288L,
        524_289L,
      };
      TimerWheel wheel = new TimerWheel();
      for (long due : boundaries) {
        wheel.schedule(entry("b-" + due, due));
      }
      assertThat(wheel.scheduledCount()).isEqualTo(boundaries.length);

      List<Long> fired = new ArrayList<>();
      for (long due : boundaries) {
        wheel.advance(due - 1L);
        assertThat(wheel.pollDetached()).as("entry due at %d ms must not fire early", due).isNull();

        wheel.advance(due);
        HE node = wheel.pollDetached();
        assertThat(node).as("entry due at %d ms", due).isNotNull();
        assertThat(node.nextCheckAt).isEqualTo(due);
        assertThat(wheel.pollDetached()).isNull();
        fired.add(node.nextCheckAt);
      }

      assertThat(fired).hasSize(boundaries.length);
      assertThat(wheel.scheduledCount()).isZero();
      wheel.advance(Long.MAX_VALUE);
      assertThat(wheel.pollDetached()).isNull();
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void rollsOverMultipleHorizonRotationsPast524288MsWithoutEarlyFire() {
    TimeSource.freeze(1L, 0L);
    try {
      long target = 10L * LEVEL_4_SPAN_MS + 77L;
      TimerWheel wheel = new TimerWheel();
      HE node = entry("far", target);
      wheel.schedule(node);

      for (long rotation = 1L; rotation <= 10L; rotation++) {
        wheel.advance(rotation * LEVEL_4_SPAN_MS);
        assertThat(wheel.pollDetached()).as("rotation %d must not fire early", rotation).isNull();
        assertThat(wheel.scheduledCount()).isEqualTo(1);
      }

      wheel.advance(target - 1L);
      assertThat(wheel.pollDetached()).isNull();

      wheel.advance(target);
      assertThat(wheel.pollDetached()).isSameAs(node);
      assertThat(wheel.scheduledCount()).isZero();
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void reschedulesFromBeyondHorizonDownToLevelZeroWithoutLeakingCount() {
    TimeSource.freeze(1L, 0L);
    try {
      TimerWheel wheel = new TimerWheel();
      HE node = entry("shift", 3L * LEVEL_4_SPAN_MS + 500L);
      wheel.schedule(node);
      wheel.advance(LEVEL_4_SPAN_MS);
      assertThat(wheel.pollDetached()).isNull();
      assertThat(wheel.scheduledCount()).isEqualTo(1);

      node.nextCheckAt = LEVEL_4_SPAN_MS + 12L;
      assertThat(wheel.reschedule(node)).isTrue();
      assertThat(wheel.scheduledCount()).isEqualTo(1);

      wheel.advance(LEVEL_4_SPAN_MS + 11L);
      assertThat(wheel.pollDetached()).isNull();
      wheel.advance(LEVEL_4_SPAN_MS + 12L);
      assertThat(wheel.pollDetached()).isSameAs(node);
      assertThat(wheel.scheduledCount()).isZero();
    } finally {
      TimeSource.unfreeze();
    }
  }
}
