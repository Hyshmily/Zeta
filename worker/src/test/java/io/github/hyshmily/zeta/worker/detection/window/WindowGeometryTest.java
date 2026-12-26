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
package io.github.hyshmily.zeta.worker.detection.window;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

/** The factory aligns the slice count and derives the effective window from it. */
@ZetaUnitTest
class WindowGeometryTest {

  @Test
  void toWindowCountRoundsUpAndSaturatesOnOverflow() {
    WindowGeometry geometry = WindowGeometry.of(1_000L, 16);

    assertThat(geometry.toWindowCount(100L)).isEqualTo(100L);
    assertThat(geometry.toWindowCount(Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void ofAlignsTheSliceCountAndKeepsTheConfiguredDuration() {
    WindowGeometry geometry = WindowGeometry.of(1_000L, 10);

    assertThat(geometry.alignedSlices()).isEqualTo(16);
    assertThat(geometry.sliceMs()).isEqualTo(62L);
    assertThat(geometry.windowMs()).isEqualTo(992L);
    assertThat(geometry.configuredMs()).isEqualTo(1_000L);
    assertThat(geometry.exact()).isFalse();
  }

  @Test
  void ofRejectsASliceCountTheRingCannotHold() {
    assertThatThrownBy(() -> WindowGeometry.of(1_000L, 0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> WindowGeometry.of(1_000L, (1 << 16) + 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> WindowGeometry.of(4L, 16))
      .as("a duration shorter than the aligned slice count would divide by zero")
      .isInstanceOf(IllegalArgumentException.class);
  }
}
