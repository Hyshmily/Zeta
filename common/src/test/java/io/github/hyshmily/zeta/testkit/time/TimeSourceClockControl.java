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
package io.github.hyshmily.zeta.testkit.time;

import io.github.hyshmily.zeta.util.TimeSource;

/** Bridges {@link VirtualClock} to {@link TimeSource}'s test-clock hooks. */
public final class TimeSourceClockControl implements ClockControl {

  @Override
  public void freeze(long wallMs, long monoMs) {
    TimeSource.freeze(wallMs, monoMs);
  }

  @Override
  public void clear() {
    TimeSource.unfreeze();
  }

  @Override
  public void reset() {
    TimeSource.resetClock();
  }
}
