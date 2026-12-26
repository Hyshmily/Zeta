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
package io.github.hyshmily.zeta.annotation;

import io.github.hyshmily.zeta.policy.HeatTrigger;
import org.jspecify.annotations.Nullable;

/**
 * Warming trigger declared on {@link ZetaCached}.
 *
 * <p>Unlike {@link HeatTrigger}, distinguishes {@link #INHERIT} (do not declare a trigger on this
 * annotation) from {@link #OFF} (explicitly disable warming for this pattern, overriding inherited
 * and global defaults).
 */
public enum WarmTrigger {
  /** Leave this trigger undeclared so ancestor patterns or global defaults apply. */
  INHERIT,
  /** Explicitly disable warming for this pattern. */
  OFF,
  /** Trigger only on local TopK admission. */
  LOCAL,
  /** Trigger only on a valid Worker cluster lease. */
  CLUSTER,
  /** Trigger on either local TopK admission or a valid Worker cluster lease. */
  ANY;

  /** Converts this trigger to a {@link HeatTrigger}, or {@code null} for {@link #INHERIT}. */
  public @Nullable HeatTrigger toHeatTrigger() {
    return switch (this) {
      case INHERIT -> null;
      case OFF -> HeatTrigger.OFF;
      case LOCAL -> HeatTrigger.LOCAL;
      case CLUSTER -> HeatTrigger.CLUSTER;
      case ANY -> HeatTrigger.ANY;
    };
  }
}
