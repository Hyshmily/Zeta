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
package io.github.hyshmily.zeta.autoconfigure;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Local hot-key detector configuration bound from the {@code zeta.detector} prefix.
 *
 * <p>HeavyKeeper sketch geometry and maintenance scheduling are fixed internal defaults.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.detector")
public class ZetaDetectorProperties {

  /** Fixed Count-Min Sketch width (columns). */
  public static final int WIDTH = 65_536;

  /** Fixed Count-Min Sketch depth (hash rows). */
  public static final int DEPTH = 5;

  /** Fixed exponential collision-decay base. */
  public static final double DECAY = 0.92;

  /** Fixed number of sliding windows per sketch slot. */
  public static final int SKETCH_WINDOW_COUNT = 4;

  /** Fixed expelled-key queue capacity. */
  public static final int EXPELLED_QUEUE_CAPACITY = 10_000;

  /** Number of top hot keys to track. */
  @Min(1)
  private int topK = 100;

  /** Minimum access count before a key is considered hot. */
  @Min(1)
  private int minCount = 10;

  /** Maximum elapsed time between two sketch ingests on the shared access counter. */
  @NotNull
  private Duration interval = Duration.ofMillis(500);

  /** Returns the configured sketch-ingest cadence in milliseconds. */
  public long intervalMillis() {
    return interval != null ? interval.toMillis() : 500L;
  }

  /** Validates that the sketch-ingest cadence is at least one millisecond. */
  @JsonIgnore
  @AssertTrue(message = "zeta.detector.interval must be >= 1ms")
  public boolean isIntervalValid() {
    if (interval == null) {
      return false;
    }
    try {
      return interval.toMillis() >= 1L;
    } catch (ArithmeticException e) {
      return false;
    }
  }
}
