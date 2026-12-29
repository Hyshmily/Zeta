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
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Background warming configuration bound from the {@code zeta.warm} prefix.
 *
 * <p>Lease capacity, COOL-tombstone retention, and keep-warm window bounds are fixed or derived
 * from {@code zeta.cache.max-size}.
 */
@Internal
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "zeta.warm")
public class ZetaWarmProperties {

  /** Upper bound on cluster lease records retained by {@code HeatDirectory}. */
  public static final int MAX_CLUSTER_LEASES = 100_000;

  /** Retention of a COOL tombstone preventing stale HOT resurrection. */
  public static final long COOL_TOMBSTONE_MS = 60_000L;

  /** Minimum TTL window eligible for proactive keep-warm renewal. */
  public static final long KEEP_WARM_MIN_WINDOW_MS = 2_000L;

  /** Maximum lead time before a keep-warm deadline. */
  public static final long KEEP_WARM_LEAD_MAX_MS = 30_000L;

  /** Maximum dispersion jitter applied to cluster-triggered cold prewarms. */
  public static final long PREWARM_JITTER_MAX_MS = 30_000L;

  /** Global kill switch for prewarm and keep-warm. */
  private boolean enabled = true;

  /** Default heat signal that may prewarm a missing entry. */
  @NotNull
  private HeatTrigger prewarm = HeatTrigger.OFF;

  /** Default heat signal that may renew a resident entry before its deadline. */
  @NotNull
  private HeatTrigger keepWarm = HeatTrigger.OFF;

  /**
   * One-sided subtractive jitter ratio ({@code 0.0..0.5}) applied on top of the keep-warm safety
   * lead to disperse simultaneous renewals.
   */
  private double keepWarmJitter = 0.15d;

  /**
   * Maximum random delay ({@code [0s, 30s]}) before executing a cluster-triggered cold prewarm to
   * disperse synchronized origin load across large App fleets. {@code 0s} disables scheduling.
   */
  @NotNull
  private Duration prewarmJitter = Duration.ZERO;

  /** Operator trigger overrides keyed by key pattern; never carry a loader or TTL. */
  @Valid
  private Map<String, TriggerOverride> overrides = new LinkedHashMap<>();

  /** Validates that {@link #keepWarmJitter} is finite and within {@code [0.0, 0.5]}. */
  @JsonIgnore
  @AssertTrue(message = "zeta.warm.keep-warm-jitter must be finite and in [0.0, 0.5]")
  public boolean isKeepWarmJitterValid() {
    return Double.isFinite(keepWarmJitter) && keepWarmJitter >= 0.0d && keepWarmJitter <= 0.5d;
  }

  /** Validates that {@link #prewarmJitter} is within {@code [0s, 30s]}. */
  @JsonIgnore
  @AssertTrue(message = "zeta.warm.prewarm-jitter must be in [0s, 30s]")
  public boolean isPrewarmJitterValid() {
    if (prewarmJitter == null) {
      return false;
    }
    try {
      long ms = prewarmJitter.toMillis();
      return ms >= 0L && ms <= PREWARM_JITTER_MAX_MS;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Returns {@link #prewarmJitter} in milliseconds. */
  public long prewarmJitterMillis() {
    return prewarmJitter != null ? prewarmJitter.toMillis() : 0L;
  }

  /** One pattern's trigger override; a {@code null} field keeps the declared trigger. */
  @Getter
  @Setter
  public static class TriggerOverride {

    /** Prewarm trigger override, or {@code null} to keep the declaration. */
    private @Nullable HeatTrigger prewarm;

    /** Keep-warm trigger override, or {@code null} to keep the declaration. */
    private @Nullable HeatTrigger keepWarm;
  }
}
