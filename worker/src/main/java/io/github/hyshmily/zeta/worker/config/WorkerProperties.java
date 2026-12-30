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
package io.github.hyshmily.zeta.worker.config;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.snapshot.HotspotSnapshot;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import lombok.Data;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Configuration for the standalone HotKey Worker server under {@code zeta.worker}.
 *
 * <p>All time-based knobs are {@link Duration} values. Rule thresholds are declared in QPS and
 * converted once at startup against the effective sliding window; cooling mode is inferred from
 * whether {@code cool-after} (fixed-expire) or {@code cool-qps}/{@code cool-for} (low-QPS) is set.
 */
@Data
@Validated
@ConfigurationProperties(prefix = "zeta.worker")
public class WorkerProperties {

  /** Default promotion threshold for {@link RuleDefaults} when {@code hot-qps} is omitted. */
  public static final int DEFAULT_HOT_QPS = 1_000;

  /** Default low-QPS dwell duration when {@code cool-for} is omitted. */
  public static final Duration DEFAULT_COOL_FOR = Duration.ofSeconds(30);

  /** Default sliding-window duration. */
  public static final Duration DEFAULT_WINDOW = Duration.ofSeconds(1);

  /** Default heartbeat cadence. */
  public static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(1);

  /** Minimum supported window and heartbeat interval in milliseconds. */
  public static final long MIN_INTERVAL_MS = 100L;

  /** Snapshot interval, age, rate, entry, and hold bounds. */
  public static final long MIN_EXPORT_INTERVAL_MS = HotspotSnapshot.MIN_EXPORT_INTERVAL_MS;
  public static final long MIN_REPLAY_HOLD_MS = HotspotSnapshot.MIN_HOLD_MS;
  public static final long MAX_REPLAY_HOLD_MS = HotspotSnapshot.MAX_HOLD_MS;
  public static final int MIN_SNAPSHOT_ENTRIES = HotspotSnapshot.MIN_ENTRIES;
  public static final int MAX_SNAPSHOT_ENTRIES = HotspotSnapshot.MAX_ENTRIES;
  public static final int MIN_REPLAY_RATE = HotspotSnapshot.MIN_RATE;
  public static final int MAX_REPLAY_RATE = HotspotSnapshot.MAX_RATE;

  /** Allowed tenant identifier syntax, matching {@code ZetaAppProperties}. */
  static final Pattern TENANT_KEY_PATTERN = Pattern.compile("^[A-Za-z0-9_-]+$");

  /** Whether this process runs as a standalone Worker. */
  private boolean enabled = false;

  /**
   * Explicit Worker node id stamped on decisions and heartbeats and used in the default epoch file
   * name. When blank, {@code INSTANCE_ID} and then non-ephemeral {@code HOSTNAME} are tried before
   * generating a random id.
   */
  @NotNull
  private String nodeId = "";

  /**
   * File path persisting the Worker epoch across restarts. Empty defaults to
   * {@code ${java.io.tmpdir}/zeta-epoch-<workerId>}.
   */
  @NotNull
  private String epochFile = "";

  /**
   * Path to a reloadable YAML rules file. When set explicitly and the file exists, its rules,
   * {@code auth-tokens}, and {@code allowed-client-identities} are loaded at startup and watched
   * for live reloads; blank falls back to {@code spring.config.additional-location}.
   */
  @NotNull
  private String rulesFile = "";

  /**
   * Soft admission cap on distinct keys in the sliding-window table: {@code 0} auto-sizes from 30%
   * of max heap clamped to {@code [10_000, 1_000_000]}, {@code > 0} sets an explicit cap, and
   * {@code -1} disables the cap.
   */
  @Min(-1)
  private int maxTrackedKeys = 0;

  /** Maximum number of keys holding a HOT seat concurrently. */
  @Min(1)
  private int maxHotKeys = 10_000;

  /** When {@code false}, reports are dropped and counted without evaluating the detection pipeline. */
  private boolean detectionEnabled = true;

  /** Sliding-window duration shared by all detection rules; must be {@code >= 100ms}. */
  @NotNull
  private Duration window = DEFAULT_WINDOW;

  /** Interval between Worker heartbeats; must be {@code >= 100ms}. */
  @NotNull
  private Duration heartbeatInterval = DEFAULT_HEARTBEAT_INTERVAL;

  /** Delay before shutting down Worker ingest so load balancers can drain traffic; must be {@code >= 0}. */
  @NotNull
  private Duration shutdownDrainDelay = Duration.ZERO;

  /**
   * Join warm-up duration before promoting keys or sending {@code ACTIVE} heartbeats. {@code null}
   * defaults to {@code 2 × effective window}; {@code 0s} disables warm-up.
   */
  private @Nullable Duration warmupDuration;

  /** Sustained per-lane decision broadcast rates in decisions per second. */
  @Valid
  @NotNull
  private final BroadcastRate broadcastRate = new BroadcastRate();

  /** Optional hotspot memory snapshot persistence and paced replay defaults. */
  @Valid
  @NotNull
  private final Snapshot snapshot = new Snapshot();

  /** Default rule applied to keys unmatched by {@link #rules}. */
  @Valid
  @NotNull
  private final RuleDefaults defaults = new RuleDefaults();

  /** Ordered detection rules; precedence is computed once at startup. */
  @Valid
  @NotNull
  private List<RuleSpec> rules = new ArrayList<>();

  /**
   * Optional per-tenant configuration overrides keyed by {@code zeta.app-name}. When non-empty,
   * top-level {@code zeta.app-name} must remain its default value and unset fields in each entry
   * inherit from top-level {@code zeta.worker.*}, {@code zeta.transport.auth-tokens}, and
   * {@code zeta.transport.tls.allowed-client-identities}.
   */
  @Valid
  @NotNull
  private Map<String, TenantSpec> tenants = new LinkedHashMap<>();

  /** Validates {@link #window} is at least {@link #MIN_INTERVAL_MS}. */
  @JsonIgnore
  @AssertTrue(message = "zeta.worker.window must be >= 100ms")
  public boolean isWindowValid() {
    return isAtLeast(window, MIN_INTERVAL_MS);
  }

  /** Validates {@link #heartbeatInterval} is at least {@link #MIN_INTERVAL_MS}. */
  @JsonIgnore
  @AssertTrue(message = "zeta.worker.heartbeat-interval must be >= 100ms")
  public boolean isHeartbeatIntervalValid() {
    return isAtLeast(heartbeatInterval, MIN_INTERVAL_MS);
  }

  /** Validates {@link #shutdownDrainDelay} is non-negative and fits in milliseconds. */
  @JsonIgnore
  @AssertTrue(message = "zeta.worker.shutdown-drain-delay must be >= 0")
  public boolean isShutdownDrainDelayValid() {
    return isNonNegative(shutdownDrainDelay);
  }

  /** Validates {@link #warmupDuration} is unset, {@code 0}, or positive and fits in milliseconds. */
  @JsonIgnore
  @AssertTrue(message = "zeta.worker.warmup-duration must be >= 0")
  public boolean isWarmupDurationValid() {
    return warmupDuration == null || isNonNegative(warmupDuration);
  }

  /** Validates tenant keys match {@code ^[A-Za-z0-9_-]+$}, specs are non-null, and overrides are valid. */
  @JsonIgnore
  @AssertTrue(
    message = "zeta.worker.tenants keys must match ^[A-Za-z0-9_-]+$, entries must be non-null, tenant window must be >= 100ms, tenant warmup-duration must be >= 0, tenant auth-tokens must contain no null/blank entries, and tenant allowed-client-identities must use valid identity patterns"
  )
  public boolean isTenantsValid() {
    if (tenants == null) {
      return false;
    }
    for (Map.Entry<String, TenantSpec> entry : tenants.entrySet()) {
      String key = entry.getKey();
      TenantSpec spec = entry.getValue();
      if (key == null || key.isBlank() || !TENANT_KEY_PATTERN.matcher(key).matches() || spec == null) {
        return false;
      }
      if (spec.getWindow() != null && !isAtLeast(spec.getWindow(), MIN_INTERVAL_MS)) {
        return false;
      }
      if (spec.getWarmupDuration() != null && !isNonNegative(spec.getWarmupDuration())) {
        return false;
      }
      if (spec.getAuthTokens() != null && !TransportProperties.areAuthTokensValid(spec.getAuthTokens())) {
        return false;
      }
      if (
        spec.getAllowedClientIdentities() != null &&
        !TransportProperties.areAllowedClientIdentitiesValid(spec.getAllowedClientIdentities())
      ) {
        return false;
      }
      if (spec.getSnapshot() != null && !spec.getSnapshot().isDurationsValid()) {
        return false;
      }
    }
    return true;
  }

  /** Returns {@link #heartbeatInterval} in milliseconds. */
  public long heartbeatIntervalMillis() {
    return heartbeatInterval != null ? heartbeatInterval.toMillis() : DEFAULT_HEARTBEAT_INTERVAL.toMillis();
  }

  /** Returns {@link #shutdownDrainDelay} in milliseconds. */
  public long shutdownDrainDelayMillis() {
    return shutdownDrainDelay != null ? shutdownDrainDelay.toMillis() : 0L;
  }

  private static boolean isNonNegative(@Nullable Duration duration) {
    return duration != null && !duration.isNegative() && isAtLeast(duration, 0L);
  }

  private static boolean isAtLeast(@Nullable Duration duration, long minMs) {
    if (duration == null) {
      return false;
    }
    try {
      return duration.toMillis() >= minMs;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /** Sustained broadcast rate limits for the HOT and COOL decision lanes. */
  @Data
  public static class BroadcastRate {

    /** Sustained HOT decisions sent per second. */
    @Min(1)
    private int hot = 5_000;

    /** Sustained COOL decisions sent per second. */
    @Min(1)
    private int cool = 5_000;
  }

  /**
   * Default detection rule. Omitting {@code hot-qps} defaults to {@link #DEFAULT_HOT_QPS};
   * omitting {@code cool-after} selects low-QPS cooling with {@code cool-qps = max(1, hotQps / 10)}
   * and {@code cool-for = 30s}. Setting {@code cool-after} selects fixed-expire cooling and may not
   * be combined with {@code cool-qps} or {@code cool-for}. {@code hot-share} optionally adds a
   * relative traffic share in {@code (0.0, 1.0]} and {@code surge-ratio} optionally adds a prior
   * EWMA window surge multiplier {@code > 1.0}, both with {@code hot-qps} as their absolute floor.
   */
  @Data
  public static class RuleDefaults {

    private @Nullable Integer hotQps;

    /** Relative traffic share in {@code (0.0, 1.0]} requiring {@code hot-qps} floor; null disables share mode. */
    private @Nullable Double hotShare;

    /** Minimum ratio against the key's prior EWMA window baseline ({@code > 1.0}); null disables surge mode. */
    private @Nullable Double surgeRatio;

    private @Nullable Integer coolQps;

    private @Nullable Duration coolFor;

    private @Nullable Duration coolAfter;
  }

  /**
   * One explicit detection rule. {@code match} uses the unified grammar: {@code regex:<pattern>}
   * for regex, {@code <prefix>*} (single trailing {@code *}) for prefix, and anything else for
   * exact match. {@code hot-qps} is required; cooling mode follows the same inference as
   * {@link RuleDefaults}. {@code hot-share} and {@code surge-ratio} apply only to the rule that
   * declares them.
   */
  @Data
  public static class RuleSpec {

    private @Nullable String id;

    private @Nullable String match;

    /** Higher value wins ahead of match specificity. */
    private int priority;

    private @Nullable Integer hotQps;

    /** Relative traffic share in {@code (0.0, 1.0]} requiring {@code hot-qps} floor; null disables share mode. */
    private @Nullable Double hotShare;

    /** Minimum ratio against the key's prior EWMA window baseline ({@code > 1.0}); null disables surge mode. */
    private @Nullable Double surgeRatio;

    private @Nullable Integer coolQps;

    private @Nullable Duration coolFor;

    private @Nullable Duration coolAfter;

    /** Evaluation plane ({@code ACTIVE} or {@code SHADOW}); defaults to {@code ACTIVE}. */
    @NotNull
    private HotKeyRule.Mode mode = HotKeyRule.Mode.ACTIVE;
  }

  /** Snapshot persistence and predictive replay settings under {@code zeta.worker.snapshot}. */
  @Data
  public static class Snapshot {

    /** Enables automated periodic/shutdown disk export and startup replay file loading. */
    private boolean enabled = false;

    /** Snapshot directory; blank derives the normalized {@code epoch-file} parent or {@code java.io.tmpdir}. */
    @NotNull
    private String dir = "";

    /** Periodic export interval ({@code 0} disables; positive values must be {@code >= 10s}). */
    @NotNull
    private Duration exportInterval = Duration.ofMinutes(5);

    /** Writes a best-effort snapshot during graceful shutdown after emitting {@code DRAINING} heartbeats. */
    private boolean exportOnShutdown = true;

    /** Automatically replays the persisted snapshot once active with at least one connected App session. */
    private boolean replayOnStartup = false;

    /** Maximum top-K entries retained per snapshot ({@code [1, 100000]}). */
    @Min(MIN_SNAPSHOT_ENTRIES)
    @Max(MAX_SNAPSHOT_ENTRIES)
    private int maxEntries = 1_000;

    /** Maximum snapshot age accepted by replay ({@code >= 0}). */
    @NotNull
    private Duration maxAge = Duration.ofHours(24);

    /** Sustained replay promotion rate in keys per second ({@code [1, 10000]}). */
    @Min(MIN_REPLAY_RATE)
    @Max(MAX_REPLAY_RATE)
    private int replayRate = 50;

    /** Duration a replayed key stays in {@code REPLAY_HOLD} before graduating or expiring ({@code [1s, 24h]}). */
    @NotNull
    private Duration replayHold = Duration.ofMinutes(5);

    @JsonIgnore
    @AssertTrue(message = "zeta.worker.snapshot.export-interval must be 0 or >= 10s")
    public boolean isExportIntervalValid() {
      return isZeroOrAtLeast(exportInterval, MIN_EXPORT_INTERVAL_MS);
    }

    @JsonIgnore
    @AssertTrue(message = "zeta.worker.snapshot.max-age must be >= 0")
    public boolean isMaxAgeValid() {
      return isAtLeast(maxAge, 0L);
    }

    @JsonIgnore
    @AssertTrue(message = "zeta.worker.snapshot.replay-hold must be in [1s, 24h]")
    public boolean isReplayHoldValid() {
      return isBetween(replayHold, MIN_REPLAY_HOLD_MS, MAX_REPLAY_HOLD_MS);
    }
  }

  /** Nullable per-tenant snapshot override block inheriting unset fields from {@code zeta.worker.snapshot.*}. */
  @Data
  public static class SnapshotOverride {

    private @Nullable Boolean enabled;

    private @Nullable String dir;

    private @Nullable Duration exportInterval;

    private @Nullable Boolean exportOnShutdown;

    private @Nullable Boolean replayOnStartup;

    @Min(MIN_SNAPSHOT_ENTRIES)
    @Max(MAX_SNAPSHOT_ENTRIES)
    private @Nullable Integer maxEntries;

    private @Nullable Duration maxAge;

    @Min(MIN_REPLAY_RATE)
    @Max(MAX_REPLAY_RATE)
    private @Nullable Integer replayRate;

    private @Nullable Duration replayHold;

    @JsonIgnore
    boolean isDurationsValid() {
      if (exportInterval != null && !isZeroOrAtLeast(exportInterval, MIN_EXPORT_INTERVAL_MS)) {
        return false;
      }
      if (maxAge != null && !isAtLeast(maxAge, 0L)) {
        return false;
      }
      return replayHold == null || isBetween(replayHold, MIN_REPLAY_HOLD_MS, MAX_REPLAY_HOLD_MS);
    }
  }

  private static boolean isZeroOrAtLeast(@Nullable Duration duration, long minPositiveMs) {
    if (duration == null) {
      return false;
    }
    try {
      long ms = duration.toMillis();
      return ms == 0L || ms >= minPositiveMs;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  private static boolean isBetween(@Nullable Duration duration, long minMs, long maxMs) {
    if (duration == null) {
      return false;
    }
    try {
      long ms = duration.toMillis();
      return ms >= minMs && ms <= maxMs;
    } catch (ArithmeticException e) {
      return false;
    }
  }

  /**
   * Per-tenant override block under {@code zeta.worker.tenants.<appName>}. Every unset ({@code null})
   * field inherits from top-level {@code zeta.worker.*}, {@code zeta.transport.auth-tokens}, or
   * {@code zeta.transport.tls.allowed-client-identities}.
   */
  @Data
  public static class TenantSpec {

    private @Nullable List<String> authTokens;

    private @Nullable List<String> allowedClientIdentities;

    private @Nullable String rulesFile;

    @Min(-1)
    private @Nullable Integer maxTrackedKeys;

    @Min(1)
    private @Nullable Integer maxHotKeys;

    private @Nullable Boolean detectionEnabled;

    private @Nullable Duration window;

    private @Nullable Duration warmupDuration;

    @Valid
    private @Nullable BroadcastRate broadcastRate;

    @Valid
    private @Nullable SnapshotOverride snapshot;

    @Valid
    private @Nullable RuleDefaults defaults;

    @Valid
    private @Nullable List<RuleSpec> rules;
  }
}
