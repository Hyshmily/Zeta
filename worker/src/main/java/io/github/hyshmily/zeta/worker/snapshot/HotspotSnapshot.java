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
package io.github.hyshmily.zeta.worker.snapshot;

import io.github.hyshmily.zeta.util.Internal;
import java.util.List;

/**
 * Compact versioned JSON representation of a Worker tenant's organic HOT set.
 *
 * @param version      wire schema version (must equal {@link #VERSION})
 * @param appName      tenant identifier owning the snapshot
 * @param workerId     node id of the exporting Worker
 * @param epoch        incarnation epoch of the exporting Worker
 * @param exportedAtMs wall-clock export instant in epoch milliseconds
 * @param windowMs     effective sliding-window length of the exporting Worker
 * @param entries      top-K organic hot entries ordered by {@code windowSum} descending
 */
@Internal
public record HotspotSnapshot(
  int version,
  String appName,
  String workerId,
  long epoch,
  long exportedAtMs,
  long windowMs,
  List<Entry> entries
) {
  /** Supported snapshot JSON schema version. */
  public static final int VERSION = 1;

  /** Maximum accepted serialized snapshot payload size (4 MiB) checked prior to JSON parsing. */
  public static final int MAX_BYTES = 4 * 1024 * 1024;

  /** Snapshot export and replay validation bounds shared by configuration and HTTP overrides. */
  public static final long MIN_EXPORT_INTERVAL_MS = 10_000L;
  public static final long MIN_HOLD_MS = 1_000L;
  public static final long MAX_HOLD_MS = 86_400_000L;
  public static final int MIN_ENTRIES = 1;
  public static final int MAX_ENTRIES = 100_000;
  public static final int MIN_RATE = 1;
  public static final int MAX_RATE = 10_000;

  public HotspotSnapshot {
    entries = entries == null ? List.of() : List.copyOf(entries);
  }

  /**
   * One captured organic HOT entry.
   *
   * @param key           verbatim business cache key
   * @param windowSum     sliding-window access sum at export time
   * @param effectiveQps  estimated access rate derived from {@code windowSum} and {@code windowMs}
   * @param ruleId        rule id that owned the seat at export time
   * @param hotDurationMs elapsed monotonic duration the key held its seat
   */
  @Internal
  public record Entry(String key, long windowSum, long effectiveQps, String ruleId, long hotDurationMs) {}

  /**
   * Validated per-tenant snapshot export and replay settings shared across configuration, runtime
   * wiring, {@link HotspotReplayer}, and {@code ZetaWorkerEndpoint}.
   */
  @Internal
  public record Settings(
    boolean enabled,
    String dir,
    String epochFile,
    long exportIntervalMs,
    boolean exportOnShutdown,
    boolean replayOnStartup,
    int maxEntries,
    long maxAgeMs,
    int replayRate,
    long replayHoldMs
  ) {}
}
