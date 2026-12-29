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
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * Service boundary backing {@code GET/POST /actuator/zeta/snapshot}.
 *
 * <p>{@link #status()} exposes metadata and replay progress only and never emits raw business keys.
 * Portable snapshot JSON leaves the Worker only through authenticated {@code action=export} calls
 * when {@code includeEntries=true}.
 */
@Internal
public final class SnapshotAdmin {

  private final HotspotReplayer replayer;
  private final HotKeyRegistry registry;
  private final SnapshotSettings snap;
  private final SnapshotStore store;
  private final String appName;

  public SnapshotAdmin(
    String appName,
    SnapshotStore store,
    HotspotReplayer replayer,
    HotKeyRegistry registry,
    SnapshotSettings snapshotSettings
  ) {
    this.snap = snapshotSettings;
    this.store = store;
    this.appName = appName;
    this.replayer = replayer;
    this.registry = registry;
  }

  /** Returns redacted snapshot metadata and active/last replay progress. */
  public Map<String, Object> status() {
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("appName", appName);
    view.put("enabled", store.isFileEnabled());
    view.put("path", store.isFileEnabled() ? store.filePath().toString() : null);
    view.put("fileExists", store.isFileEnabled() && store.fileExists());
    view.put("fileSizeBytes", store.isFileEnabled() ? store.fileSizeBytes() : 0L);
    view.put("exportIntervalMs", snap.exportIntervalMs());
    view.put("exportOnShutdown", snap.exportOnShutdown());
    view.put("replayOnStartup", snap.replayOnStartup());
    view.put("maxEntries", store.maxEntries());
    view.put("maxAgeMs", snap.maxAgeMs());
    view.put("replayRate", snap.replayRate());
    view.put("replayHoldMs", snap.replayHoldMs());
    view.put("lastExport", toExportView(store.lastExport()));
    view.put("replayActive", replayer.isActive());
    view.put("replayQueued", replayer.queued());
    view.put("replayHolding", registry.replayHoldCount());
    view.put("lastReplay", toReplayView(replayer.status()));
    return view;
  }

  /**
   * Executes an authenticated {@code export}, {@code import}, {@code replay}, or {@code cancel}
   * action. {@code includeEntries} applies to {@code export}; {@code payload} applies only to
   * {@code import} and {@code replay}.
   */
  public Map<String, Object> operate(
    @Nullable String action,
    @Nullable Boolean includeEntries,
    @Nullable Map<String, Object> payload
  ) {
    if (action == null || action.isBlank()) {
      throw new IllegalArgumentException("action is required (export, import, replay, cancel)");
    }
    return switch (action.trim()) {
      case "export" -> exportAction(includeEntries);
      case "import" -> importAction(payload);
      case "replay" -> replayAction(payload);
      case "cancel" -> cancelAction();
      default -> throw new IllegalArgumentException(
        "Unsupported snapshot action '" + action + "' (expected export, import, replay, or cancel)"
      );
    };
  }

  private Map<String, Object> exportAction(@Nullable Boolean includeEntries) {
    boolean include = Boolean.TRUE.equals(includeEntries);
    HotspotSnapshot snapshot = store.exportToFile(false);

    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "export");
    response.put("persisted", store.isFileEnabled());
    response.put("path", store.isFileEnabled() ? store.filePath().toString() : null);
    response.put("version", snapshot.version());
    response.put("workerId", snapshot.workerId());
    response.put("epoch", snapshot.epoch());
    response.put("exportedAtMs", snapshot.exportedAtMs());
    response.put("windowMs", snapshot.windowMs());
    response.put("entryCount", snapshot.entries().size());
    if (include) {
      response.put("snapshot", snapshot);
    }
    return response;
  }

  private Map<String, Object> importAction(@Nullable Map<String, Object> payload) {
    if (payload == null || !payload.containsKey("snapshot")) {
      throw new IllegalArgumentException("payload.snapshot is required for action=import");
    }
    HotspotReplayer.ReplayOptions options = parseOptions(payload);
    boolean triggerReplay = booleanOption(payload, "replay", false);
    int parseLimit = parseLimit(options, triggerReplay);
    HotspotSnapshot snapshot = store.parseAndValidate(payload.get("snapshot"), parseLimit);
    boolean persisted = store.saveImported(snapshot);

    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "import");
    response.put("persisted", persisted);
    response.put("path", persisted ? store.filePath().toString() : null);
    response.put("entryCount", snapshot.entries().size());
    response.put("exportedAtMs", snapshot.exportedAtMs());
    response.put("replayed", triggerReplay);
    if (triggerReplay) {
      response.put("replay", toStartView(replayer.startReplay(snapshot, options)));
    }
    return response;
  }

  private Map<String, Object> replayAction(@Nullable Map<String, Object> payload) {
    HotspotReplayer.ReplayOptions options = parseOptions(payload);
    int parseLimit = parseLimit(options, true);
    HotspotSnapshot snapshot;
    if (payload != null && payload.containsKey("snapshot")) {
      snapshot = store.parseAndValidate(payload.get("snapshot"), parseLimit);
    } else {
      snapshot = store.readFromFile(parseLimit);
      if (snapshot == null) {
        throw new IllegalArgumentException("No snapshot file found at " + store.filePath());
      }
    }

    HotspotReplayer.StartResult result = replayer.startReplay(snapshot, options);
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "replay");
    response.putAll(toStartView(result));
    return response;
  }

  private Map<String, Object> cancelAction() {
    Map<String, Object> response = new LinkedHashMap<>();
    response.put("appName", appName);
    response.put("action", "cancel");
    response.put("cancelled", replayer.cancel());
    return response;
  }

  private int parseLimit(HotspotReplayer.ReplayOptions options, boolean forReplay) {
    if (forReplay && options.clusterNodes() != null && !options.clusterNodes().isEmpty()) {
      return HotspotReplayer.MAX_ENTRIES;
    }
    return options.maxEntries() != null ? options.maxEntries() : store.maxEntries();
  }

  private static HotspotReplayer.ReplayOptions parseOptions(@Nullable Map<String, Object> payload) {
    if (payload == null) {
      return HotspotReplayer.ReplayOptions.DEFAULTS;
    }
    String pattern = stringOption(payload, "pattern");
    Integer keysPerSecond = integerOption(payload, "keysPerSecond");
    Long maxAgeMs = longOption(payload, "maxAgeMs");
    Long holdMs = longOption(payload, "holdMs");
    Integer maxEntries = integerOption(payload, "maxEntries");
    List<String> clusterNodes = stringListOption(payload, "clusterNodes");
    Integer virtualNodes = integerOption(payload, "virtualNodes");
    return new HotspotReplayer.ReplayOptions(
      pattern,
      keysPerSecond,
      maxAgeMs,
      holdMs,
      maxEntries,
      clusterNodes,
      virtualNodes
    );
  }

  private static @Nullable Map<String, Object> toExportView(SnapshotStore.@Nullable ExportStatus status) {
    if (status == null) {
      return null;
    }
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("outcome", status.outcome());
    view.put("entries", status.entries());
    view.put("exportedAtMs", status.exportedAtMs());
    view.put("persisted", status.persisted());
    view.put("error", status.error());
    return view;
  }

  private static @Nullable Map<String, Object> toReplayView(HotspotReplayer.@Nullable ReplaySummary summary) {
    if (summary == null) {
      return null;
    }
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("id", summary.id());
    view.put("state", summary.state());
    view.put("reason", summary.reason());
    view.put("totalCandidates", summary.totalCandidates());
    view.put("promoted", summary.promoted());
    view.put("alreadyHot", summary.alreadyHot());
    view.put("unowned", summary.unowned());
    view.put("filtered", summary.filtered());
    view.put("unsubscribed", summary.unsubscribed());
    view.put("capacity", summary.capacity());
    view.put("stale", summary.stale());
    view.put("startedAtMs", summary.startedAtMs());
    view.put("finishedAtMs", summary.finishedAtMs());
    return view;
  }

  private static Map<String, Object> toStartView(HotspotReplayer.StartResult result) {
    Map<String, Object> view = new LinkedHashMap<>();
    view.put("id", result.id());
    view.put("started", result.started());
    view.put("queued", result.queued());
    view.put("filtered", result.filtered());
    view.put("unsubscribed", result.unsubscribed());
    view.put("unowned", result.unowned());
    view.put("capacitySkipped", result.capacitySkipped());
    view.put("keysPerSecond", result.keysPerSecond());
    view.put("holdMs", result.holdMs());
    view.put("maxAgeMs", result.maxAgeMs());
    return view;
  }

  private static boolean booleanOption(@Nullable Map<String, Object> payload, String key, boolean fallback) {
    if (payload == null || !payload.containsKey(key) || payload.get(key) == null) {
      return fallback;
    }
    Object raw = payload.get(key);
    if (raw instanceof Boolean value) {
      return value;
    }
    if (raw instanceof String text && ("true".equalsIgnoreCase(text) || "false".equalsIgnoreCase(text))) {
      return Boolean.parseBoolean(text);
    }
    throw new IllegalArgumentException("payload." + key + " must be a boolean");
  }

  private static @Nullable String stringOption(Map<String, Object> payload, String key) {
    Object raw = payload.get(key);
    if (raw == null) {
      return null;
    }
    if (raw instanceof String text) {
      return text;
    }
    throw new IllegalArgumentException("payload." + key + " must be a string");
  }

  private static @Nullable Integer integerOption(Map<String, Object> payload, String key) {
    Long value = longOption(payload, key);
    if (value == null) {
      return null;
    }
    if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("payload." + key + " is out of integer range");
    }
    return value.intValue();
  }

  private static @Nullable Long longOption(Map<String, Object> payload, String key) {
    Object raw = payload.get(key);
    if (raw == null) {
      return null;
    }
    if (raw instanceof Byte || raw instanceof Short || raw instanceof Integer || raw instanceof Long) {
      return ((Number) raw).longValue();
    }
    if (raw instanceof String text && !text.isBlank()) {
      try {
        return Long.parseLong(text.trim());
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException("payload." + key + " must be an integer", e);
      }
    }
    throw new IllegalArgumentException("payload." + key + " must be an integer");
  }

  private static @Nullable List<String> stringListOption(Map<String, Object> payload, String key) {
    Object raw = payload.get(key);
    if (raw == null) {
      return null;
    }
    if (!(raw instanceof List<?> items)) {
      throw new IllegalArgumentException("payload." + key + " must be a list of strings");
    }
    List<String> result = new ArrayList<>(items.size());
    for (Object item : items) {
      if (!(item instanceof String text) || text.isBlank()) {
        throw new IllegalArgumentException("payload." + key + " must contain only non-blank strings");
      }
      result.add(text.trim());
    }
    return result;
  }
}
