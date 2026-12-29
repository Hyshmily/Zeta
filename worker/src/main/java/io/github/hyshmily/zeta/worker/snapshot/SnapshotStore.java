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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.locks.ReentrantLock;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Top-K organic hotspot snapshot capture, bounded validation, and atomic local-file persistence.
 *
 * <p>Exports skip {@link HE#REPLAY_HOLD} entries so un-graduated keys never refresh their own
 * {@code exportedAtMs} across restarts. Auto-exports skip empty organic sets so an idle shutdown
 * does not overwrite an earlier peak snapshot. All disk writes replace the target atomically via a
 * same-directory temporary file, {@code FileChannel.force(true)}, and {@code ATOMIC_MOVE}.
 */
@Internal
@Slf4j
public final class SnapshotStore {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().configure(
    DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
    false
  );

  private static final Comparator<HotspotSnapshot.Entry> WORSE_FIRST = Comparator.comparingLong(
    HotspotSnapshot.Entry::windowSum
  )
    .thenComparingLong(HotspotSnapshot.Entry::hotDurationMs)
    .thenComparing(HotspotSnapshot.Entry::key, Comparator.reverseOrder());

  private final ReentrantLock fileLock = new ReentrantLock();
  private final WorkerDetectionMetrics metrics;
  private final SlidingWindowDetector detector;
  private final HotKeyRegistry registry;
  private final WindowGeometry window;
  private final boolean fileEnabled;
  private final String workerId;
  private final int maxEntries;
  private final String appName;
  private final Path filePath;
  private final long epoch;

  private volatile @Nullable ExportStatus lastExport;

  /** Last export outcome exposed via status diagnostics without exposing raw keys. */
  @Internal
  public record ExportStatus(
    String outcome,
    int entries,
    long exportedAtMs,
    boolean persisted,
    @Nullable String error
  ) {}

  public SnapshotStore(
    String appName,
    String workerId,
    long epoch,
    WindowGeometry window,
    HotKeyRegistry registry,
    SlidingWindowDetector detector,
    WorkerDetectionMetrics metrics,
    Path filePath,
    boolean fileEnabled,
    int maxEntries
  ) {
    this.epoch = epoch;
    this.window = window;
    this.appName = appName;
    this.metrics = metrics;
    this.filePath = filePath.toAbsolutePath().normalize();
    this.workerId = workerId;
    this.registry = registry;
    this.detector = detector;
    this.maxEntries = maxEntries;
    this.fileEnabled = fileEnabled;
  }

  /**
   * Resolves the snapshot directory from {@code configuredDir}, else the normalized parent of
   * {@code epochFile}, else {@code java.io.tmpdir}.
   */
  public static Path defaultDir(@Nullable String configuredDir, @Nullable String epochFile) {
    if (configuredDir != null && !configuredDir.isBlank()) {
      return Path.of(configuredDir.trim()).toAbsolutePath().normalize();
    }
    if (epochFile != null && !epochFile.isBlank()) {
      Path parent = Path.of(epochFile.trim()).toAbsolutePath().normalize().getParent();
      if (parent != null) {
        return parent;
      }
    }
    return Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize();
  }

  /** Builds the per-worker, per-tenant snapshot filename under {@code dir}. */
  public static Path snapshotFile(Path dir, String workerId, String appName) {
    String safeWorker = sanitizeName(workerId);
    String safeTenant = sanitizeName(appName);
    return dir
      .toAbsolutePath()
      .normalize()
      .resolve("zeta-snapshot-" + safeWorker + "-" + safeTenant + ".json");
  }

  private static String sanitizeName(@Nullable String raw) {
    String trimmed = raw == null ? "" : raw.trim();
    int length = trimmed.length();
    StringBuilder safe = new StringBuilder(length);
    boolean hasSafe = false;
    for (int i = 0; i < length; i++) {
      char c = trimmed.charAt(i);
      if (
        (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'
      ) {
        safe.append(c);
        hasSafe = true;
      } else {
        safe.append('_');
      }
    }
    return hasSafe ? safe.toString() : "unknown";
  }

  /** Captures up to {@code limit} organic HOT entries ranked by {@code windowSum} descending. */
  public HotspotSnapshot capture(int limit) {
    int cap = Math.max(1, limit);
    long nowMono = TimeSource.monotonicMillis();
    long nowWall = TimeSource.currentTimeMillis();
    PriorityQueue<HotspotSnapshot.Entry> heap = new PriorityQueue<>(Math.min(cap, 64) + 1, WORSE_FIRST);

    for (HE entry : registry.hotEntries()) {
      if (entry.retired() || entry.isReplayHold()) {
        continue;
      }
      String key = entry.key();
      long windowSum = Math.max(0L, detector.windowSumAt(key, nowMono));
      long hotDurationMs = Math.max(0L, nowMono - entry.promotedAt());
      HotspotSnapshot.Entry candidate = new HotspotSnapshot.Entry(
        key,
        windowSum,
        window.toEffectiveQps(windowSum),
        entry.rule().id(),
        hotDurationMs
      );
      if (heap.size() < cap) {
        heap.offer(candidate);
      } else {
        HotspotSnapshot.Entry worst = heap.peek();
        if (worst != null && WORSE_FIRST.compare(candidate, worst) > 0) {
          heap.poll();
          heap.offer(candidate);
        }
      }
    }

    List<HotspotSnapshot.Entry> ordered = new ArrayList<>(heap);
    ordered.sort(WORSE_FIRST.reversed());
    return new HotspotSnapshot(HotspotSnapshot.VERSION, appName, workerId, epoch, nowWall, window.windowMs(), ordered);
  }

  /**
   * Captures the top-K organic HOT set and atomically writes it to disk when enabled.
   *
   * <p>When {@code autoExport} is {@code true} and no organic entries exist, the existing file is
   * left untouched and the attempt is counted as {@code empty}.
   */
  public HotspotSnapshot exportToFile(boolean autoExport) {
    try {
      HotspotSnapshot snapshot = capture(maxEntries);
      int count = snapshot.entries().size();
      if (autoExport && count == 0) {
        metrics.recordSnapshotExport(WorkerDetectionMetrics.SnapshotExportOutcome.EMPTY, 0);
        lastExport = new ExportStatus("empty", 0, snapshot.exportedAtMs(), false, null);
        return snapshot;
      }
      if (!fileEnabled) {
        metrics.recordSnapshotExport(
          count == 0
            ? WorkerDetectionMetrics.SnapshotExportOutcome.EMPTY
            : WorkerDetectionMetrics.SnapshotExportOutcome.OK,
          count
        );
        lastExport = new ExportStatus(count == 0 ? "empty" : "ok", count, snapshot.exportedAtMs(), false, null);
        return snapshot;
      }

      writeAtomically(snapshot);
      metrics.recordSnapshotExport(WorkerDetectionMetrics.SnapshotExportOutcome.OK, count);
      lastExport = new ExportStatus("ok", count, snapshot.exportedAtMs(), true, null);
      return snapshot;
    } catch (RuntimeException | IOException e) {
      String detail = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
      metrics.recordSnapshotExport(WorkerDetectionMetrics.SnapshotExportOutcome.FAILED, 0);
      lastExport = new ExportStatus("failed", 0, TimeSource.currentTimeMillis(), false, detail);
      if (e instanceof IOException io) {
        throw new UncheckedIOException("Failed to export hotspot snapshot to " + filePath, io);
      }
      throw (RuntimeException) e;
    }
  }

  /** Runs an automatic export and swallows failures after warning so schedulers and shutdown keep moving. */
  public void exportQuietly(boolean autoExport) {
    if (!fileEnabled) {
      return;
    }
    try {
      exportToFile(autoExport);
    } catch (RuntimeException e) {
      log.warn("Hotspot snapshot export failed for tenant '{}' at {}", appName, filePath, e);
    }
  }

  /** Atomically writes a validated imported snapshot to disk when file persistence is enabled. */
  public boolean saveImported(HotspotSnapshot validated) {
    if (!fileEnabled) {
      return false;
    }
    try {
      writeAtomically(validated);
      int count = validated.entries().size();
      lastExport = new ExportStatus("ok", count, validated.exportedAtMs(), true, null);
      return true;
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to persist imported hotspot snapshot to " + filePath, e);
    }
  }

  /** Reads and validates the local snapshot file using {@link #maxEntries()}, returning {@code null} if absent. */
  public @Nullable HotspotSnapshot readFromFile() {
    return readFromFile(maxEntries);
  }

  /** Reads and validates the local snapshot file truncated to {@code limit}, returning {@code null} if absent. */
  public @Nullable HotspotSnapshot readFromFile(int limit) {
    fileLock.lock();
    try {
      if (!Files.exists(filePath)) {
        return null;
      }
      long size = Files.size(filePath);
      if (size > HotspotSnapshot.MAX_BYTES) {
        throw new IllegalArgumentException(
          "Snapshot file exceeds " + HotspotSnapshot.MAX_BYTES + " bytes (" + size + "): " + filePath
        );
      }
      byte[] bytes = readBounded(filePath, HotspotSnapshot.MAX_BYTES);
      return parseAndValidate(bytes, limit);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read hotspot snapshot from " + filePath, e);
    } finally {
      fileLock.unlock();
    }
  }

  /** Parses and validates raw JSON bytes enforcing the {@value HotspotSnapshot#MAX_BYTES}-byte limit. */
  public HotspotSnapshot parseAndValidate(byte[] rawBytes, int limit) {
    if (rawBytes.length > HotspotSnapshot.MAX_BYTES) {
      throw new IllegalArgumentException(
        "Snapshot payload exceeds " + HotspotSnapshot.MAX_BYTES + " bytes (" + rawBytes.length + ")"
      );
    }
    HotspotSnapshot parsed;
    try {
      parsed = OBJECT_MAPPER.readValue(rawBytes, HotspotSnapshot.class);
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid hotspot snapshot JSON: " + e.getMessage(), e);
    }
    return validate(parsed, limit);
  }

  /** Validates an inline snapshot object from HTTP input using the same byte cap and schema rules. */
  public HotspotSnapshot parseAndValidate(@Nullable Object rawObject, int limit) {
    if (rawObject == null) {
      throw new IllegalArgumentException("snapshot payload is required");
    }
    if (rawObject instanceof HotspotSnapshot snapshot) {
      return validate(snapshot, limit);
    }
    if (rawObject instanceof String json) {
      return parseAndValidate(json.getBytes(StandardCharsets.UTF_8), limit);
    }
    byte[] encoded;
    try {
      encoded = OBJECT_MAPPER.writeValueAsBytes(rawObject);
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid snapshot object: " + e.getMessage(), e);
    }
    return parseAndValidate(encoded, limit);
  }

  /** Validates schema version, tenant ownership, timestamps, key validity, deduplication, and limit. */
  public HotspotSnapshot validate(@Nullable HotspotSnapshot raw, int limit) {
    if (raw == null) {
      throw new IllegalArgumentException("Snapshot must not be null");
    }
    if (raw.version() != HotspotSnapshot.VERSION) {
      throw new IllegalArgumentException(
        "Unsupported snapshot version: " + raw.version() + " (expected " + HotspotSnapshot.VERSION + ")"
      );
    }
    if (raw.appName() == null || !appName.equals(raw.appName())) {
      throw new IllegalArgumentException(
        "Snapshot appName mismatch: expected '" + appName + "', got '" + raw.appName() + "'"
      );
    }
    if (raw.workerId() == null || raw.workerId().isBlank()) {
      throw new IllegalArgumentException("Snapshot workerId must not be blank");
    }
    if (raw.epoch() < 0L) {
      throw new IllegalArgumentException("Snapshot epoch must be >= 0, got " + raw.epoch());
    }
    if (raw.exportedAtMs() < 0L) {
      throw new IllegalArgumentException("Snapshot exportedAtMs must be >= 0, got " + raw.exportedAtMs());
    }
    if (raw.windowMs() < 0L) {
      throw new IllegalArgumentException("Snapshot windowMs must be >= 0, got " + raw.windowMs());
    }

    int effectiveLimit = Math.max(1, limit);
    Map<String, HotspotSnapshot.Entry> dedup = new HashMap<>();
    for (HotspotSnapshot.Entry entry : raw.entries()) {
      if (entry == null || CacheKeysPolicy.invalidCacheKey(entry.key())) {
        continue;
      }
      long sum = Math.max(0L, entry.windowSum());
      long qps = Math.max(0L, entry.effectiveQps());
      long dur = Math.max(0L, entry.hotDurationMs());
      String ruleId = entry.ruleId() == null ? "" : entry.ruleId();
      HotspotSnapshot.Entry clean = new HotspotSnapshot.Entry(entry.key(), sum, qps, ruleId, dur);
      HotspotSnapshot.Entry existing = dedup.get(clean.key());
      if (existing == null || WORSE_FIRST.compare(clean, existing) > 0) {
        dedup.put(clean.key(), clean);
      }
    }

    List<HotspotSnapshot.Entry> ordered = new ArrayList<>(dedup.values());
    ordered.sort(WORSE_FIRST.reversed());
    if (ordered.size() > effectiveLimit) {
      ordered = new ArrayList<>(ordered.subList(0, effectiveLimit));
    }
    return new HotspotSnapshot(
      HotspotSnapshot.VERSION,
      appName,
      raw.workerId(),
      raw.epoch(),
      raw.exportedAtMs(),
      raw.windowMs(),
      ordered
    );
  }

  private void writeAtomically(HotspotSnapshot snapshot) throws IOException {
    byte[] bytes = OBJECT_MAPPER.writeValueAsBytes(snapshot);
    if (bytes.length > HotspotSnapshot.MAX_BYTES) {
      throw new IllegalStateException(
        "Encoded snapshot exceeds " + HotspotSnapshot.MAX_BYTES + " bytes (" + bytes.length + ")"
      );
    }

    fileLock.lock();
    try {
      Path parent = filePath.getParent();
      if (parent == null) {
        throw new IllegalArgumentException("Snapshot path must have a parent directory: " + filePath);
      }
      Files.createDirectories(parent);

      boolean replaced = false;
      Path temp = Files.createTempFile(parent, ".zeta-snapshot-", ".tmp");
      try {
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.WRITE)) {
          ByteBuffer buffer = ByteBuffer.wrap(bytes);
          while (buffer.hasRemaining()) {
            if (channel.write(buffer) <= 0) {
              throw new IOException("Short write to snapshot file " + temp);
            }
          }
          channel.force(true);
        }
        try {
          Files.move(temp, filePath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
          Files.move(temp, filePath, StandardCopyOption.REPLACE_EXISTING);
          log.warn("Atomic snapshot replacement is unsupported for {}; the rename was not atomic", filePath);
        }
        replaced = true;
        syncDirectory(parent);
      } finally {
        if (!replaced) {
          try {
            Files.deleteIfExists(temp);
          } catch (IOException e) {
            log.debug("Failed to delete temporary snapshot file {}", temp, e);
          }
        }
      }
    } finally {
      fileLock.unlock();
    }
  }

  private static byte[] readBounded(Path path, int maxBytes) throws IOException {
    try (InputStream in = Files.newInputStream(path); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
      byte[] buf = new byte[8_192];
      int total = 0;
      int read;
      while ((read = in.read(buf)) != -1) {
        total += read;
        if (total > maxBytes) {
          throw new IllegalArgumentException("Snapshot file exceeds " + maxBytes + " bytes: " + path);
        }
        out.write(buf, 0, read);
      }
      return out.toByteArray();
    }
  }

  private static void syncDirectory(Path directory) {
    try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
      channel.force(true);
    } catch (IOException | UnsupportedOperationException e) {
      log.warn("Could not fsync snapshot directory {}; a power loss may lose the latest snapshot", directory, e);
    }
  }

  public Path filePath() {
    return filePath;
  }

  public boolean isFileEnabled() {
    return fileEnabled;
  }

  public int maxEntries() {
    return maxEntries;
  }

  public @Nullable ExportStatus lastExport() {
    return lastExport;
  }

  public boolean fileExists() {
    return Files.exists(filePath);
  }

  public long fileSizeBytes() {
    try {
      return Files.exists(filePath) ? Files.size(filePath) : 0L;
    } catch (IOException e) {
      return 0L;
    }
  }
}
