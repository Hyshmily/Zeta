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
package io.github.hyshmily.zeta.util;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_DELETE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Watches a group of files for combined content changes via their logical parent directories.
 *
 * <p>Every directory event recomputes a length-delimited SHA-256 fingerprint across all target
 * files (following symlinks on read) so atomic rename and Kubernetes ConfigMap/Secret {@code ..data}
 * symlink swaps trigger reloads without pinning to a timestamped directory. Missing or unreadable
 * files preserve the last delivered fingerprint until every target file exists and is readable.
 *
 * <p>Call {@link #start()} to launch the daemon watcher thread; {@link #close()} is idempotent and
 * safe whether started or not.
 */
@Internal
@Slf4j
public final class FileWatcher implements AutoCloseable {

  /** Default event coalescing window in milliseconds. */
  public static final long DEFAULT_DEBOUNCE_MS = 200L;

  /** Default fallback polling interval in milliseconds when no filesystem event arrives. */
  public static final long DEFAULT_FALLBACK_POLL_MS = 5_000L;

  private static final long CLOSE_JOIN_TIMEOUT_MS = 2_000L;

  private final String name;
  private final long debounceMs;
  private final List<Path> files;
  private final Runnable onChange;
  private final long fallbackPollMs;
  private final Set<Path> parentDirs;
  private final byte[][] encodedPaths;
  private final MessageDigest shaDigest;
  private final boolean checkImmediately;
  private final WatchService watchService;
  private final ReentrantLock lifecycleLock = new ReentrantLock();
  private final Map<Path, WatchKey> registeredKeys = new HashMap<>();

  @GuardedBy("lifecycleLock")
  private @Nullable Thread thread;

  private byte @Nullable [] lastFingerprint;

  private volatile boolean closed;

  /**
   * Creates an unseeded watcher using {@link #DEFAULT_DEBOUNCE_MS} and
   * {@link #DEFAULT_FALLBACK_POLL_MS}, snapshotting current file contents so only subsequent
   * changes fire {@code onChange}.
   *
   * @param name     suffix for the daemon thread name ({@code zeta-file-watch-<name>-N})
   * @param files    non-empty list of files to watch together
   * @param onChange callback invoked when the combined content fingerprint changes
   * @throws IOException if the underlying {@link WatchService} cannot be opened
   */
  public FileWatcher(String name, List<Path> files, Runnable onChange) throws IOException {
    this(name, files, onChange, DEFAULT_DEBOUNCE_MS, DEFAULT_FALLBACK_POLL_MS, false, null);
  }

  /**
   * Creates an unseeded watcher with explicit debounce and fallback polling intervals.
   *
   * @param name           suffix for the daemon thread name ({@code zeta-file-watch-<name>-N})
   * @param files          non-empty list of files to watch together
   * @param onChange       callback invoked when the combined content fingerprint changes
   * @param debounceMs     coalescing window in milliseconds ({@code >= 0})
   * @param fallbackPollMs maximum idle wait between fingerprint checks in milliseconds ({@code >= 1})
   * @throws IOException if the underlying {@link WatchService} cannot be opened
   */
  public FileWatcher(
    String name,
    List<Path> files,
    Runnable onChange,
    long debounceMs,
    long fallbackPollMs
  ) throws IOException {
    this(name, files, onChange, debounceMs, fallbackPollMs, false, null);
  }

  /**
   * Creates a seeded watcher whose baseline fingerprint was captured earlier during startup.
   *
   * <p>Passing {@code null} seeds a missing-at-startup file; passing bytes from
   * {@link #fingerprint(Path, byte[])} seeds the exact startup snapshot. On {@link #start()}, the
   * watcher checks immediately so a file created or modified between startup loading and watcher
   * start is not missed.
   *
   * @param name               suffix for the daemon thread name ({@code zeta-file-watch-<name>-N})
   * @param files              non-empty list of files to watch together
   * @param onChange           callback invoked when the combined content fingerprint changes
   * @param initialFingerprint baseline fingerprint from startup, or {@code null} when absent then
   * @throws IOException if the underlying {@link WatchService} cannot be opened
   */
  public static FileWatcher seeded(
    String name,
    List<Path> files,
    Runnable onChange,
    byte @Nullable [] initialFingerprint
  ) throws IOException {
    return new FileWatcher(
      name,
      files,
      onChange,
      DEFAULT_DEBOUNCE_MS,
      DEFAULT_FALLBACK_POLL_MS,
      true,
      initialFingerprint == null ? null : initialFingerprint.clone()
    );
  }

  /**
   * Computes the length-delimited SHA-256 fingerprint for a single file's already-read bytes,
   * matching {@link FileWatcher}'s internal fingerprint format so startup reads need no second I/O.
   */
  public static byte[] fingerprint(Path file, byte[] content) {
    Path normalized = file.toAbsolutePath().normalize();
    byte[] pathBytes = normalized.toString().getBytes(StandardCharsets.UTF_8);
    MessageDigest digest = sha256();
    updateInt(digest, pathBytes.length);
    digest.update(pathBytes);
    updateInt(digest, content.length);
    digest.update(content);
    return digest.digest();
  }

  private FileWatcher(
    String name,
    List<Path> files,
    Runnable onChange,
    long debounceMs,
    long fallbackPollMs,
    boolean seeded,
    byte @Nullable [] initialFingerprint
  ) throws IOException {
    if (name == null || name.isBlank()) {
      throw new IllegalArgumentException("name must not be blank");
    }
    if (files == null || files.isEmpty()) {
      throw new IllegalArgumentException("files must not be empty");
    }
    if (onChange == null) {
      throw new IllegalArgumentException("onChange must not be null");
    }
    if (debounceMs < 0L) {
      throw new IllegalArgumentException("debounceMs must be >= 0");
    }
    if (fallbackPollMs < 1L) {
      throw new IllegalArgumentException("fallbackPollMs must be >= 1");
    }

    LinkedHashSet<Path> normalizedFiles = new LinkedHashSet<>(files.size());
    LinkedHashSet<Path> parents = new LinkedHashSet<>();
    for (Path file : files) {
      if (file == null) {
        throw new IllegalArgumentException("files must not contain null entries");
      }
      Path normalized = file.toAbsolutePath().normalize();
      normalizedFiles.add(normalized);
      Path parent = normalized.getParent();
      if (parent != null) {
        parents.add(parent);
      }
    }

    this.name = name;
    this.files = List.copyOf(normalizedFiles);
    this.encodedPaths = new byte[this.files.size()][];
    for (int i = 0; i < this.files.size(); i++) {
      this.encodedPaths[i] = this.files.get(i).toString().getBytes(StandardCharsets.UTF_8);
    }
    this.parentDirs = Set.copyOf(parents);
    this.onChange = onChange;
    this.debounceMs = debounceMs;
    this.fallbackPollMs = fallbackPollMs;
    this.checkImmediately = seeded;
    this.shaDigest = sha256();
    this.watchService = FileSystems.getDefault().newWatchService();
    try {
      ensureDirectoriesRegistered();
      this.lastFingerprint = seeded ? initialFingerprint : computeFingerprint();
    } catch (RuntimeException e) {
      closeWatchServiceQuietly();
      throw e;
    }
  }

  /**
   * Starts the background daemon thread if it has not been started or closed yet. Idempotent.
   */
  public void start() {
    lifecycleLock.lock();
    try {
      if (closed || thread != null) {
        return;
      }
      Thread watcher = new ZetaThreadFactory("zeta-file-watch-" + name).newThread(this::runLoop);
      this.thread = watcher;
      watcher.start();
    } finally {
      lifecycleLock.unlock();
    }
  }

  /** Stops the watcher thread and closes the {@link WatchService}. Idempotent. */
  @Override
  public void close() {
    Thread watcher;
    lifecycleLock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      watcher = thread;
    } finally {
      lifecycleLock.unlock();
    }
    closeWatchServiceQuietly();
    if (watcher != null && watcher != Thread.currentThread()) {
      watcher.interrupt();
      try {
        watcher.join(CLOSE_JOIN_TIMEOUT_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void runLoop() {
    try {
      if (checkImmediately && !closed) {
        checkForChanges();
      }
      while (!closed) {
        WatchKey key;
        try {
          key = watchService.poll(fallbackPollMs, TimeUnit.MILLISECONDS);
        } catch (ClosedWatchServiceException e) {
          return;
        } catch (InterruptedException e) {
          if (closed) {
            return;
          }
          continue;
        }
        if (closed) {
          return;
        }
        if (key != null) {
          handleKey(key);
          if (!drainDebounceWindow()) {
            return;
          }
        }
        ensureDirectoriesRegistered();
        checkForChanges();
      }
    } finally {
      closeWatchServiceQuietly();
    }
  }

  private boolean drainDebounceWindow() {
    if (debounceMs == 0L) {
      drainImmediateEvents();
      return !closed;
    }
    long deadline = TimeSource.monotonicMillis() + debounceMs;
    while (!closed) {
      long remaining = deadline - TimeSource.monotonicMillis();
      if (remaining <= 0L) {
        return true;
      }
      WatchKey next;
      try {
        next = watchService.poll(remaining, TimeUnit.MILLISECONDS);
      } catch (ClosedWatchServiceException e) {
        return false;
      } catch (InterruptedException e) {
        if (closed) {
          return false;
        }
        continue;
      }
      if (closed) {
        return false;
      }
      if (next == null) {
        return true;
      }
      handleKey(next);
    }
    return false;
  }

  private void drainImmediateEvents() {
    while (!closed) {
      WatchKey next;
      try {
        next = watchService.poll();
      } catch (ClosedWatchServiceException e) {
        return;
      }
      if (next == null) {
        return;
      }
      handleKey(next);
    }
  }

  private void handleKey(WatchKey key) {
    key.pollEvents();
    if (!key.reset()) {
      registeredKeys.values().removeIf(existing -> existing == key);
    }
  }

  private void ensureDirectoriesRegistered() {
    for (Path dir : parentDirs) {
      WatchKey existing = registeredKeys.get(dir);
      if (existing != null && existing.isValid()) {
        continue;
      }
      registeredKeys.remove(dir);
      if (!Files.isDirectory(dir)) {
        continue;
      }
      try {
        WatchKey key = dir.register(watchService, ENTRY_CREATE, ENTRY_MODIFY, ENTRY_DELETE);
        registeredKeys.put(dir, key);
      } catch (ClosedWatchServiceException e) {
        return;
      } catch (IOException e) {
        log.warn("FileWatcher '{}' failed to register directory {}", name, dir, e);
      }
    }
  }

  private void checkForChanges() {
    byte[] current = computeFingerprint();
    if (current == null || Arrays.equals(current, lastFingerprint)) {
      return;
    }
    lastFingerprint = current;
    try {
      onChange.run();
    } catch (RuntimeException e) {
      log.warn("FileWatcher '{}' onChange callback failed", name, e);
    }
  }

  private byte @Nullable [] computeFingerprint() {
    MessageDigest digest = shaDigest;
    digest.reset();
    for (int i = 0; i < files.size(); i++) {
      Path file = files.get(i);
      if (!Files.isRegularFile(file)) {
        return null;
      }
      byte[] content;
      try {
        content = Files.readAllBytes(file);
      } catch (IOException e) {
        return null;
      }
      byte[] pathBytes = encodedPaths[i];
      updateInt(digest, pathBytes.length);
      digest.update(pathBytes);
      updateInt(digest, content.length);
      digest.update(content);
    }
    return digest.digest();
  }

  private void closeWatchServiceQuietly() {
    try {
      watchService.close();
    } catch (IOException e) {
      log.debug("FileWatcher '{}' failed to close WatchService", name, e);
    }
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 MessageDigest unavailable", e);
    }
  }

  private static void updateInt(MessageDigest digest, int value) {
    digest.update((byte) (value >>> 24));
    digest.update((byte) (value >>> 16));
    digest.update((byte) (value >>> 8));
    digest.update((byte) value);
  }
}
