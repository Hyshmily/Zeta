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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.CRC32;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Durable home for one instance's node id: a file named after the instance id inside a configured
 * state directory.
 *
 * <p>
 * The file name carries a CRC32 of the instance id, so one directory holds every instance on the
 * host without them overwriting each other — the default directory is shared, and a fixed file name
 * would let the last healer erase the record of the instance that healed first. A read is
 * additionally accepted only when the instance id recorded <em>inside</em> the file matches the
 * resolved one, so a directory copied to another deployment is ignored instead of handing that
 * instance a stranger's id — the two would then mint equal stamps, the exact collision this store
 * exists to prevent.
 *
 * <p>
 * Every operation is best-effort. A missing, unreadable or foreign file falls back to derivation;
 * a failed write leaves the in-memory id in place and warns once, because a read-only filesystem
 * must not fail startup, and the id it could not persist is re-derived on the next boot.
 *
 * <p>
 * Access is single-threaded by construction: {@link #load} runs once during bean resolution and
 * {@link #save} only from {@link NodeIdentity#reassignNodeId}, which the sync listener calls under
 * its heal lock.
 */
@Slf4j
final class NodeIdStore {

  /** File-name prefix; the CRC32 of the instance id follows it. */
  private static final String FILE_PREFIX = "node-id-";

  /** Prefix of the instance-id line inside the record. */
  private static final String INSTANCE_KEY = "instanceId=";

  /** Prefix of the node-id line inside the record. */
  private static final String NODE_KEY = "nodeId=";

  private final Path directory;

  /** The instance this store belongs to; also the key of its file name and record. */
  private final String instanceId;

  /** Logs a write failure once: a read-only volume fails on every heal of the process lifetime. */
  private final AtomicBoolean writeFailureLogged = new AtomicBoolean();

  NodeIdStore(Path directory, String instanceId) {
    this.directory = directory;
    this.instanceId = instanceId;
  }

  /** @return the state file this store reads and writes */
  Path file() {
    CRC32 crc = new CRC32();
    crc.update(instanceId.getBytes(StandardCharsets.UTF_8));
    return directory.resolve(FILE_PREFIX + String.format("%08x", crc.getValue()));
  }

  /**
   * Reads the persisted id for this store's instance id.
   *
   * @return the stored id, or empty when there is no file, it belongs to another instance, or it
   *         cannot be parsed
   */
  OptionalLong load() {
    Path file = file();
    if (!Files.isRegularFile(file)) {
      return OptionalLong.empty();
    }

    String storedInstance = null;
    String storedNode = null;
    try {
      List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
      for (String line : lines) {
        String trimmed = line.strip();
        if (trimmed.startsWith(INSTANCE_KEY)) {
          storedInstance = trimmed.substring(INSTANCE_KEY.length());
        } else if (trimmed.startsWith(NODE_KEY)) {
          storedNode = trimmed.substring(NODE_KEY.length());
        }
      }
    } catch (IOException unreadable) {
      log.warn("Ignoring node-id state at {}: {}", file, unreadable.toString());
      return OptionalLong.empty();
    }

    if (storedNode == null || !instanceId.equals(storedInstance)) {
      log.debug(
        "Ignoring node-id state at {}: written for instance '{}', resolving '{}'",
        file,
        storedInstance,
        instanceId
      );
      return OptionalLong.empty();
    }

    try {
      long nodeId = Long.parseLong(storedNode.strip());
      if (nodeId < 0L || nodeId > NodeIdentity.MAX_NODE_ID) {
        log.warn("Ignoring node-id state at {}: {} is outside 0..{}", file, nodeId, NodeIdentity.MAX_NODE_ID);
        return OptionalLong.empty();
      }
      return OptionalLong.of(nodeId);
    } catch (NumberFormatException malformed) {
      log.warn("Ignoring node-id state at {}: nodeId '{}' is not a number", file, storedNode);
      return OptionalLong.empty();
    }
  }

  /**
   * Persists {@code nodeId} for this store's instance id, replacing any previous record atomically.
   *
   * @param nodeId the id now in effect
   */
  void save(long nodeId) {
    Path file = file();
    // A newline in the instance id would split the record into a line the loader reads as a node
    // id; refusal is safe (the id stays in memory) and silence is not.
    if (instanceId.indexOf('\n') >= 0 || instanceId.indexOf('\r') >= 0) {
      log.warn("Not persisting node id {}: the instance id contains a line break", nodeId);
      return;
    }

    String content =
      "# zeta node identity state; delete this file to re-derive the id\n" +
      INSTANCE_KEY +
      instanceId +
      "\n" +
      NODE_KEY +
      nodeId +
      "\n";
    Path temp = directory.resolve(file.getFileName() + ".tmp");
    try {
      Files.createDirectories(directory);
      Files.writeString(
        temp,
        content,
        StandardCharsets.UTF_8,
        StandardOpenOption.CREATE,
        StandardOpenOption.TRUNCATE_EXISTING,
        StandardOpenOption.WRITE
      );
      // A torn file would be read back as a foreign or malformed record; the rename is what makes
      // the file always describe a complete write.
      move(temp, file);
    } catch (IOException failed) {
      if (writeFailureLogged.compareAndSet(false, true)) {
        log.warn(
          "Could not persist node id {} to {} ({}); the id stays in effect for this process and is " +
            "re-derived on restart. Logged once.",
          nodeId,
          file,
          failed.toString()
        );
      }
    }
  }

  /** Replaces {@code target} with {@code temp}, atomically where the filesystem supports it. */
  private static void move(Path temp, Path target) throws IOException {
    try {
      Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (AtomicMoveNotSupportedException unsupported) {
      Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
    }
  }

  /**
   * Opens the store for {@code instanceId} in {@code directory}.
   *
   * <p>An empty path is treated as unconfigured: a blank property value binds to an empty {@link Path}
   * that would otherwise resolve the state file against the process working directory.
   *
   * @param directory  the configured state directory, or {@code null} when persistence is off
   * @param instanceId the instance this store belongs to
   * @return the store, or {@code null} when no usable directory is configured
   */
  static @Nullable NodeIdStore open(@Nullable Path directory, String instanceId) {
    return directory == null || directory.toString().isBlank() ? null : new NodeIdStore(directory, instanceId);
  }
}
