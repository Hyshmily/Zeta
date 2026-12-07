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

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.zip.CRC32;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Identity of one application instance: the stable {@code instanceId} used in queue names and
 * message origin headers, and the 10-bit {@code nodeId} embedded in {@code dataVersion} stamps.
 *
 * <p>Supplied as a Spring bean per context rather than a process-global mutable singleton, so
 * multiple contexts in the same JVM receive distinct instance IDs and queue names.
 *
 * <p><b>Resolution order:</b>
 * <ul>
 *   <li>{@code instanceId}: {@code zeta.local.instance-id} when non-blank; otherwise
 *       {@code <server.port|SERVER_PORT|instance>-<HOSTNAME|local>-<8-char hex>}.</li>
 *   <li>{@code nodeId}: {@code zeta.local.node-id} ({@code 0..1023}) when set; otherwise the id
 *       persisted by a previous heal in {@code zeta.local.state-dir} for this instance id;
 *       otherwise a stable CRC32 hash of {@code instanceId} masked to 10 bits.</li>
 * </ul>
 *
 * <p>Two instances sharing a {@code nodeId} can mint identical stamps within the same millisecond,
 * causing equal-version guards to skip updates in both directions. The {@code nodeId} is therefore
 * mutable: {@link #reassignNodeId(long)} lets the sync plane move this instance to an unoccupied id
 * when a collision is observed, without replacing the bean every collaborator holds.
 */
@Internal
@Slf4j
public final class NodeIdentity {

  /** Bit width of the node identity carried in the low bits of a {@code dataVersion} stamp. */
  public static final int NODE_BITS = 10;

  /** Largest valid 10-bit node identifier ({@code 1023}). */
  public static final long MAX_NODE_ID = (1L << NODE_BITS) - 1L;

  private static final String DEFAULT_PORT_SEGMENT = "instance";
  private static final String DEFAULT_HOST_SEGMENT = "local";
  private static final int AUTO_ID_SUFFIX_LENGTH = 8;

  /**
   * Non-negative process-wide JVM identifier exposed via Actuator. Never used in instance IDs
   * because a process-wide value cannot distinguish multiple Spring contexts in one JVM.
   */
  private static final long JVM_ID = UUID.randomUUID().getMostSignificantBits() & Long.MAX_VALUE;

  private final String instanceId;

  /** Written only by {@link #reassignNodeId(long)}; readers on every plane see one volatile read. */
  private volatile long nodeId;

  /** Durable home for a healed id, or {@code null} when the deployment configured no state directory. */
  private final @Nullable NodeIdStore store;

  /**
   * Creates an identity. Use {@link #resolve} — it owns the configuration contract; this
   * constructor takes values the caller has already validated and resolved.
   *
   * @param instanceId unique non-blank instance identifier
   * @param nodeId     10-bit {@code dataVersion} node identifier in {@code [0, MAX_NODE_ID]}
   * @param store      durable home for a later heal, or {@code null} to keep the id in memory only
   * @throws IllegalArgumentException when the instance id is blank or the node id is out of range
   */
  NodeIdentity(String instanceId, long nodeId, @Nullable NodeIdStore store) {
    if (instanceId.isBlank()) {
      throw new IllegalArgumentException("instanceId must not be blank");
    }
    requireNodeId(nodeId);
    this.instanceId = instanceId;
    this.nodeId = nodeId;
    this.store = store;
  }

  /**
   * Returns the unique non-blank instance identifier.
   *
   * @return the instance id
   */
  public String instanceId() {
    return instanceId;
  }

  /**
   * Returns the 10-bit {@code dataVersion} node identifier.
   *
   * @return the node id in {@code [0, MAX_NODE_ID]}
   */
  public long nodeId() {
    return nodeId;
  }

  /**
   * Moves this instance to another node id after a collision was observed, persisting it when a
   * state directory is configured.
   *
   * <p>The stamp clock that embeds this id must be reassigned in the same step; the sync listener
   * owns that pairing.
   *
   * @param nodeId the new id in {@code [0, MAX_NODE_ID]}
   * @throws IllegalArgumentException when the id is outside the 10-bit range
   */
  public void reassignNodeId(long nodeId) {
    requireNodeId(nodeId);
    this.nodeId = nodeId;
    if (store != null) {
      store.save(nodeId);
    }
  }

  private static void requireNodeId(long nodeId) {
    if (nodeId < 0L || nodeId > MAX_NODE_ID) {
      throw new IllegalArgumentException("nodeId must be 0.." + MAX_NODE_ID + ", got " + nodeId);
    }
  }

  @Override
  public String toString() {
    return "NodeIdentity[instanceId=" + instanceId + ", nodeId=" + nodeId + ']';
  }

  /**
   * Resolves a {@link NodeIdentity} from optional configuration overrides, falling back to
   * auto-detection for {@code instanceId} and CRC32 derivation for {@code nodeId}.
   *
   * @param configuredInstanceId configured {@code zeta.local.instance-id}, or {@code null}/blank
   * @param configuredNodeId     configured {@code zeta.local.node-id}, or {@code null} to derive
   * @return the resolved {@link NodeIdentity}
   * @throws IllegalArgumentException if {@code configuredNodeId} is outside {@code [0, MAX_NODE_ID]}
   */
  public static NodeIdentity resolve(@Nullable String configuredInstanceId, @Nullable Integer configuredNodeId) {
    return resolve(configuredInstanceId, configuredNodeId, null);
  }

  /**
   * Resolves a {@link NodeIdentity} from optional configuration overrides, preferring the node id a
   * previous heal persisted in {@code stateDir}.
   *
   * <p>The state file is keyed by the instance id, so it is consulted only when that id is
   * configured: an auto-detected instance id carries a fresh random suffix per process, and a file
   * written under the previous process's id would never be read again. An explicit
   * {@code zeta.local.node-id} pins the id already and needs no store, so a heal under it stays in
   * memory — the operator's value wins on the next boot.
   *
   * @param configuredInstanceId configured {@code zeta.local.instance-id}, or {@code null}/blank
   * @param configuredNodeId     configured {@code zeta.local.node-id}, or {@code null} to derive
   * @param stateDir             configured {@code zeta.local.state-dir}, or {@code null} to keep the
   *                             id in memory only
   * @return the resolved {@link NodeIdentity}
   * @throws IllegalArgumentException if {@code configuredNodeId} is outside {@code [0, MAX_NODE_ID]}
   */
  public static NodeIdentity resolve(
    @Nullable String configuredInstanceId,
    @Nullable Integer configuredNodeId,
    @Nullable Path stateDir
  ) {
    String resolvedInstance;
    boolean configuredInstance;
    if (configuredInstanceId != null && !configuredInstanceId.isBlank()) {
      resolvedInstance = configuredInstanceId;
      configuredInstance = true;
    } else {
      resolvedInstance = autoInstanceId();
      configuredInstance = false;
    }
    NodeIdStore store =
      configuredNodeId == null && configuredInstance ? NodeIdStore.open(stateDir, resolvedInstance) : null;

    String source;
    long resolvedNode;
    if (configuredNodeId != null) {
      resolvedNode = configuredNodeId;
      source = " from zeta.local.node-id";
    } else {
      OptionalLong persisted = store == null ? OptionalLong.empty() : store.load();
      if (persisted.isPresent()) {
        resolvedNode = persisted.getAsLong();
        source = " restored from zeta.local.state-dir";
      } else {
        resolvedNode = deriveNodeId(resolvedInstance);
        source =
          " derived from the instance id; set zeta.local.node-id explicitly for clusters above ~30 " +
          "instances (10-bit collision risk)";
      }
    }

    NodeIdentity identity = new NodeIdentity(resolvedInstance, resolvedNode, store);
    log.info(
      "Node identity: instanceId='{}', dataVersion node id {} (10 bits){}",
      resolvedInstance,
      resolvedNode,
      source
    );
    return identity;
  }

  /** Returns the stable non-negative process-wide JVM identifier for Actuator diagnostics. */
  public static long getJvmId() {
    return JVM_ID;
  }

  /**
   * Synthesizes a readable, per-context unique instance ID ({@code <port>-<host>-<hex>}).
   */
  private static String autoInstanceId() {
    String port = System.getProperty("server.port");
    if (port == null || port.isBlank()) {
      port = System.getenv("SERVER_PORT");
    }
    String portPart = (port != null && !port.isBlank()) ? port : DEFAULT_PORT_SEGMENT;

    String hostname = System.getenv("HOSTNAME");
    String hostPart = (hostname != null && !hostname.isBlank()) ? hostname : DEFAULT_HOST_SEGMENT;

    // Fresh per-context random suffix: the first 8 UUID chars are hex digits, short and safe in queue names.
    String suffix = UUID.randomUUID().toString().substring(0, AUTO_ID_SUFFIX_LENGTH);
    return portPart + "-" + hostPart + "-" + suffix;
  }

  /** Deterministically hashes {@code instanceId} into the 10-bit node ID range via CRC32. */
  private static long deriveNodeId(String instanceId) {
    CRC32 crc = new CRC32();
    crc.update(instanceId.getBytes(StandardCharsets.UTF_8));
    return crc.getValue() & MAX_NODE_ID;
  }
}
