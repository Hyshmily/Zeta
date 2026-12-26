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
package io.github.hyshmily.zeta.heat;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * The identity of one Worker heat decision: its operation and causal position.
 *
 * <p>The stamp is carried by a {@link HeatLease}, never by a {@code CacheEntry}. It records the
 * operation together with its causal identity: the version orders decisions of one Worker
 * incarnation, the node id scopes the version space, the epoch detects a Worker restart, and
 * {@link #kind()} distinguishes a HOT grant from a COOL revoke.
 *
 * <p>This is the single value type for decision metadata: the decision listener hands it to
 * {@link HeatDirectory}, the COOL-run reducer advances it, and the version guard compares it. A
 * {@code null} stamp is the local origin.
 *
 * @param version the non-negative causal decision version ({@code 0} when unallocated)
 * @param nodeId  the Worker node ID that produced the decision, or {@code null} when anonymous
 * @param epoch   the non-negative epoch (restart counter) of the Worker incarnation
 * @param kind    the operation ({@link DecisionKind#HOT} or {@link DecisionKind#COOL})
 */
public record DecisionStamp(long version, @Nullable String nodeId, long epoch, DecisionKind kind) {
  /**
   * Compact constructor: rejects a null kind and negative version or epoch values. The kind is
   * part of the wire contract and every accessor dereferences it; the wire codec already drops
   * non-positive versions and negative epochs at decode time, so a rejected value here is a
   * caller-construction error.
   *
   * @throws NullPointerException     when {@code kind} is {@code null}
   * @throws IllegalArgumentException when {@code version} or {@code epoch} is negative
   */
  public DecisionStamp {
    Objects.requireNonNull(kind, "kind must not be null");
    if (version < 0L) {
      throw new IllegalArgumentException("version must not be negative, got " + version);
    }
    if (epoch < 0L) {
      throw new IllegalArgumentException("epoch must not be negative, got " + epoch);
    }
  }

  /**
   * Creates a HOT decision stamp.
   *
   * @param version the non-negative causal decision version
   * @param nodeId  the Worker node ID, or {@code null} when anonymous
   * @param epoch   the non-negative Worker incarnation epoch
   * @return a HOT stamp
   * @throws IllegalArgumentException when {@code version} or {@code epoch} is negative
   */
  public static DecisionStamp hot(long version, @Nullable String nodeId, long epoch) {
    return new DecisionStamp(version, nodeId, epoch, DecisionKind.HOT);
  }

  /**
   * Creates a COOL decision stamp.
   *
   * @param version the non-negative causal decision version
   * @param nodeId  the Worker node ID, or {@code null} when anonymous
   * @param epoch   the non-negative Worker incarnation epoch
   * @return a COOL stamp
   * @throws IllegalArgumentException when {@code version} or {@code epoch} is negative
   */
  public static DecisionStamp cool(long version, @Nullable String nodeId, long epoch) {
    return new DecisionStamp(version, nodeId, epoch, DecisionKind.COOL);
  }

  /**
   * Whether this lease is a HOT decision.
   *
   * @return {@code true} for a HOT lease
   */
  public boolean isHot() {
    return kind == DecisionKind.HOT;
  }

  /**
   * Whether this lease is a COOL decision.
   *
   * @return {@code true} for a COOL lease
   */
  public boolean isCool() {
    return kind == DecisionKind.COOL;
  }

  /**
   * Whether this stamp carries a usable Worker identity. A missing or blank node id is not an
   * identity: its version and epoch counters are node-local and cannot be compared with anyone
   * else's.
   *
   * @return whether the node id is present and non-blank
   */
  public boolean hasNodeId() {
    return nodeId != null && !nodeId.isBlank();
  }

  /**
   * Whether both stamps were produced by the same Worker node. Two anonymous stamps never match,
   * even when both node ids are the same blank string.
   *
   * @param other the other stamp
   * @return whether both carry the same non-blank node id
   */
  public boolean sameNodeAs(DecisionStamp other) {
    String id = nodeId;
    return id != null && !id.isBlank() && id.equals(other.nodeId);
  }

  /**
   * Whether both stamps were produced by the same Worker <em>incarnation</em>: one node and one
   * epoch.
   *
   * <p>The epoch is part of the identity because a restarted Worker restarts its version counter
   * too, so two stamps of different epochs belong to incomparable version spaces even when they name
   * the same node. Comparison of decision versions is only meaningful within one incarnation.
   *
   * @param other the other stamp
   * @return whether both stamps name the same non-blank node id and the same epoch
   */
  public boolean sameIncarnationAs(DecisionStamp other) {
    return sameNodeAs(other) && epoch == other.epoch;
  }
}
