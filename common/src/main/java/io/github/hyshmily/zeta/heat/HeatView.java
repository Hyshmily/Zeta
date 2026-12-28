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

import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.util.Internal;
import org.jspecify.annotations.Nullable;

/**
 * The read-only composition of the two heat sources: a valid Worker lease and the local TopK.
 *
 * <p>Policy triggers query {@link #isLocalHot}, {@link #isClusterHot}, or both via
 * {@link #matches(HeatTrigger, String)}. Queries record no access, prune nothing and never grant
 * heat, so the view is safe to call from an actuator endpoint, a dashboard or a decision callback
 * on a request path. Without a Worker plane the cluster side answers {@code false} / {@code null}
 * without a lookup: heat is then local-only.
 */
@Internal
public final class HeatView {

  private final HotKeyDetector local;
  private final @Nullable HealthView health;
  private final @Nullable HeatDirectory cluster;

  /**
   * Creates the composed view over the two heat sources without a separate {@link HealthView}.
   *
   * @param cluster the cluster lease table, or {@code null} when there is no decision plane
   * @param local   the local TopK detector
   */
  public HeatView(@Nullable HeatDirectory cluster, HotKeyDetector local) {
    this(cluster, local, null);
  }

  /**
   * Creates the composed view over the two heat sources.
   *
   * @param cluster the cluster lease table, or {@code null} when there is no decision plane
   * @param local   the local TopK detector
   * @param health  the cluster health view, or {@code null} when no cluster plane is wired
   */
  public HeatView(@Nullable HeatDirectory cluster, HotKeyDetector local, @Nullable HealthView health) {
    this.cluster = cluster;
    this.local = local;
    this.health = health;
  }

  /**
   * Whether the Worker cluster is currently healthy ({@code false} when no Worker plane is wired).
   * Consults {@link HealthView} directly when present so health remains accurate even when the
   * decision plane is disabled.
   */
  public boolean isClusterHealthy() {
    if (health != null) {
      return health.isClusterHealthy();
    }
    return cluster != null && cluster.isClusterHealthy();
  }

  /**
   * Number of currently alive Workers ({@code 0} when no Worker plane is wired).
   * Consults {@link HealthView} directly when present so liveness remains accurate even when the
   * decision plane is disabled.
   */
  public int aliveWorkers() {
    if (health != null) {
      return health.aliveWorkerCount();
    }
    return cluster != null ? cluster.aliveWorkers() : 0;
  }

  /**
   * Whether a valid Worker lease currently holds the key. Reads the lease table, so it is more
   * expensive than {@link #isLocalHot(String)} and answers {@code false} when the deployment has no
   * Worker plane at all.
   *
   * @param key the business key
   * @return whether a valid cluster lease holds the key
   */
  public boolean isClusterHot(String key) {
    return cluster != null && cluster.isClusterHot(key);
  }

  /**
   * The live cluster lease governing {@code key}, or {@code null} when the key is cold or the
   * deployment has no Worker plane. A read-only administrative projection: it records no access and
   * never prunes.
   *
   * @param key the business key
   * @return the live HOT lease, or {@code null}
   */
  public @Nullable HeatLease clusterLease(String key) {
    return cluster == null ? null : cluster.leaseOf(key);
  }

  /**
   * Whether this instance's local TopK currently holds the key. Cheap: it reads the local sketch
   * and never touches the lease table.
   *
   * @param key the business key
   * @return whether the local TopK holds the key
   */
  public boolean isLocalHot(String key) {
    return local.contains(key);
  }

  /**
   * Whether either source considers the key hot. The local sketch is checked first and
   * short-circuits, so a locally hot key never pays for a lease-table lookup.
   *
   * @param key the business key
   * @return whether either source considers the key hot
   */
  public boolean isHot(String key) {
    return isLocalHot(key) || isClusterHot(key);
  }

  /**
   * Whether {@code trigger} accepts the key, querying only the sources it allows: {@code OFF}
   * reads nothing, {@code LOCAL} never touches the lease table, {@code CLUSTER} never touches the
   * local sketch, and {@code ANY} stops at the first hit.
   *
   * @param trigger the trigger mask
   * @param key     the business key
   * @return whether the trigger accepts the key
   */
  public boolean matches(HeatTrigger trigger, String key) {
    return (trigger.allowsLocal() && isLocalHot(key)) || (trigger.allowsCluster() && isClusterHot(key));
  }
}
