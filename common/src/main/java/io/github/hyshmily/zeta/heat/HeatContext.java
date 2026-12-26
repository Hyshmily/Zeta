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

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import org.jspecify.annotations.Nullable;

/**
 * The read-only facts an applied Worker decision settled, shared by {@link HotContext} and
 * {@link CoolContext}.
 *
 * <p><b>Lifecycle.</b> One instance belongs to one applied HOT or COOL and is created on the
 * ordered decision dispatcher thread; it is never reused or cached across decisions. A
 * {@link HeatPolicy} may keep the reference, and the facts it exposes stay frozen at that
 * decision, while the entry and heat queries answer for the moment they are called.
 *
 * <p><b>Read-only by construction.</b> The context has no write handle: it cannot put, evict or
 * rewrite a TTL, and no operation records an access, so a background load or a renewal never
 * manufactures heat on the node that spent it. Every action re-checks the key's policy itself; a
 * caller cannot bypass a {@code keepWarm = OFF} declaration through this interface.
 *
 * <p><b>Threading.</b> Every method is called on the decision dispatcher thread. The loads on
 * {@link HotContext} are asynchronous and return a {@link java.util.concurrent.CompletionStage};
 * a policy must not block on I/O here.
 */
public sealed interface HeatContext permits HotContext, CoolContext {
  /**
   * The business key this decision is about, exactly as the caller wrote it: {@code users:42},
   * {@code home_banner}, whatever string the intercepted call produced.
   *
   * <p>There is no envelope to unwrap and no codec to reverse: the key is the caller's own text, so
   * a policy passes it to its repository unchanged and {@link #inPrefix(String)} is the only
   * structural question it can answer. Read from the frozen decision, so it still answers after the
   * entry is gone.
   *
   * @return the business key
   */
  String key();

  /**
   * The decision that produced this context, as applied: its kind, decision version, epoch and
   * issuing Worker node. The decision version orders Worker broadcasts and is orthogonal to
   * {@link EntryView#dataVersion()}, which the receiving node allocates for the entry itself.
   * Read-only; it carries no payload and no write capability.
   *
   * @return the applied decision
   */
  WorkerDecision decision();

  /**
   * Whether this decision arrived in a connect-time {@code HotSnapshot} rather than as a live
   * broadcast. A snapshot is the whole hot set at once, so a policy that prewarms should usually
   * skip it or stagger the work: treating the snapshot as a live burst is what turns a cold start
   * into a source stampede.
   *
   * @return whether the decision came from a snapshot
   */
  boolean fromSnapshot();

  /**
   * Whether this key sits under {@code prefix}.
   *
   * <p>The only structural test a flat key supports, and the reason it is a prefix rather than an
   * equality: a caller groups keys by writing them that way ({@code users:42} under {@code users:}),
   * so reachability is {@code startsWith} and nothing else. The caller owns the separator — pass
   * {@code users:} when a {@code users_audit} key must not match.
   *
   * @param prefix the key prefix to test, non-null and non-blank
   * @return whether {@link #key()} starts with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  default boolean inPrefix(String prefix) {
    return CacheKeysPolicy.startsWith(prefix, key());
  }

  /**
   * Strips {@code prefix} from {@link #key()} when it matches, or returns {@code null} otherwise.
   *
   * @param prefix the key prefix to strip, non-null and non-blank
   * @return the key suffix after {@code prefix}, or {@code null} when {@link #key()} does not
   *         start with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  default @Nullable String stripPrefix(String prefix) {
    return CacheKeysPolicy.stripPrefix(prefix, key());
  }

  /**
   * A snapshot of the resident entry, or {@code null} when none is resident. A resident past its
   * hard deadline is still returned, with {@link EntryView#isHardExpired()} set, so a policy can
   * tell "absent" from "present but unusable"; {@link #hasLiveEntry()} is the servable-only form.
   *
   * <p>The snapshot is advisory: the entry may change before an action applies. {@link EntryView#value()}
   * is the entry's own reference, not a copy — treat it as read-only. One clock sample drives the
   * snapshot and both expiry judgments, and the read is quiet: a policy's probe never counts as an
   * access or reaches the frequency sketch.
   *
   * @return the entry snapshot, or {@code null}
   */
  @Nullable
  EntryView entry();

  /**
   * Whether a servable entry is resident: present and not past its hard deadline. A soft-expired
   * but still servable entry answers {@code true}. This is the precondition for
   * {@link HotContext#armKeepWarm()}; a hard-expired entry is not live, even though
   * {@link #entry()} still returns it.
   *
   * @return whether the key has a live resident
   */
  boolean hasLiveEntry();

  /**
   * Whether this instance's local TopK currently holds the key. Cheap: it reads the local sketch
   * and never touches the lease table. Local membership is its own renewal evidence.
   *
   * @return whether the local TopK holds the key
   */
  boolean isLocalHot();

  /**
   * Whether a valid Worker lease currently holds the key. Reads the lease table, so it is more
   * expensive than {@link #isLocalHot()} and can be {@code false} for a genuinely hot key when the
   * deployment has no Worker plane at all — heat is then local-only, and a caller must not read
   * this as "the cluster says cold".
   *
   * @return whether a live cluster lease holds the key
   */
  boolean isClusterHot();

  /**
   * Whether either heat source holds the key. The order is the contract: the local sketch is
   * checked first and short-circuits, so a locally hot key never pays for a lease-table lookup.
   *
   * @return whether the key is locally or cluster hot
   */
  default boolean isHot() {
    return isLocalHot() || isClusterHot();
  }

  /**
   * Whether a local renewal task is currently armed for this key. A state query, not a policy
   * judgment: it never arms, re-arms or probes anything.
   *
   * @return whether a renewal cycle is waiting for this key
   */
  boolean isKeepWarmArmed();

  /**
   * The key's effective policy as a read-only projection: the TTL baseline, both triggers and the
   * layer that decided each, whether single-key and batch loaders exist and whether the global
   * switch is on. One resolution, no internal type, and no handle to the loader itself.
   *
   * @return the effective policy projection
   */
  KeyPolicyView policy();
}
