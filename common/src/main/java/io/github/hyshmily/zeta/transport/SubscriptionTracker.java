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
package io.github.hyshmily.zeta.transport;

import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.policy.SubscriptionMode;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Resolves and tracks an App's active {@link PrefixSubscription} across startup and runtime.
 *
 * <p>In {@link SubscriptionMode#AUTO}, any uncovered key, ancestor-uncovered prefix, or late
 * unbounded annotation escalates once to {@link PrefixSubscription#WILDCARD} and notifies the
 * registered transport listener.
 */
@Slf4j
@Internal
public final class SubscriptionTracker {

  private final SubscriptionMode mode;
  private final KeyRedactor keyRedactor;
  private final List<String> configuredSubscriptions;
  private final AtomicBoolean escalated = new AtomicBoolean();
  private final AtomicBoolean strictWarned = new AtomicBoolean();

  private volatile boolean resolved;
  private volatile @Nullable Consumer<PrefixSubscription> listener;
  private volatile PrefixSubscription current = PrefixSubscription.WILDCARD;

  /**
   * Creates a tracker with the configured mode, explicit YAML subscriptions, and key redactor.
   *
   * @param mode                    the subscription mode ({@code AUTO}, {@code STRICT}, or {@code ALL})
   * @param configuredSubscriptions entries bound from {@code zeta.cluster.subscriptions}
   * @param keyRedactor             redactor applied to keys and prefixes in warning logs
   */
  public SubscriptionTracker(
    SubscriptionMode mode,
    Collection<String> configuredSubscriptions,
    KeyRedactor keyRedactor
  ) {
    this.mode = Objects.requireNonNull(mode, "mode must not be null");
    this.keyRedactor = Objects.requireNonNull(keyRedactor, "keyRedactor must not be null");
    List<String> validated = new ArrayList<>(configuredSubscriptions.size());
    for (String entry : configuredSubscriptions) {
      PrefixSubscription.requireValidEntry(entry);
      validated.add(entry);
    }
    this.configuredSubscriptions = List.copyOf(validated);
  }

  /**
   * Resolves the initial subscription after policy validation completes and before transport links
   * open.
   *
   * @param registrySubscriptions entries added through {@code KeyPolicyRegistry.subscribe(...)}
   * @param declaredPrefixes      leading literals from frozen {@code KeyPolicyStore} patterns
   * @param annotationPrefixes    static leading literals collected by {@code PlanResolver}
   * @param hasUnboundedDynamicKey whether any scanned annotation lacks a static leading literal
   * @param hasFallbackLoader     whether a fallback single or batch loader is registered
   * @param hasCustomCallbacks    whether any custom listener or non-default policy bean is present
   * @param customCallbackReason  human-readable list of custom callback types, or {@code null}
   */
  public void resolve(
    Set<String> registrySubscriptions,
    Set<String> declaredPrefixes,
    Set<String> annotationPrefixes,
    boolean hasUnboundedDynamicKey,
    boolean hasFallbackLoader,
    boolean hasCustomCallbacks,
    @Nullable String customCallbackReason
  ) {
    Set<String> explicit = new LinkedHashSet<>(configuredSubscriptions.size() + registrySubscriptions.size());
    explicit.addAll(configuredSubscriptions);
    explicit.addAll(registrySubscriptions);

    Set<String> combined = new LinkedHashSet<>(explicit);
    combined.addAll(declaredPrefixes);
    combined.addAll(annotationPrefixes);

    PrefixSubscription initial = switch (mode) {
      case ALL -> PrefixSubscription.WILDCARD;
      case STRICT -> PrefixSubscription.of(combined);
      case AUTO -> resolveAuto(
        explicit,
        combined,
        hasUnboundedDynamicKey,
        hasFallbackLoader,
        hasCustomCallbacks,
        customCallbackReason
      );
    };

    this.current = initial;
    this.resolved = true;
    log.info(
      "Resolved downlink subscription: mode={}, wildcard={}, prefixes={}",
      mode,
      initial.isWildcard(),
      initial.prefixes().size()
    );
    Consumer<PrefixSubscription> cb = listener;
    if (cb != null) {
      cb.accept(initial);
    }
  }

  private static PrefixSubscription resolveAuto(
    Set<String> explicit,
    Set<String> combined,
    boolean hasUnboundedDynamicKey,
    boolean hasFallbackLoader,
    boolean hasCustomCallbacks,
    @Nullable String customCallbackReason
  ) {
    if (explicit.contains("*")) {
      return PrefixSubscription.WILDCARD;
    }
    if (hasCustomCallbacks && explicit.isEmpty()) {
      log.info(
        "Subscription AUTO resolved to wildcard (*) because {} is registered without explicit zeta.cluster.subscriptions or KeyPolicyRegistry.subscribe(...)",
        customCallbackReason == null ? "a custom callback" : customCallbackReason
      );
      return PrefixSubscription.WILDCARD;
    }
    if (hasUnboundedDynamicKey) {
      log.info(
        "Subscription AUTO resolved to wildcard (*) because an annotation declares an unbounded dynamic key expression without a literal prefix"
      );
      return PrefixSubscription.WILDCARD;
    }
    if (hasFallbackLoader) {
      log.info("Subscription AUTO resolved to wildcard (*) because a fallback loader is registered");
      return PrefixSubscription.WILDCARD;
    }
    if (combined.isEmpty()) {
      return PrefixSubscription.WILDCARD;
    }
    return PrefixSubscription.of(combined);
  }

  /** Returns the configured {@link SubscriptionMode}. */
  public SubscriptionMode mode() {
    return mode;
  }

  /** Returns the active canonical subscription. */
  public PrefixSubscription current() {
    return current;
  }

  /** Returns whether {@link SubscriptionMode#AUTO} has escalated to wildcard at runtime. */
  public boolean isEscalated() {
    return escalated.get();
  }

  /** Registers the listener notified on subscription resolution or runtime escalation. */
  public void setListener(@Nullable Consumer<PrefixSubscription> listener) {
    this.listener = listener;
  }

  /** Observes one key outside the L1 read-hit fast path. */
  public void observeKey(String key) {
    PrefixSubscription cur = current;
    if (dormant(cur) || cur.matchesKey(key)) {
      return;
    }
    handleUncovered("key", key, true);
  }

  /** Observes a batch of keys from one tide flush with a single wildcard check. */
  public void observeKeys(String[] keys, int size) {
    PrefixSubscription cur = current;
    if (dormant(cur)) {
      return;
    }
    for (int i = 0; i < size; i++) {
      String key = keys[i];
      if (!cur.matchesKey(key)) {
        handleUncovered("key", key, true);
        return;
      }
    }
  }

  /** Observes a prefix sweep or late annotation literal, requiring full ancestor coverage. */
  public void observePrefix(String prefix) {
    PrefixSubscription cur = current;
    if (dormant(cur) || cur.matchesKey(prefix)) {
      return;
    }
    handleUncovered("prefix", prefix, true);
  }

  /** Observes a late-scanned annotation with no proven static leading literal. */
  public void observeUnbounded() {
    if (dormant(current)) {
      return;
    }
    handleUncovered("annotation", "<unbounded-dynamic-key>", false);
  }

  private boolean dormant(PrefixSubscription cur) {
    return !resolved || cur.isWildcard() || (mode == SubscriptionMode.STRICT && strictWarned.get());
  }

  private void handleUncovered(String kind, String target, boolean redact) {
    if (mode == SubscriptionMode.AUTO) {
      if (escalated.compareAndSet(false, true)) {
        current = PrefixSubscription.WILDCARD;
        log.warn(
          "Subscription AUTO escalated to wildcard (*) after observing uncovered {} '{}'; declare it in zeta.cluster.subscriptions or KeyPolicyRegistry.subscribe(...) to keep a narrow subscription",
          kind,
          formatTarget(target, redact)
        );
        Consumer<PrefixSubscription> cb = listener;
        if (cb != null) {
          cb.accept(PrefixSubscription.WILDCARD);
        }
      }
    } else if (mode == SubscriptionMode.STRICT && strictWarned.compareAndSet(false, true)) {
      log.warn(
        "Subscription STRICT does not cover {} '{}'; Worker decisions and peer sync for this scope will not be delivered. Declare it in zeta.cluster.subscriptions or KeyPolicyRegistry.subscribe(...)",
        kind,
        formatTarget(target, redact)
      );
    }
  }

  private String formatTarget(String target, boolean redact) {
    return redact ? Objects.requireNonNullElse(keyRedactor.redact(target), "<null>") : target;
  }
}
