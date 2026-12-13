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
package io.github.hyshmily.zeta.policy;

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.util.Internal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * The default {@link WarmRegistry}: one declaration per key pattern, carrying the pattern's
 * triggers, its static TTL and its loader.
 *
 * <p><b>No adaptation layer.</b> The loader is stored as a {@link CacheLoader} over the business
 * key because the key held by the background planes is already the string the loader wants.
 */
@Internal
public final class DefaultWarmRegistry implements WarmRegistry {

  private final KeyPolicyRegistry policies;

  /** Builders created and not yet published; startup-only, single-threaded by contract. */
  private final List<Registration> pending = new ArrayList<>();

  private DefaultWarmRegistry(KeyPolicyRegistry policies) {
    this.policies = policies;
  }

  /**
   * Creates the default registry. Container wiring, not an extension point.
   *
   * @param policies the key policy registry this declaration set freezes
   * @return the registry
   */
  public static DefaultWarmRegistry create(KeyPolicyRegistry policies) {
    return new DefaultWarmRegistry(policies);
  }

  /**
   * Rejects every builder that was created and never published. Called once after all configurers
   * ran and before the policy registry freezes, so a forgotten {@link KeyRegistration#register()}
   * fails startup with the pattern instead of silently dropping the declaration.
   *
   * @throws IllegalStateException when a builder was never registered
   */
  public void assertFullyRegistered() {
    if (pending.isEmpty()) {
      return;
    }
    StringBuilder patterns = new StringBuilder();
    for (Registration registration : pending) {
      if (!patterns.isEmpty()) {
        patterns.append(", ");
      }
      patterns.append('\'').append(CacheKeysPolicy.formatForLog(registration.pattern.raw())).append('\'');
    }
    throw new IllegalStateException(
      "warm pattern declarations were never registered: " + patterns + "; call register() on each builder"
    );
  }

  @Override
  public KeyRegistration pattern(String pattern) {
    Registration registration = new Registration(KeyPattern.parse(pattern));
    pending.add(registration);
    return registration;
  }

  @Override
  @SuppressWarnings("unchecked")
  public void fallbackLoader(CacheLoader<String, ?> loader) {
    // The widening is the public contract; the registry stores the deployment-wide loader behind
    // its own Object-typed field, exactly as a pattern-scoped loader is stored.
    policies.setFallbackLoader((CacheLoader<String, Object>) Objects.requireNonNull(loader, "loader"));
  }

  /** One pattern's declaration: both triggers, the TTL vocabulary, one loader and one publication. */
  private final class Registration implements KeyRegistration {

    /** The parsed pattern; visible to {@link #assertFullyRegistered()} for its message. */
    final KeyPattern pattern;

    /** The declared soft window ({@code 0} = inherit the global default, {@code -1} = disabled). */
    private long softTtlMs;

    /** The declared static hard TTL in milliseconds ({@code 0} = undeclared). */
    private long hardTtlMs;

    /** Set by {@link #register()}; a second publication is a caller error, not a no-op. */
    private boolean registered;

    private @Nullable HeatTrigger prewarm;
    private @Nullable HeatTrigger keepWarm;

    /** The bound loader, or {@code null} when this declaration manages policy only. */
    private @Nullable CacheLoader<String, Object> loader;

    private Registration(KeyPattern pattern) {
      this.pattern = pattern;
    }

    @Override
    public KeyRegistration prewarm(HeatTrigger trigger) {
      assertNotRegistered();
      this.prewarm = Objects.requireNonNull(trigger, "trigger");
      return this;
    }

    @Override
    public KeyRegistration keepWarm(HeatTrigger trigger) {
      assertNotRegistered();
      this.keepWarm = Objects.requireNonNull(trigger, "trigger");
      return this;
    }

    @Override
    public KeyRegistration ttl(Duration hardTtl) {
      declareTtl(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"), 0L);
      return this;
    }

    @Override
    public KeyRegistration ttl(Duration hardTtl, @Nullable Duration softTtl) {
      declareTtl(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"), requireSoftTtlMs(softTtl));
      return this;
    }

    @Override
    public KeyRegistration ttlPermanent() {
      declareTtl(Long.MAX_VALUE, 0L);
      return this;
    }

    @Override
    public KeyRegistration ttlPermanent(@Nullable Duration softTtl) {
      declareTtl(Long.MAX_VALUE, requireSoftTtlMs(softTtl));
      return this;
    }

    private static long requireSoftTtlMs(@Nullable Duration softTtl) {
      return softTtl == null ? -1L : TtlPolicy.requireDurationMs(softTtl, "softTtl");
    }

    /**
     * Records one TTL declaration. A second call is a caller error, not a last-writer-wins update:
     * the pattern would otherwise be pinned by whichever line ran last, invisibly.
     *
     * @param hardMs the declared hard lifetime in milliseconds ({@link Long#MAX_VALUE} = permanent)
     * @param softMs the declared soft window in the declaration vocabulary
     */
    private void declareTtl(long hardMs, long softMs) {
      assertNotRegistered();
      if (this.hardTtlMs != 0L) {
        throw new IllegalStateException(
          "pattern '" + displayPattern() + "' TTL is already declared; keep one declaration"
        );
      }
      this.hardTtlMs = hardMs;
      this.softTtlMs = softMs;
    }

    @Override
    @SuppressWarnings("unchecked")
    public KeyRegistration loader(CacheLoader<String, ?> loader) {
      assertNotRegistered();
      if (this.loader != null) {
        throw new IllegalStateException("pattern '" + displayPattern() + "' loader is already set");
      }
      this.loader = (CacheLoader<String, Object>) Objects.requireNonNull(loader, "loader");
      return this;
    }

    private void assertNotRegistered() {
      if (registered) {
        throw new IllegalStateException(
          "pattern '" + displayPattern() + "' is already registered; one builder publishes exactly once"
        );
      }
    }

    private String displayPattern() {
      return CacheKeysPolicy.formatForLog(pattern.raw());
    }

    /**
     * Publish this declaration. A builder must declare a loader, a trigger or a TTL; the pattern is
     * handed to the registry exactly as written.
     *
     * @throws IllegalStateException when the builder declares none of a loader, a trigger and a TTL,
     *                               or when it was already published
     */
    @Override
    public void register() {
      assertNotRegistered();
      if (loader == null && prewarm == null && keepWarm == null && hardTtlMs == 0L) {
        throw new IllegalStateException("pattern '" + displayPattern() + "' declares no loader, no trigger and no TTL");
      }
      // The registry resolves the declaration against the live configuration, so the snapshot
      // publishes a concrete lifetime rather than the declaration vocabulary.
      TtlContract ttl = hardTtlMs == 0L ? null : policies.resolveDeclaredTtl(hardTtlMs, softTtlMs);
      policies.registerProgrammaticPattern(pattern, prewarm, keepWarm, loader, ttl);
      pending.remove(this);
      registered = true;
    }
  }
}
