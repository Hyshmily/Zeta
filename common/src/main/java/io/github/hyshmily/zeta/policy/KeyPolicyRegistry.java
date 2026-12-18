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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.policy.KeyPolicyView.Source;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.Merge;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * The one resolution point for a key's TTL and background-warming contract.
 *
 * <p><b>Settlement.</b> A key resolves by <b>exact pattern, then longest matching prefix, then the
 * global default</b>. Inside one pattern the dimensions resolve by <b>YAML override, then
 * programmatic registration, then the nearest parent prefix, then the global default</b>. The
 * inheritance is expanded once, at freeze, so the runtime path is one exact lookup, one
 * {@code startsWith} scan in longest-first order, or the default.
 *
 * <p><b>Inheritance.</b> A narrow pattern inherits what it does not declare from its nearest wider
 * prefix — its loader, its TTL and the other trigger — so an operator's emergency
 * {@code "users:vip:*": prewarm: OFF} keeps the value path and lifetime the wider rule declared.
 * A narrow pattern that declared fewer dimensions than its parent would otherwise erase them.
 *
 * <p><b>One owner per dimension.</b> The loader and the TTL belong to the programmatic registration:
 * a YAML override carries neither, and a second programmatic loader or a different TTL for one
 * pattern is refused rather than ranked. The two triggers additionally accept the override.
 *
 * <p><b>Thread-safety.</b> Registration happens while beans are being created; reads happen on
 * decision, prewarm and scheduler threads. All maps are concurrent and their values immutable.
 * Writers serialize on one lock: a registration that raced {@link #validateAndFreeze()} would
 * otherwise land after the snapshot it should have been part of, or observe a half-frozen registry.
 *
 * <p><b>No engine dependency.</b> This class reads configuration and builds policies; it never
 * touches the cache, {@code SingleFlight} or a Spring bean directly, so the circuit breaker can
 * share its longest-prefix rule without creating an injection cycle.
 */
@Internal
@Slf4j
public final class KeyPolicyRegistry {

  /**
   * The shard a key no pattern governs falls into. An exact rule literally named {@code _default}
   * shares this bucket, which is harmless: both answer to the same failure domain.
   */
  public static final String DEFAULT_SHARD = "_default";

  /**
   * Ascending literal length with prefix patterns before exact keys of the same literal, so every
   * parent (including {@code "users:*"} before exact {@code "users:"}) is computed before its child.
   */
  private static final Comparator<KeyPattern> PARENTS_FIRST = Comparator.comparingInt((KeyPattern pattern) ->
    pattern.literal().length()
  )
    .thenComparing(KeyPattern::literal)
    .thenComparing(pattern -> !pattern.prefix());

  private final ZetaProperties properties;
  /** Serializes every writer against the freeze; see the class's thread-safety note. */
  private final Object writeLock = new Object();
  private final Map<KeyPattern, TriggerOverride> yamlOverrides;
  private final ConcurrentMap<KeyPattern, ProgrammaticWarm> programmatic = new ConcurrentHashMap<>();

  private volatile @Nullable CacheLoader<String, Object> fallbackLoader;
  private volatile @Nullable TtlContract cachedLiveDefault;
  /**
   * The frozen policies, the default policy and the scheduler aggregates, published as one immutable
   * object so a reader cannot observe two generations at once.
   */
  private volatile @Nullable FrozenSnapshot frozen;

  /**
   * Creates the registry from the configured global defaults and overrides.
   *
   * @param properties the live configuration supplying global defaults
   * @throws IllegalArgumentException when a configured override name is not a legal pattern
   */
  public KeyPolicyRegistry(ZetaProperties properties) {
    this.properties = Objects.requireNonNull(properties, "properties");
    this.yamlOverrides = buildOverrides(properties.getWarm().getOverrides());
  }

  /**
   * Whether background warming may spend a source load at all. Read live, not at freeze time: the
   * switch exists for an operator to close during a source outage, and a frozen answer would keep
   * prewarming and cold peer REFRESHes running until the application restarted.
   *
   * @return {@code true} when prewarm and keep-warm are enabled
   */
  public boolean isWarmEnabled() {
    return properties.getWarm().isEnabled();
  }

  /**
   * Registers one pattern's declaration.
   *
   * <p>A pattern is registered once per dimension: two loaders, or two different static TTLs, for
   * one pattern are a second owner rather than a merge, and the precedence chain cannot rank two
   * values of the same layer. Repeated identical trigger or TTL declarations are idempotent; a
   * second loader registration for the same pattern is refused.
   *
   * @param pattern  the key pattern ({@code "users:*"} or an exact key)
   * @param prewarm  the trigger for loading a missing entry, or {@code null} to inherit
   * @param keepWarm the trigger for renewing a resident entry, or {@code null} to inherit
   * @param loader   the pattern-scoped loader receiving the business key, or {@code null}
   * @param ttl      the pattern's static TTL declaration, or {@code null} to inherit
   * @throws IllegalStateException when the registry is already frozen, the pattern already declares
   *                               a background loader, or it already declares a different TTL
   */
  public void registerProgrammaticPattern(
    KeyPattern pattern,
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm,
    @Nullable CacheLoader<String, ?> loader,
    @Nullable TtlDeclaration ttl
  ) {
    String display = CacheKeysPolicy.formatForLog(pattern.raw());
    synchronized (writeLock) {
      assertNotFrozen("register pattern '" + display + "'");
      programmatic.compute(pattern, (key, existing) -> {
        if (existing == null) {
          return new ProgrammaticWarm(prewarm, keepWarm, loader, ttl);
        }
        if (existing.loader() != null && loader != null) {
          throw new IllegalStateException(
            "pattern '" + display + "' already has a background loader; keep one registration"
          );
        }
        if (existing.ttl() != null && ttl != null && !existing.ttl().equals(ttl)) {
          throw new IllegalStateException(
            "pattern '" + display + "' already declares a different TTL; keep one declaration"
          );
        }
        return new ProgrammaticWarm(
          Merge.mergeOrThrow(
            existing.prewarm(),
            prewarm,
            () -> "conflicting prewarm declarations for pattern '" + display + "'"
          ),
          Merge.mergeOrThrow(
            existing.keepWarm(),
            keepWarm,
            () -> "conflicting keepWarm declarations for pattern '" + display + "'"
          ),
          loader != null ? loader : existing.loader(),
          ttl != null ? ttl : existing.ttl()
        );
      });
      TriggerOverride yaml = yamlOverrides.get(pattern);
      if (
        yaml != null && ((yaml.prewarm() != null && prewarm != null) || (yaml.keepWarm() != null && keepWarm != null))
      ) {
        log.warn(
          "YAML warm override shadows the programmatic trigger registration for pattern '{}'; the override wins",
          display
        );
      }
    }
  }

  /**
   * Registers the deployment-wide fallback used when a key matches no pattern that declares a
   * loader.
   *
   * @param loader the fallback loader (never {@code null})
   * @throws NullPointerException  when {@code loader} is {@code null}
   * @throws IllegalStateException when the registry is already frozen, or a fallback loader is
   *                               already registered
   */
  public void setFallbackLoader(CacheLoader<String, Object> loader) {
    Objects.requireNonNull(loader, "loader");
    synchronized (writeLock) {
      assertNotFrozen("set the fallback loader");
      if (fallbackLoader != null) {
        throw new IllegalStateException("a fallback loader is already registered; keep one registration");
      }
      this.fallbackLoader = loader;
    }
  }

  /**
   * Validates every declared pattern and freezes the registry into an immutable snapshot.
   *
   * <p>An active trigger without a loader, or an override naming a pattern nothing declares and no
   * prefix covers, would fail on the first key — so both fail here instead. Once frozen, the hot path
   * is one lookup.
   *
   * @throws IllegalStateException when an active pattern has no loader, or an override names a
   *                               pattern no declaration and no prefix covers
   */
  public void validateAndFreeze() {
    synchronized (writeLock) {
      freezeLocked();
    }
  }

  /** Validates and publishes the snapshot. */
  @GuardedBy("writeLock")
  private void freezeLocked() {
    if (frozen != null) {
      return;
    }
    List<KeyPattern> patterns = declaredPatterns(true);
    Map<KeyPattern, FrozenEntry> byPattern = computeAll(patterns);

    ResolvedKeyPolicy defaultPolicy = defaultPolicyOf();
    validateActivePolicy(null, defaultPolicy);
    FrozenEntry defaultEntry = new FrozenEntry(defaultPolicy, false, false);
    boolean activeKeepWarm = isKeepWarmActive(defaultPolicy);
    boolean activeLocalPrewarm = isLocalPrewarmActive(defaultPolicy);

    List<KeyPattern> prefixes = new ArrayList<>();
    Map<String, FrozenEntry> exactPolicies = new LinkedHashMap<>();
    for (KeyPattern pattern : patterns) {
      FrozenEntry entry = Objects.requireNonNull(byPattern.get(pattern));
      ResolvedKeyPolicy policy = entry.policy();
      validateActivePolicy(pattern, policy);
      activeKeepWarm |= isKeepWarmActive(policy);
      activeLocalPrewarm |= isLocalPrewarmActive(policy);
      if (pattern.prefix()) {
        prefixes.add(pattern);
      } else {
        exactPolicies.put(pattern.literal(), entry);
      }
    }
    // Longest first: patterns is ascending by literal length, so reading prefixes in reverse order
    // makes the runtime scan stop at the most specific match on its first hit.
    int prefixCount = prefixes.size();
    String[] literals = new String[prefixCount];
    FrozenEntry[] prefixPolicies = new FrozenEntry[prefixCount];
    for (int i = 0; i < prefixCount; i++) {
      KeyPattern pattern = prefixes.get(prefixCount - 1 - i);
      literals[i] = pattern.literal();
      prefixPolicies[i] = Objects.requireNonNull(byPattern.get(pattern));
    }

    this.frozen = new FrozenSnapshot(
      Map.copyOf(exactPolicies),
      literals,
      prefixPolicies,
      Map.copyOf(byPattern),
      defaultEntry,
      activeKeepWarm,
      activeLocalPrewarm
    );
    log.debug(
      "key policy frozen: {} exact, {} prefix, default prewarm={} keepWarm={}",
      exactPolicies.size(),
      prefixCount,
      defaultPolicy.prewarm(),
      defaultPolicy.keepWarm()
    );
  }

  /**
   * Every declared pattern, parents first, so an inheriting pattern is computed after the pattern it
   * inherits from.
   *
   * @param validateOverrides whether to validate that every YAML override is covered by a
   *                          programmatic declaration, a declared prefix, or a fallback loader
   * @return the declared patterns in ascending literal length
   * @throws IllegalStateException when {@code validateOverrides} is {@code true}, an override names
   *                               a pattern no declaration and no prefix covers, and no fallback
   *                               loader could serve it
   */
  private List<KeyPattern> declaredPatterns(boolean validateOverrides) {
    Set<KeyPattern> parsed = new LinkedHashSet<>(programmatic.keySet());
    if (!yamlOverrides.isEmpty()) {
      List<KeyPattern> declaredPrefixes = validateOverrides
        ? parsed.stream().filter(KeyPattern::prefix).toList()
        : List.of();
      for (KeyPattern override : yamlOverrides.keySet()) {
        if (validateOverrides && !coveredByDeclaration(override, declaredPrefixes)) {
          // A narrowing override legitimately introduces a pattern nothing else declares, as long as a
          // declared prefix covers it. One that nothing covers can never take effect unless a fallback
          // loader serves its keys — so it is a warning there and a startup failure otherwise: an
          // emergency stop that silently does nothing is the accident this check prevents.
          String display = CacheKeysPolicy.formatForLog(override.raw());
          if (fallbackLoader == null) {
            throw new IllegalStateException(
              "zeta.local.warm.overrides names unknown pattern '" +
                display +
                "'; register it in ZetaWarmConfigurer or check for typos"
            );
          }
          log.warn(
            "zeta.local.warm.overrides names pattern '{}', which no registration declares and no declared prefix covers; only the fallback loader can serve its keys",
            display
          );
        }
        parsed.add(override);
      }
    }
    List<KeyPattern> patterns = new ArrayList<>(parsed);
    patterns.sort(PARENTS_FIRST);
    return patterns;
  }

  /**
   * Whether a declared rule already covers {@code pattern}: it matches a registered declaration
   * (exact or prefix), or a declared prefix is one of its ancestors.
   */
  private boolean coveredByDeclaration(KeyPattern pattern, List<KeyPattern> declaredPrefixes) {
    if (programmatic.containsKey(pattern)) {
      return true;
    }
    for (KeyPattern candidate : declaredPrefixes) {
      if (candidate.isParentOf(pattern)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Computes every declared pattern's merged policy, parents first. The one place inheritance is
   * expanded, so the snapshot and the pre-freeze answer cannot disagree.
   *
   * @param patterns the declared patterns in ascending literal length
   * @return the merged policy per pattern
   */
  private Map<KeyPattern, FrozenEntry> computeAll(List<KeyPattern> patterns) {
    Map<KeyPattern, FrozenEntry> computed = new LinkedHashMap<>(CollectionSizing.capacity(patterns.size()));
    List<KeyPattern> computedPrefixes = new ArrayList<>();
    for (KeyPattern pattern : patterns) {
      FrozenEntry parent = nearestParent(pattern, computedPrefixes, computed);
      Declared merged = merge(ownDeclaration(pattern), parent);
      TtlDeclaration mergedTtl = merged.ttl();
      boolean hardDeclared = mergedTtl != null && mergedTtl.hardTtlMs() > 0L;
      boolean softDeclared = mergedTtl != null && mergedTtl.softTtlMs() != 0L;
      computed.put(pattern, new FrozenEntry(resolved(merged), hardDeclared, softDeclared));
      if (pattern.prefix()) {
        computedPrefixes.add(pattern);
      }
    }
    return computed;
  }

  /**
   * The nearest wider prefix among the prefixes already computed: walking ascending-length order in
   * reverse hits the strictly longest parent prefix first.
   */
  private static @Nullable FrozenEntry nearestParent(
    KeyPattern pattern,
    List<KeyPattern> computedPrefixes,
    Map<KeyPattern, FrozenEntry> computed
  ) {
    for (int i = computedPrefixes.size() - 1; i >= 0; i--) {
      KeyPattern candidate = computedPrefixes.get(i);
      if (candidate.isParentOf(pattern)) {
        return computed.get(candidate);
      }
    }
    return null;
  }

  /**
   * Folds this pattern's own declaration over its parent's answer. The own value wins where it is
   * declared; everything else — including the source attribution — is inherited unchanged. A parent
   * that carried no TTL declaration leaves {@code ttl} undeclared so live global TTL updates still
   * reach the child.
   */
  private static Declared merge(Declared own, @Nullable FrozenEntry parent) {
    if (parent == null) {
      return own;
    }
    ResolvedKeyPolicy base = parent.policy();
    TtlDeclaration ownTtl = own.ttl();
    long hard =
      ownTtl != null && ownTtl.hardTtlMs() > 0L
        ? ownTtl.hardTtlMs()
        : (parent.hardDeclared() ? base.ttl().hardTtlMs() : 0L);
    long soft =
      ownTtl != null && ownTtl.softTtlMs() != 0L
        ? ownTtl.softTtlMs()
        : (parent.softDeclared() ? (base.ttl().softTtlMs() == 0L ? -1L : base.ttl().softTtlMs()) : 0L);
    return new Declared(
      own.prewarm() != null ? own.prewarm() : base.prewarm(),
      own.prewarmSource() != null ? own.prewarmSource() : base.prewarmSource(),
      own.keepWarm() != null ? own.keepWarm() : base.keepWarm(),
      own.keepWarmSource() != null ? own.keepWarmSource() : base.keepWarmSource(),
      own.loader() != null ? own.loader() : base.loader(),
      TtlDeclaration.ofDeclared(hard, soft)
    );
  }

  /** One pattern's own declaration: the programmatic registration, overridden by the YAML triggers. */
  private Declared ownDeclaration(KeyPattern pattern) {
    ProgrammaticWarm declared = programmatic.get(pattern);
    TriggerOverride yaml = yamlOverrides.get(pattern);
    HeatTrigger progPrewarm = declared == null ? null : declared.prewarm();
    HeatTrigger progKeepWarm = declared == null ? null : declared.keepWarm();
    HeatTrigger yamlPrewarm = yaml == null ? null : yaml.prewarm();
    HeatTrigger yamlKeepWarm = yaml == null ? null : yaml.keepWarm();
    HeatTrigger prewarm = yamlPrewarm != null ? yamlPrewarm : progPrewarm;
    HeatTrigger keepWarm = yamlKeepWarm != null ? yamlKeepWarm : progKeepWarm;
    if (prewarm == null && keepWarm == null && declared == null) {
      return Declared.EMPTY;
    }
    return new Declared(
      prewarm,
      triggerSource(yamlPrewarm, progPrewarm),
      keepWarm,
      triggerSource(yamlKeepWarm, progKeepWarm),
      declared == null ? null : declared.loader(),
      declared == null ? null : declared.ttl()
    );
  }

  private static @Nullable Source triggerSource(@Nullable HeatTrigger yaml, @Nullable HeatTrigger programmatic) {
    if (yaml != null) {
      return Source.YAML_OVERRIDE;
    }
    return programmatic != null ? Source.PROGRAMMATIC : null;
  }

  /**
   * Assembles one pattern's policy from its merged declaration, filling an absent dimension with the
   * global default.
   */
  private ResolvedKeyPolicy resolved(Declared declared) {
    @SuppressWarnings("unchecked")
    CacheLoader<String, Object> loader =
      declared.loader() != null ? (CacheLoader<String, Object>) declared.loader() : fallbackLoader;
    TtlContract liveDefault = currentDefaultTtl();
    TtlContract ttl = declared.ttl() != null ? declared.ttl().resolve(liveDefault) : liveDefault;
    return new ResolvedKeyPolicy(
      ttl,
      declared.prewarm() != null ? declared.prewarm() : globalPrewarm(),
      declared.prewarmSource() != null ? declared.prewarmSource() : Source.GLOBAL,
      declared.keepWarm() != null ? declared.keepWarm() : globalKeepWarm(),
      declared.keepWarmSource() != null ? declared.keepWarmSource() : Source.GLOBAL,
      loader
    );
  }

  /**
   * Refuses a policy whose triggers would spend a load it cannot serve, naming the declaration so the
   * operator fixes that rather than the symptom.
   *
   * @param pattern the declared pattern, or {@code null} for the global default
   * @param policy  its resolved policy
   * @throws IllegalStateException when a trigger is on and no loader can serve it
   */
  private static void validateActivePolicy(@Nullable KeyPattern pattern, ResolvedKeyPolicy policy) {
    boolean active = policy.prewarm() != HeatTrigger.OFF || policy.keepWarm() != HeatTrigger.OFF;
    if (!active || policy.hasLoader()) {
      return;
    }
    String target =
      pattern == null ? "the global warm default" : "pattern '" + CacheKeysPolicy.formatForLog(pattern.raw()) + "'";
    throw new IllegalStateException(
      target +
        " activates prewarm=" +
        policy.prewarm() +
        " (" +
        policy.prewarmSource() +
        "), keepWarm=" +
        policy.keepWarm() +
        " (" +
        policy.keepWarmSource() +
        ") but has no background loader"
    );
  }

  private static boolean isKeepWarmActive(ResolvedKeyPolicy policy) {
    return policy.keepWarm() != HeatTrigger.OFF && policy.hasLoader();
  }

  /**
   * Whether this pattern can spend a <em>local admission</em> on a cold key: its prewarm trigger
   * accepts local heat and it has a loader. This is the aggregate the scheduler short-circuits on
   * before resolving a read key.
   */
  private static boolean isLocalPrewarmActive(ResolvedKeyPolicy policy) {
    return policy.prewarm().allowsLocal() && policy.hasLoader();
  }

  /**
   * Whether any pattern in this application can ever schedule a renewal. The scheduler asks this once
   * per tide: a deployment whose patterns all leave keep-warm off pays one boolean read instead of a
   * policy lookup and a heat probe per read key. Before the freeze the answer is {@code true},
   * because the registry can still gain a declaration.
   *
   * @return {@code true} when at least one pattern has a keep-warm trigger and a loader
   */
  public boolean hasActiveKeepWarm() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null || snapshot.activeKeepWarm();
  }

  /**
   * Whether any pattern in this application can ever spend a local admission on a cold key.
   *
   * @return {@code true} when at least one pattern prewarms from local heat and has a loader
   */
  public boolean hasActiveLocalPrewarm() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null || snapshot.activeLocalPrewarm();
  }

  /**
   * Resolves a key's effective policy into the loader-free public projection, adding the live global
   * warm switch.
   *
   * <p>The registry is the only holder of both halves — the frozen policy and the switch — so this
   * is the one place a {@link KeyPolicyView} is built: every extension point and the facade's warming
   * view project through here instead of pairing the two by hand.
   *
   * @param cacheKey the business key
   * @return the resolved TTL, triggers, sources and loader presence, plus the live warm switch
   */
  public KeyPolicyView view(String cacheKey) {
    return KeyPolicyView.of(resolve(cacheKey), isWarmEnabled());
  }

  /**
   * Resolves one parsed pattern's policy into the loader-free public projection, adding the live
   * global warm switch.
   *
   * @param pattern the parsed pattern
   * @return the resolved TTL, triggers, sources and loader presence, plus the live warm switch
   */
  public KeyPolicyView viewPattern(KeyPattern pattern) {
    return KeyPolicyView.of(resolvePattern(pattern), isWarmEnabled());
  }

  /**
   * Projects the global default policy into the loader-free public view, adding the live global
   * warm switch.
   *
   * @return the global default policy projection
   */
  public KeyPolicyView defaultView() {
    return KeyPolicyView.of(defaultPolicy(), isWarmEnabled());
  }

  /**
   * Resolves a key's effective policy: exact pattern, then the longest matching prefix, then the
   * global default.
   *
   * @param cacheKey the business key
   * @return the resolved TTL, triggers, sources and loader
   */
  public ResolvedKeyPolicy resolve(String cacheKey) {
    FrozenSnapshot snapshot = frozen;
    return snapshot != null
      ? livePolicy(snapshot.resolveEntry(cacheKey), snapshot.defaultTtl())
      : resolveUnfrozen(cacheKey);
  }

  private ResolvedKeyPolicy resolveUnfrozen(String cacheKey) {
    List<KeyPattern> patterns = declaredPatterns(false);
    KeyPattern matched = bestPattern(patterns, cacheKey);
    return matched != null ? Objects.requireNonNull(computeAll(patterns).get(matched)).policy() : defaultPolicyOf();
  }

  /**
   * The best matching pattern for one key while the registry is still unfrozen: an exact rule, else
   * the longest matching prefix, evaluated with the same rule the frozen index uses.
   */
  private static @Nullable KeyPattern bestPattern(Iterable<KeyPattern> patterns, String key) {
    KeyPattern best = null;
    int bestLength = -1;
    boolean bestExact = false;
    for (KeyPattern pattern : patterns) {
      if (!pattern.matches(key)) {
        continue;
      }
      boolean exact = !pattern.prefix();
      if (best == null || (exact && !bestExact) || (exact == bestExact && pattern.literal().length() > bestLength)) {
        best = pattern;
        bestLength = pattern.literal().length();
        bestExact = exact;
      }
    }
    return best;
  }

  /**
   * The global default policy: what a key matching no pattern resolves against.
   *
   * @return the global default policy, never {@code null}
   */
  public ResolvedKeyPolicy defaultPolicy() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null ? defaultPolicyOf() : livePolicy(snapshot.defaultEntry(), snapshot.defaultTtl());
  }

  /**
   * Resolves what one declared pattern says, including everything it inherited. A pattern nothing
   * declares answers {@link #defaultPolicy()} — the same answer the pre-freeze path gives.
   *
   * @param pattern the pattern, exactly as it was registered ({@code "users:*"} or an exact key)
   * @return the resolved policy, or the global default when nothing declares the pattern
   * @throws IllegalArgumentException when {@code pattern} is not a legal pattern
   */
  public ResolvedKeyPolicy resolvePattern(String pattern) {
    return resolvePattern(KeyPattern.parse(pattern));
  }

  /**
   * Resolves what one already-parsed pattern says, including everything it inherited. Callers that
   * validate at a public boundary pass the parsed pattern here instead of parsing twice.
   *
   * @param pattern the parsed pattern
   * @return the resolved policy, or the global default when nothing declares the pattern
   */
  public ResolvedKeyPolicy resolvePattern(KeyPattern pattern) {
    FrozenSnapshot snapshot = frozen;
    if (snapshot != null) {
      FrozenEntry declared = snapshot.byPattern().get(pattern);
      return livePolicy(declared != null ? declared : snapshot.defaultEntry(), snapshot.defaultTtl());
    }
    FrozenEntry declared = computeAll(declaredPatterns(false)).get(pattern);
    return declared != null ? declared.policy() : defaultPolicyOf();
  }

  /**
   * A key's policy when something can keep it warm, or {@code null} when nothing can.
   *
   * <p><b>The full lookup runs first, deliberately.</b> A key's own pattern may have switched
   * keep-warm off while a wider prefix keeps it on, so the judgement comes after the settlement: a
   * scan of keep-warm-active prefixes alone would hand the child its parent's renewal.
   *
   * @param cacheKey the business key
   * @return the resolved policy when the key can be kept warm, or {@code null}
   */
  public @Nullable ResolvedKeyPolicy resolveForKeepWarm(String cacheKey) {
    FrozenSnapshot snapshot = frozen;
    if (snapshot != null && !snapshot.activeKeepWarm()) {
      // Nothing can answer yes: no exact lookup, no prefix scan for the caller's key.
      return null;
    }
    ResolvedKeyPolicy policy =
      snapshot != null ? livePolicy(snapshot.resolveEntry(cacheKey), snapshot.defaultTtl()) : resolveUnfrozen(cacheKey);
    return isKeepWarmActive(policy) ? policy : null;
  }

  /**
   * The TTL contract of a key, independent of the warming policy.
   *
   * @param cacheKey the business key
   * @return the resolved TTL contract
   */
  public TtlContract resolveTtl(String cacheKey) {
    FrozenSnapshot snapshot = frozen;
    return snapshot != null
      ? liveTtl(snapshot.resolveEntry(cacheKey), snapshot.defaultTtl())
      : resolveUnfrozen(cacheKey).ttl();
  }

  private TtlContract currentDefaultTtl() {
    long hard = properties.getHardTtlMs();
    long soft = properties.getSoftTtlMs();
    TtlContract cached = cachedLiveDefault;
    if (cached != null && cached.hardTtlMs() == hard && cached.softTtlMs() == soft) {
      return cached;
    }
    TtlContract updated = new TtlContract(hard, soft);
    cachedLiveDefault = updated;
    return updated;
  }

  private ResolvedKeyPolicy livePolicy(FrozenEntry entry, TtlContract frozenDefault) {
    TtlContract ttl = liveTtl(entry, frozenDefault);
    ResolvedKeyPolicy base = entry.policy();
    if (ttl.equals(base.ttl())) {
      return base;
    }
    return new ResolvedKeyPolicy(
      ttl,
      base.prewarm(),
      base.prewarmSource(),
      base.keepWarm(),
      base.keepWarmSource(),
      base.loader()
    );
  }

  private TtlContract liveTtl(FrozenEntry entry, TtlContract frozenDefault) {
    if (entry.bothDeclared()) {
      return entry.policy().ttl();
    }
    TtlContract liveDefault = currentDefaultTtl();
    if (liveDefault.equals(frozenDefault)) {
      return entry.policy().ttl();
    }
    if (!entry.hardDeclared() && !entry.softDeclared()) {
      return liveDefault;
    }
    TtlContract base = entry.policy().ttl();
    return new TtlContract(
      entry.hardDeclared() ? base.hardTtlMs() : liveDefault.hardTtlMs(),
      entry.softDeclared() ? base.softTtlMs() : liveDefault.softTtlMs()
    );
  }

  /**
   * The circuit breaker's shard for a key, decided by the same rule the policy resolves by: one exact
   * key, else the longest matching prefix's literal, else {@link #DEFAULT_SHARD}.
   *
   * @param cacheKey the business key (may be {@code null})
   * @return the shard name
   */
  public String shardOf(@Nullable String cacheKey) {
    if (cacheKey == null) {
      return DEFAULT_SHARD;
    }
    FrozenSnapshot snapshot = frozen;
    if (snapshot != null) {
      return snapshot.shardOf(cacheKey);
    }
    KeyPattern matched = bestPattern(declaredPatterns(false), cacheKey);
    return matched != null ? matched.literal() : DEFAULT_SHARD;
  }

  /**
   * Rejects a registration that would land after {@link #validateAndFreeze()}: the published snapshot
   * would not contain it, so the declaration would be dropped silently while its owner believes it
   * took effect.
   */
  private void assertNotFrozen(String action) {
    if (frozen != null) {
      throw new IllegalStateException("KeyPolicyRegistry is already frozen; cannot " + action);
    }
  }

  private HeatTrigger globalPrewarm() {
    return properties.getWarm().getPrewarm().getTrigger();
  }

  private HeatTrigger globalKeepWarm() {
    return properties.getWarm().getKeepWarm().getTrigger();
  }

  private ResolvedKeyPolicy defaultPolicyOf() {
    return new ResolvedKeyPolicy(
      currentDefaultTtl(),
      globalPrewarm(),
      Source.GLOBAL,
      globalKeepWarm(),
      Source.GLOBAL,
      fallbackLoader
    );
  }

  /**
   * Reads the operator overrides into the patterns they name.
   *
   * @param overrides the configured overrides, keyed by pattern
   * @return an immutable pattern-to-declaration map
   * @throws IllegalArgumentException when an entry's name is not a legal pattern
   */
  private static Map<KeyPattern, TriggerOverride> buildOverrides(
    Map<String, ZetaProperties.Warm.TriggerOverride> overrides
  ) {
    if (overrides.isEmpty()) {
      return Map.of();
    }
    Map<KeyPattern, TriggerOverride> resolved = new LinkedHashMap<>();
    overrides.forEach((pattern, override) -> {
      KeyPattern parsed = KeyPattern.parse(pattern);
      if (override == null) {
        return;
      }
      // An entry that overrides no dimension is not an override: keeping it would put a prefix in
      // the frozen scan array that can never answer anything, and every runtime lookup would walk it.
      if (override.getPrewarm() == null && override.getKeepWarm() == null) {
        return;
      }
      resolved.put(parsed, new TriggerOverride(override.getPrewarm(), override.getKeepWarm()));
    });
    return Map.copyOf(resolved);
  }

  /** One operator override: triggers only. The loader and the lifetime have a single owner. */
  private record TriggerOverride(@Nullable HeatTrigger prewarm, @Nullable HeatTrigger keepWarm) {}

  /**
   * One pattern's programmatic declaration.
   *
   * @param prewarm  the declared prewarm trigger, or {@code null} to inherit
   * @param keepWarm the declared keep-warm trigger, or {@code null} to inherit
   * @param loader   the pattern's background loader, or {@code null} when it declares none
   * @param ttl      the pattern's static TTL declaration, or {@code null} when it inherits
   */
  private record ProgrammaticWarm(
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm,
    @Nullable CacheLoader<String, ?> loader,
    @Nullable TtlDeclaration ttl
  ) {}

  /** One pattern's merged declaration. */
  private record Declared(
    @Nullable HeatTrigger prewarm,
    @Nullable Source prewarmSource,
    @Nullable HeatTrigger keepWarm,
    @Nullable Source keepWarmSource,
    @Nullable CacheLoader<String, ?> loader,
    @Nullable TtlDeclaration ttl
  ) {
    static final Declared EMPTY = new Declared(null, null, null, null, null, null);
  }

  /**
   * One frozen pattern policy paired with whether its hard and soft TTL sides came from a
   * programmatic declaration (on itself or an ancestor) rather than the startup global default, so
   * live global TTL updates take effect on undeclared sides without rebuilding the snapshot.
   */
  private record FrozenEntry(ResolvedKeyPolicy policy, boolean hardDeclared, boolean softDeclared) {
    boolean bothDeclared() {
      return hardDeclared && softDeclared;
    }
  }

  /**
   * The one immutable state a frozen registry publishes: an exact index, prefixes longest-first for
   * one-scan longest-prefix matching, every declaration for {@code resolvePattern}, the global
   * default and the scheduler aggregates.
   */
  private record FrozenSnapshot(
    Map<String, FrozenEntry> exactPolicies,
    String[] prefixesDesc,
    FrozenEntry[] prefixPolicies,
    Map<KeyPattern, FrozenEntry> byPattern,
    FrozenEntry defaultEntry,
    boolean activeKeepWarm,
    boolean activeLocalPrewarm
  ) {
    TtlContract defaultTtl() {
      return defaultEntry.policy().ttl();
    }

    FrozenEntry resolveEntry(String cacheKey) {
      if (!exactPolicies.isEmpty()) {
        FrozenEntry exact = exactPolicies.get(cacheKey);
        if (exact != null) {
          return exact;
        }
      }
      int prefix = longestPrefixIndex(cacheKey);
      return prefix < 0 ? defaultEntry : prefixPolicies[prefix];
    }

    /** The shard: the exact key, else the longest matching prefix's literal, else the default. */
    String shardOf(String cacheKey) {
      if (!exactPolicies.isEmpty() && exactPolicies.containsKey(cacheKey)) {
        return cacheKey;
      }
      int prefix = longestPrefixIndex(cacheKey);
      return prefix < 0 ? DEFAULT_SHARD : prefixesDesc[prefix];
    }

    /** The first literal the key starts with, which is the longest because the array is ordered. */
    private int longestPrefixIndex(String cacheKey) {
      for (int i = 0; i < prefixesDesc.length; i++) {
        if (cacheKey.startsWith(prefixesDesc[i])) {
          return i;
        }
      }
      return -1;
    }
  }
}
