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
import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.policy.KeyPolicyView.Source;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.Merge;
import java.util.ArrayList;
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
 * The single resolution store for key TTL contracts, background single/batch loaders,
 * circuit-breaker shards, and warming triggers.
 */
@Internal
@Slf4j
public final class KeyPolicyStore {

  /** The breaker shard assigned to keys matching no declared pattern. */
  public static final String DEFAULT_SHARD = "_default";

  private static final String[] EMPTY_STRINGS = new String[0];
  private static final KeyPattern[] EMPTY_PATTERNS = new KeyPattern[0];
  private static final FrozenEntry[] EMPTY_ENTRIES = new FrozenEntry[0];

  private final ConcurrentMap<KeyPattern, ProgrammaticDeclaration> programmatic = new ConcurrentHashMap<>();
  private final Set<String> explicitSubscriptions = new LinkedHashSet<>();
  private final Map<KeyPattern, TriggerOverride> yamlOverrides;
  private final ZetaCacheProperties cacheProperties;
  private final ZetaWarmProperties warmProperties;
  private final Object writeLock = new Object();

  private volatile @Nullable BatchCacheLoader<Object> fallbackBatchLoader;
  private volatile @Nullable CacheLoader<Object> fallbackLoader;
  private volatile @Nullable FrozenSnapshot frozen;
  private volatile @Nullable Ttl cachedLiveDefault;

  /**
   * Creates the store from the global cache defaults ({@code zeta.cache.*}) and the warming
   * trigger overrides ({@code zeta.warm.*}).
   *
   * @param cacheProperties the live cache properties supplying the default hard/soft TTL
   * @param warmProperties  the live warm properties supplying the global switch, triggers and
   *                        per-pattern overrides
   */
  public KeyPolicyStore(ZetaCacheProperties cacheProperties, ZetaWarmProperties warmProperties) {
    this.cacheProperties = Objects.requireNonNull(cacheProperties, "cacheProperties");
    this.warmProperties = Objects.requireNonNull(warmProperties, "warmProperties");
    this.yamlOverrides = buildOverrides(warmProperties.getOverrides());
  }

  /** Whether global warming is currently enabled (read live). */
  public boolean isWarmEnabled() {
    return warmProperties.isEnabled();
  }

  /** Registers one pattern's programmatic declaration (triggers, single/batch loaders, TTL). */
  public void registerProgrammaticPattern(
    KeyPattern pattern,
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm,
    @Nullable CacheLoader<?> loader,
    @Nullable BatchCacheLoader<?> batchLoader,
    @Nullable TtlDeclaration ttl
  ) {
    String display = CacheKeysPolicy.formatForLog(pattern.raw());
    synchronized (writeLock) {
      assertNotFrozen("register pattern '" + display + "'");
      programmatic.compute(pattern, (key, existing) -> {
        if (existing == null) {
          return new ProgrammaticDeclaration(prewarm, keepWarm, loader, batchLoader, ttl);
        }
        if (existing.loader() != null && loader != null) {
          throw new IllegalStateException(
            "pattern '" + display + "' already has a background loader; keep one registration"
          );
        }
        if (existing.batchLoader() != null && batchLoader != null) {
          throw new IllegalStateException(
            "pattern '" + display + "' already has a batch background loader; keep one registration"
          );
        }
        TtlDeclaration mergedTtl = mergeTtlDeclarations(display, existing.ttl(), ttl);
        return new ProgrammaticDeclaration(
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
          batchLoader != null ? batchLoader : existing.batchLoader(),
          mergedTtl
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

  private static @Nullable TtlDeclaration mergeTtlDeclarations(
    String display,
    @Nullable TtlDeclaration existing,
    @Nullable TtlDeclaration incoming
  ) {
    if (existing == null) {
      return incoming;
    }
    if (incoming == null) {
      return existing;
    }
    if (existing.hardTtlMs() > 0L && incoming.hardTtlMs() > 0L && existing.hardTtlMs() != incoming.hardTtlMs()) {
      throw new IllegalStateException(
        "pattern '" + display + "' already declares a different hard TTL; keep one declaration"
      );
    }
    if (existing.softTtlMs() != 0L && incoming.softTtlMs() != 0L && existing.softTtlMs() != incoming.softTtlMs()) {
      throw new IllegalStateException(
        "pattern '" + display + "' already declares a different soft TTL; keep one declaration"
      );
    }
    long hard = incoming.hardTtlMs() > 0L ? incoming.hardTtlMs() : existing.hardTtlMs();
    long soft = incoming.softTtlMs() != 0L ? incoming.softTtlMs() : existing.softTtlMs();
    return TtlDeclaration.ofDeclared(hard, soft);
  }

  /** Registers the deployment-wide fallback single-key loader. */
  public void setFallbackLoader(CacheLoader<Object> loader) {
    Objects.requireNonNull(loader, "loader");
    synchronized (writeLock) {
      assertNotFrozen("set the fallback loader");
      if (fallbackLoader != null) {
        throw new IllegalStateException("a fallback loader is already registered; keep one registration");
      }
      this.fallbackLoader = loader;
    }
  }

  /** Registers the deployment-wide fallback batch loader. */
  public void setFallbackBatchLoader(BatchCacheLoader<Object> loader) {
    Objects.requireNonNull(loader, "loader");
    synchronized (writeLock) {
      assertNotFrozen("set the fallback batch loader");
      if (fallbackBatchLoader != null) {
        throw new IllegalStateException("a fallback batch loader is already registered; keep one registration");
      }
      this.fallbackBatchLoader = loader;
    }
  }

  /** Registers explicit literal downlink prefixes or bare {@code "*"} before freeze. */
  public void addExplicitSubscriptions(String... prefixes) {
    Objects.requireNonNull(prefixes, "prefixes must not be null");
    for (String prefix : prefixes) {
      PrefixSubscription.requireValidEntry(prefix);
    }
    synchronized (writeLock) {
      assertNotFrozen("register subscriptions");
      for (String prefix : prefixes) {
        explicitSubscriptions.add(prefix);
      }
    }
  }

  /** Returns the immutable set of explicit subscriptions declared via {@code KeyPolicyRegistry.subscribe}. */
  public Set<String> explicitSubscriptions() {
    synchronized (writeLock) {
      return Set.copyOf(explicitSubscriptions);
    }
  }

  /** Returns the canonical leading literals of all declared exact, prefix, and template patterns. */
  public Set<String> declaredPrefixes() {
    FrozenSnapshot snapshot = frozen;
    Set<KeyPattern> patterns;
    if (snapshot != null) {
      patterns = snapshot.byPattern().keySet();
    } else {
      synchronized (writeLock) {
        patterns = new LinkedHashSet<>(programmatic.keySet());
        patterns.addAll(yamlOverrides.keySet());
      }
    }
    if (patterns.isEmpty()) {
      return Set.of();
    }
    Set<String> prefixes = new LinkedHashSet<>(CollectionSizing.capacity(patterns.size()));
    for (KeyPattern pattern : patterns) {
      prefixes.add(pattern.literal());
    }
    return Set.copyOf(prefixes);
  }

  /** Returns whether either a single-key or batch fallback loader is registered. */
  public boolean hasFallbackLoader() {
    return fallbackLoader != null || fallbackBatchLoader != null;
  }

  /** Validates every declared pattern and freezes the store into an immutable snapshot. */
  public void validateAndFreeze() {
    synchronized (writeLock) {
      freezeLocked();
    }
  }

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

    List<KeyPattern> nonExact = new ArrayList<>();
    Map<String, FrozenEntry> exactPolicies = new LinkedHashMap<>();
    int templateCount = 0;
    for (KeyPattern pattern : patterns) {
      FrozenEntry entry = Objects.requireNonNull(byPattern.get(pattern));
      ResolvedKeyPolicy policy = entry.policy();
      validateActivePolicy(pattern, policy);
      activeKeepWarm |= isKeepWarmActive(policy);
      activeLocalPrewarm |= isLocalPrewarmActive(policy);
      if (pattern.isExact()) {
        exactPolicies.put(pattern.literal(), entry);
      } else {
        nonExact.add(pattern);
        if (pattern.isTemplate()) {
          templateCount++;
        }
      }
    }
    nonExact.sort(KeyPattern.PRECEDENCE);
    int nonExactCount = nonExact.size();
    String[] literals = EMPTY_STRINGS;
    FrozenEntry[] prefixPolicies = EMPTY_ENTRIES;
    KeyPattern[] nonExactPatterns = EMPTY_PATTERNS;
    FrozenEntry[] nonExactPolicies = EMPTY_ENTRIES;
    if (templateCount == 0) {
      literals = new String[nonExactCount];
      prefixPolicies = new FrozenEntry[nonExactCount];
      for (int i = 0; i < nonExactCount; i++) {
        KeyPattern pattern = nonExact.get(i);
        literals[i] = pattern.literal();
        prefixPolicies[i] = Objects.requireNonNull(byPattern.get(pattern));
      }
    } else {
      nonExactPatterns = nonExact.toArray(KeyPattern[]::new);
      nonExactPolicies = new FrozenEntry[nonExactCount];
      for (int i = 0; i < nonExactCount; i++) {
        nonExactPolicies[i] = Objects.requireNonNull(byPattern.get(nonExactPatterns[i]));
      }
    }

    this.frozen = new FrozenSnapshot(
      Map.copyOf(exactPolicies),
      literals,
      prefixPolicies,
      nonExactPatterns,
      nonExactPolicies,
      Map.copyOf(byPattern),
      defaultEntry,
      activeKeepWarm,
      activeLocalPrewarm
    );
    log.debug(
      "key policy frozen: {} exact, {} prefix, {} template, default prewarm={} keepWarm={}",
      exactPolicies.size(),
      nonExactCount - templateCount,
      templateCount,
      defaultPolicy.prewarm(),
      defaultPolicy.keepWarm()
    );
  }

  /** Number of declared patterns (exact + prefix + template) currently known to this store. */
  public int declaredPatternCount() {
    FrozenSnapshot snapshot = frozen;
    return snapshot != null ? snapshot.byPattern().size() : programmatic.size();
  }

  private List<KeyPattern> declaredPatterns(boolean validateOverrides) {
    Set<KeyPattern> parsed = new LinkedHashSet<>(programmatic.keySet());
    if (!yamlOverrides.isEmpty()) {
      List<KeyPattern> declaredNonExact = validateOverrides
        ? parsed
            .stream()
            .filter(pattern -> !pattern.isExact())
            .toList()
        : List.of();
      for (KeyPattern override : yamlOverrides.keySet()) {
        if (validateOverrides && !coveredByDeclaration(override, declaredNonExact)) {
          String display = CacheKeysPolicy.formatForLog(override.raw());
          if (fallbackLoader == null && fallbackBatchLoader == null) {
            throw new IllegalStateException(
              "zeta.warm.overrides names unknown pattern '" +
                display +
                "'; register it in ZetaKeyPolicyConfigurer or @ZetaCached(pattern = ...)"
            );
          }
          log.warn(
            "zeta.warm.overrides names pattern '{}', which no registration declares and no declared parent covers; only the fallback loader can serve its keys",
            display
          );
        }
        parsed.add(override);
      }
    }
    List<KeyPattern> patterns = new ArrayList<>(parsed);
    patterns.sort(KeyPattern.PARENTS_FIRST);
    return patterns;
  }

  private boolean coveredByDeclaration(KeyPattern pattern, List<KeyPattern> declaredNonExact) {
    if (programmatic.containsKey(pattern)) {
      return true;
    }
    for (KeyPattern candidate : declaredNonExact) {
      if (candidate.isParentOf(pattern)) {
        return true;
      }
    }
    return false;
  }

  private Map<KeyPattern, FrozenEntry> computeAll(List<KeyPattern> patterns) {
    Map<KeyPattern, FrozenEntry> computed = new LinkedHashMap<>(CollectionSizing.capacity(patterns.size()));
    List<KeyPattern> computedPrefixes = new ArrayList<>();
    List<KeyPattern> computedNonExact = new ArrayList<>();
    boolean nonExactSorted = false;
    for (KeyPattern pattern : patterns) {
      FrozenEntry parent;
      if (pattern.isExact()) {
        if (!nonExactSorted) {
          computedNonExact.sort(KeyPattern.PRECEDENCE);
          nonExactSorted = true;
        }
        parent = firstMatchingParent(pattern, computedNonExact, computed);
      } else {
        parent = longestPrefixParent(pattern, computedPrefixes, computed);
      }
      Declared merged = merge(ownDeclaration(pattern), parent);
      TtlDeclaration mergedTtl = merged.ttl();
      boolean hardDeclared = mergedTtl != null && mergedTtl.hardTtlMs() > 0L;
      boolean softDeclared = mergedTtl != null && mergedTtl.softTtlMs() != 0L;
      computed.put(pattern, new FrozenEntry(resolved(pattern, merged), hardDeclared, softDeclared));
      if (pattern.isPrefix()) {
        computedPrefixes.add(pattern);
      }
      if (!pattern.isExact()) {
        computedNonExact.add(pattern);
      }
    }
    return computed;
  }

  private static @Nullable FrozenEntry longestPrefixParent(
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

  private static @Nullable FrozenEntry firstMatchingParent(
    KeyPattern pattern,
    List<KeyPattern> nonExactByPrecedence,
    Map<KeyPattern, FrozenEntry> computed
  ) {
    for (KeyPattern candidate : nonExactByPrecedence) {
      if (candidate.isParentOf(pattern)) {
        return computed.get(candidate);
      }
    }
    return null;
  }

  private static Declared merge(Declared own, @Nullable FrozenEntry parent) {
    if (parent == null) {
      return own;
    }
    ResolvedKeyPolicy base = parent.policy();
    TtlDeclaration ownTtl = own.ttl();
    long hard =
      ownTtl != null && ownTtl.hardTtlMs() > 0L
        ? ownTtl.hardTtlMs()
        : parent.hardDeclared()
          ? base.ttl().hardTtlMs()
          : 0L;
    long soft =
      ownTtl != null && ownTtl.softTtlMs() != 0L
        ? ownTtl.softTtlMs()
        : parent.softDeclared()
          ? base.ttl().softTtlMs() == 0L
            ? -1L
            : base.ttl().softTtlMs()
          : 0L;
    boolean ownDeclaresAnyLoader = own.loader() != null || own.batchLoader() != null;
    return new Declared(
      own.prewarm() != null ? own.prewarm() : base.prewarm(),
      own.prewarmSource() != null ? own.prewarmSource() : base.prewarmSource(),
      own.keepWarm() != null ? own.keepWarm() : base.keepWarm(),
      own.keepWarmSource() != null ? own.keepWarmSource() : base.keepWarmSource(),
      ownDeclaresAnyLoader ? own.loader() : base.loader(),
      ownDeclaresAnyLoader ? own.batchLoader() : base.batchLoader(),
      TtlDeclaration.ofDeclared(hard, soft)
    );
  }

  private Declared ownDeclaration(KeyPattern pattern) {
    ProgrammaticDeclaration declared = programmatic.get(pattern);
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
      declared == null ? null : declared.batchLoader(),
      declared == null ? null : declared.ttl()
    );
  }

  private static @Nullable Source triggerSource(@Nullable HeatTrigger yaml, @Nullable HeatTrigger programmatic) {
    if (yaml != null) {
      return Source.YAML_OVERRIDE;
    }
    return programmatic != null ? Source.PROGRAMMATIC : null;
  }

  @SuppressWarnings("unchecked")
  private ResolvedKeyPolicy resolved(KeyPattern pattern, Declared declared) {
    boolean declaresAny = declared.loader() != null || declared.batchLoader() != null;
    BatchCacheLoader<Object> batchLoader = declaresAny
      ? (BatchCacheLoader<Object>) declared.batchLoader()
      : fallbackBatchLoader;
    CacheLoader<Object> singleLoader = declaresAny ? (CacheLoader<Object>) declared.loader() : fallbackLoader;
    if (singleLoader == null && batchLoader != null) {
      singleLoader = adaptSingle(batchLoader);
    }
    Ttl liveDefault = currentDefaultTtl();
    Ttl ttl = declared.ttl() != null ? declared.ttl().resolve(liveDefault) : liveDefault;
    return new ResolvedKeyPolicy(
      pattern.raw(),
      ttl,
      declared.prewarm() != null ? declared.prewarm() : globalPrewarm(),
      declared.prewarmSource() != null ? declared.prewarmSource() : Source.GLOBAL,
      declared.keepWarm() != null ? declared.keepWarm() : globalKeepWarm(),
      declared.keepWarmSource() != null ? declared.keepWarmSource() : Source.GLOBAL,
      singleLoader,
      batchLoader
    );
  }

  private static CacheLoader<Object> adaptSingle(BatchCacheLoader<Object> batchLoader) {
    return new CacheLoader<>() {
      @Override
      public @Nullable Object load(String key) {
        Map<String, Object> result = batchLoader.loadBatch(Set.of(key));
        return result == null ? null : result.get(key);
      }

      @Override
      public @Nullable Object reload(String key) {
        Map<String, Object> result = batchLoader.reloadBatch(Set.of(key));
        return result == null ? null : result.get(key);
      }

      @Override
      public boolean isCacheable(String key, Object value) {
        return batchLoader.isCacheable(key, value);
      }
    };
  }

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

  private static boolean isLocalPrewarmActive(ResolvedKeyPolicy policy) {
    return policy.prewarm().allowsLocal() && policy.hasLoader();
  }

  /** Whether any declared pattern or default can keep-warm a resident entry. */
  public boolean hasActiveKeepWarm() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null || snapshot.activeKeepWarm();
  }

  /** Whether any declared pattern or default can prewarm on local admission. */
  public boolean hasActiveLocalPrewarm() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null || snapshot.activeLocalPrewarm();
  }

  /** Resolves a key's effective loader-free policy view. */
  public KeyPolicyView view(String cacheKey) {
    return KeyPolicyView.of(resolve(cacheKey), isWarmEnabled());
  }

  /** Resolves a pattern's effective loader-free policy view. */
  public KeyPolicyView viewPattern(KeyPattern pattern) {
    return KeyPolicyView.of(resolvePattern(pattern), isWarmEnabled());
  }

  /** Projects the global default policy into a loader-free view. */
  public KeyPolicyView defaultView() {
    return KeyPolicyView.of(defaultPolicy(), isWarmEnabled());
  }

  /** Resolves a key's effective policy (exact &gt; highest-precedence non-exact &gt; global default). */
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

  private static @Nullable KeyPattern bestPattern(Iterable<KeyPattern> patterns, String key) {
    KeyPattern best = null;
    for (KeyPattern pattern : patterns) {
      if (!pattern.matches(key)) {
        continue;
      }
      if (best == null) {
        best = pattern;
      } else if (pattern.isExact()) {
        return pattern;
      } else if (!best.isExact() && KeyPattern.PRECEDENCE.compare(pattern, best) < 0) {
        best = pattern;
      }
    }
    return best;
  }

  /** Returns the global default policy. */
  public ResolvedKeyPolicy defaultPolicy() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null ? defaultPolicyOf() : livePolicy(snapshot.defaultEntry(), snapshot.defaultTtl());
  }

  /** Resolves one pattern string (including inherited dimensions). */
  public ResolvedKeyPolicy resolvePattern(String pattern) {
    return resolvePattern(KeyPattern.parse(pattern));
  }

  /** Resolves one parsed pattern (including inherited dimensions). */
  public ResolvedKeyPolicy resolvePattern(KeyPattern pattern) {
    FrozenSnapshot snapshot = frozen;
    if (snapshot != null) {
      FrozenEntry declared = snapshot.byPattern().get(pattern);
      return livePolicy(declared != null ? declared : snapshot.defaultEntry(), snapshot.defaultTtl());
    }
    FrozenEntry declared = computeAll(declaredPatterns(false)).get(pattern);
    return declared != null ? declared.policy() : defaultPolicyOf();
  }

  /** Resolves a key's policy only when keep-warm is active for it. */
  public @Nullable ResolvedKeyPolicy resolveForKeepWarm(String cacheKey) {
    FrozenSnapshot snapshot = frozen;
    if (snapshot != null && !snapshot.activeKeepWarm()) {
      return null;
    }
    ResolvedKeyPolicy policy =
      snapshot != null ? livePolicy(snapshot.resolveEntry(cacheKey), snapshot.defaultTtl()) : resolveUnfrozen(cacheKey);
    return isKeepWarmActive(policy) ? policy : null;
  }

  /** Resolves the effective TTL baseline for a business key. */
  public Ttl resolveTtl(String cacheKey) {
    FrozenSnapshot snapshot = frozen;
    return snapshot != null
      ? liveTtl(snapshot.resolveEntry(cacheKey), snapshot.defaultTtl())
      : resolveUnfrozen(cacheKey).ttl();
  }

  private Ttl currentDefaultTtl() {
    long hard = cacheProperties.resolvedHardTtlMs();
    Ttl cached = cachedLiveDefault;
    if (cached != null && cached.hardTtlMs() == hard) {
      return cached;
    }
    Ttl updated = Ttl.fromMillis(hard, 0L);
    cachedLiveDefault = updated;
    return updated;
  }

  private ResolvedKeyPolicy livePolicy(FrozenEntry entry, Ttl frozenDefault) {
    Ttl ttl = liveTtl(entry, frozenDefault);
    ResolvedKeyPolicy base = entry.policy();
    if (ttl.equals(base.ttl())) {
      return base;
    }
    return new ResolvedKeyPolicy(
      base.matchedPattern(),
      ttl,
      base.prewarm(),
      base.prewarmSource(),
      base.keepWarm(),
      base.keepWarmSource(),
      base.loader(),
      base.batchLoader()
    );
  }

  private Ttl liveTtl(FrozenEntry entry, Ttl frozenDefault) {
    if (entry.bothDeclared()) {
      return entry.policy().ttl();
    }
    Ttl liveDefault = currentDefaultTtl();
    if (liveDefault == frozenDefault || liveDefault.equals(frozenDefault)) {
      return entry.policy().ttl();
    }
    if (!entry.hardDeclared() && !entry.softDeclared()) {
      return liveDefault;
    }
    Ttl base = entry.policy().ttl();
    return Ttl.fromMillis(
      entry.hardDeclared() ? base.hardTtlMs() : liveDefault.hardTtlMs(),
      entry.softDeclared() ? base.softTtlMs() : liveDefault.softTtlMs()
    );
  }

  /** Circuit-breaker shard for a key: exact key, highest-precedence non-exact shard key, or default. */
  public String shardOf(@Nullable String cacheKey) {
    if (cacheKey == null) {
      return DEFAULT_SHARD;
    }
    FrozenSnapshot snapshot = frozen;
    if (snapshot != null) {
      return snapshot.shardOf(cacheKey);
    }
    KeyPattern matched = bestPattern(declaredPatterns(false), cacheKey);
    return matched != null ? matched.shardKey() : DEFAULT_SHARD;
  }

  private void assertNotFrozen(String action) {
    if (frozen != null) {
      throw new IllegalStateException("KeyPolicyStore is already frozen; cannot " + action);
    }
  }

  private HeatTrigger globalPrewarm() {
    return warmProperties.getPrewarm();
  }

  private HeatTrigger globalKeepWarm() {
    return warmProperties.getKeepWarm();
  }

  private ResolvedKeyPolicy defaultPolicyOf() {
    BatchCacheLoader<Object> batch = fallbackBatchLoader;
    CacheLoader<Object> single = fallbackLoader != null ? fallbackLoader : batch != null ? adaptSingle(batch) : null;
    return new ResolvedKeyPolicy(
      null,
      currentDefaultTtl(),
      globalPrewarm(),
      Source.GLOBAL,
      globalKeepWarm(),
      Source.GLOBAL,
      single,
      batch
    );
  }

  private static Map<KeyPattern, TriggerOverride> buildOverrides(
    Map<String, ZetaWarmProperties.TriggerOverride> overrides
  ) {
    if (overrides.isEmpty()) {
      return Map.of();
    }
    Map<KeyPattern, TriggerOverride> resolved = new LinkedHashMap<>();
    overrides.forEach((pattern, override) -> {
      KeyPattern parsed = KeyPattern.parse(pattern);
      if (override == null || (override.getPrewarm() == null && override.getKeepWarm() == null)) {
        return;
      }
      if (resolved.putIfAbsent(parsed, new TriggerOverride(override.getPrewarm(), override.getKeepWarm())) != null) {
        throw new IllegalStateException(
          "zeta.warm.overrides declares duplicate canonical pattern '" +
            CacheKeysPolicy.formatForLog(parsed.raw()) +
            "' (from '" +
            CacheKeysPolicy.formatForLog(pattern) +
            "'); keep one override per canonical pattern"
        );
      }
    });
    return Map.copyOf(resolved);
  }

  private record TriggerOverride(@Nullable HeatTrigger prewarm, @Nullable HeatTrigger keepWarm) {}

  private record ProgrammaticDeclaration(
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm,
    @Nullable CacheLoader<?> loader,
    @Nullable BatchCacheLoader<?> batchLoader,
    @Nullable TtlDeclaration ttl
  ) {}

  private record Declared(
    @Nullable HeatTrigger prewarm,
    @Nullable Source prewarmSource,
    @Nullable HeatTrigger keepWarm,
    @Nullable Source keepWarmSource,
    @Nullable CacheLoader<?> loader,
    @Nullable BatchCacheLoader<?> batchLoader,
    @Nullable TtlDeclaration ttl
  ) {
    static final Declared EMPTY = new Declared(null, null, null, null, null, null, null);
  }

  private record FrozenEntry(ResolvedKeyPolicy policy, boolean hardDeclared, boolean softDeclared) {
    boolean bothDeclared() {
      return hardDeclared && softDeclared;
    }
  }

  private record FrozenSnapshot(
    Map<String, FrozenEntry> exactPolicies,
    String[] prefixesDesc,
    FrozenEntry[] prefixPolicies,
    KeyPattern[] nonExactPatterns,
    FrozenEntry[] nonExactPolicies,
    Map<KeyPattern, FrozenEntry> byPattern,
    FrozenEntry defaultEntry,
    boolean activeKeepWarm,
    boolean activeLocalPrewarm
  ) {
    Ttl defaultTtl() {
      return defaultEntry.policy().ttl();
    }

    FrozenEntry resolveEntry(String cacheKey) {
      if (!exactPolicies.isEmpty()) {
        FrozenEntry exact = exactPolicies.get(cacheKey);
        if (exact != null) {
          return exact;
        }
      }
      if (nonExactPatterns.length == 0) {
        int prefix = longestPrefixIndex(cacheKey);
        return prefix < 0 ? defaultEntry : prefixPolicies[prefix];
      }
      int match = firstNonExactIndex(cacheKey);
      return match < 0 ? defaultEntry : nonExactPolicies[match];
    }

    String shardOf(String cacheKey) {
      if (!exactPolicies.isEmpty() && exactPolicies.containsKey(cacheKey)) {
        return cacheKey;
      }
      if (nonExactPatterns.length == 0) {
        int prefix = longestPrefixIndex(cacheKey);
        return prefix < 0 ? DEFAULT_SHARD : prefixesDesc[prefix];
      }
      int match = firstNonExactIndex(cacheKey);
      return match < 0 ? DEFAULT_SHARD : nonExactPatterns[match].shardKey();
    }

    private int longestPrefixIndex(String cacheKey) {
      for (int i = 0; i < prefixesDesc.length; i++) {
        if (cacheKey.startsWith(prefixesDesc[i])) {
          return i;
        }
      }
      return -1;
    }

    private int firstNonExactIndex(String cacheKey) {
      for (int i = 0; i < nonExactPatterns.length; i++) {
        if (nonExactPatterns[i].matches(cacheKey)) {
          return i;
        }
      }
      return -1;
    }
  }
}
