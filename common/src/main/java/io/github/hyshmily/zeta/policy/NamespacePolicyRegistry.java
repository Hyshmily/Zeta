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
import io.github.hyshmily.zeta.annotation.support.NamespaceKeys;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.Merge;
import java.util.HashMap;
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
import org.springframework.util.Assert;

/**
 * The one resolution point for a namespace's TTL and background-warming contract.
 *
 * <p><b>Why a registry.</b> A cold prewarm has no invocation to ask, a keep-warm task outlives the
 * call that created it, and several read entry points may address the same key. The policy is
 * therefore a namespace fact, not a per-call option. This registry is written at startup by the
 * annotation planner and by {@link ZetaWarmConfigurer}s, and read by the prewarm/keep-warm paths
 * that already hold the key.
 *
 * <p><b>One key space.</b> Every internal table is keyed by the physical prefix a key resolves to
 * ({@code "users:"} or {@code "users\u0000"}), never by a bare logical name. The prefix comes from
 * {@link NamespaceKeys}, which owns the configured format, so one YAML {@code overrides} entry is
 * registered under exactly the prefix its namespace resolves to. With that one rule, validation
 * never has to guess which form an operator meant.
 *
 * <p><b>Freeze.</b> {@link #validateAndFreeze()} resolves every known namespace once and publishes
 * one immutable {@link FrozenSnapshot} holding the prefix map, the default policy and the keep-warm
 * aggregate. A hot-path {@link #resolve(String)} is then one prefix read and one immutable-map
 * lookup, with no string splitting beyond the prefix and no temporary policy objects.
 *
 * <p><b>Precedence.</b> A YAML operator override wins over a programmatic registration, which
 * wins over an annotation, which wins over the global default. Overrides may only change a
 * trigger: an operator kill switch is safe, while a second TTL/loader declaration would be a
 * second owner.
 *
 * <p><b>Thread-safety.</b> Registration happens while beans are being proxied; reads happen on
 * decision, prewarm and scheduler threads. All maps are concurrent and their values immutable.
 * Writers serialize on one lock: a registration that raced {@link #validateAndFreeze()} would
 * otherwise land after the snapshot it should have been part of, or observe a half-frozen registry.
 */
@Internal
@Slf4j
public final class NamespacePolicyRegistry {

  /** One source of warmed methods that must be bound before the warm registry freezes. */
  @FunctionalInterface
  public interface WarmLoaderBinder {
    /** Bind every warmed method this source owns. */
    void bindAll();
  }

  /** The configured key format of each namespace, used to place operator overrides. */
  private final NamespaceKeys keys;
  private final ZetaProperties properties;
  /** Serializes every writer against the freeze; see the class's thread-safety note. */
  private final Object writeLock = new Object();
  private final Map<String, AnnotationPolicy> yamlOverrides;
  private final @Nullable CacheLoader<String, Object> globalLoader;
  private final ConcurrentMap<String, AnnotationPolicy> annotations = new ConcurrentHashMap<>();
  private final ConcurrentMap<String, ProgrammaticWarm> programmaticWarms = new ConcurrentHashMap<>();

  /** Programmatic fallback registered by a {@link ZetaWarmConfigurer}; wins over the bean. */
  private volatile @Nullable CacheLoader<String, Object> fallbackLoader;

  /**
   * The frozen policies, the default policy and the keep-warm aggregate, published as one
   * immutable object so a reader cannot observe two generations at once.
   */
  private volatile @Nullable FrozenSnapshot frozen;

  /**
   * Creates a registry that derives the key formats from the same properties.
   *
   * @param properties   the live configuration supplying global defaults
   * @param globalLoader the optional deployment-wide warmable loader
   */
  public NamespacePolicyRegistry(ZetaProperties properties, @Nullable CacheLoader<String, Object> globalLoader) {
    this(properties, new NamespaceKeys(properties.getKeyFormat(), properties.getKeyFormats()), globalLoader);
  }

  /**
   * @param properties   the live configuration supplying global defaults
   * @param keys         the configured key formats, used to place operator overrides
   * @param globalLoader the optional deployment-wide warmable loader
   */
  public NamespacePolicyRegistry(
    ZetaProperties properties,
    NamespaceKeys keys,
    @Nullable CacheLoader<String, Object> globalLoader
  ) {
    this.properties = properties;
    this.keys = keys;
    this.globalLoader = globalLoader;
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
   * Registers one annotated method's declaration. Repeated identical declarations are idempotent;
   * a TTL disagreement marks the namespace dynamic, and two explicit warming triggers that
   * disagree fail startup because a wrong prewarm can hit a data source.
   *
   * @param namespace  the physical namespace prefix (ends with the delimiter)
   * @param hardTtlMs  declared hard TTL ({@code 0}/{@code -1} = inherit)
   * @param softTtlMs  declared soft TTL ({@code 0} = inherit, {@code -1} = disabled)
   * @param dynamicTtl whether a TTL attribute is evaluated per call
   * @param prewarm    declared prewarm trigger, or {@code null}
   * @param keepWarm   declared keep-warm trigger, or {@code null}
   */
  public void registerAnnotatedNamespace(
    String namespace,
    long hardTtlMs,
    long softTtlMs,
    boolean dynamicTtl,
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm
  ) {
    registerAnnotatedNamespaces(
      List.of(new AnnotatedDeclaration(namespace, hardTtlMs, softTtlMs, dynamicTtl, prewarm, keepWarm))
    );
  }

  /**
   * Registers one scan's annotated declarations as one step: every declaration is merged and
   * validated first, and the table is updated only when all of them are accepted. A later conflict
   * therefore leaves no earlier namespace of the same scan behind, which is what keeps the warm
   * specs, the key formats and the contracts of one scan consistent.
   *
   * @param declarations the declarations collected from one scan
   */
  public void registerAnnotatedNamespaces(List<AnnotatedDeclaration> declarations) {
    synchronized (writeLock) {
      if (frozen != null) {
        for (AnnotatedDeclaration declaration : declarations) {
          log.warn(
            "Annotated namespace registered after freeze, ignored: namespace='{}'",
            displayNamespace(declaration.namespace())
          );
        }
        return;
      }
      Map<String, AnnotationPolicy> staged = new LinkedHashMap<>(declarations.size());
      for (AnnotatedDeclaration declaration : declarations) {
        String namespace = declaration.namespace();
        AnnotationPolicy base = staged.get(namespace);
        if (base == null) {
          base = annotations.get(namespace);
        }
        staged.put(namespace, mergeAnnotated(base, declaration));
      }
      annotations.putAll(staged);
    }
  }

  /**
   * Merges one declaration into the policy already recorded for its namespace.
   *
   * @param existing  the recorded policy, or {@code null}
   * @param candidate the declaration being registered
   * @return the merged policy
   * @throws IllegalStateException when a warming trigger disagrees
   */
  private AnnotationPolicy mergeAnnotated(@Nullable AnnotationPolicy existing, AnnotatedDeclaration candidate) {
    String namespace = candidate.namespace();
    TtlContract candidateTtl = candidate.dynamicTtl()
      ? defaultTtlContract(true)
      : new TtlContract(
          TtlPolicy.resolveHardTtl(candidate.hardTtlMs(), properties.getHardTtlMs()),
          TtlPolicy.resolveSoftTtl(candidate.softTtlMs(), properties.getSoftTtlMs()),
          false
        );
    String display = displayNamespace(namespace);
    // One computation keeps the triggers and the TTL baseline of a namespace consistent: a
    // conflicting declaration throws before any part of it is recorded.
    HeatTrigger mergedPrewarm = mergeTrigger(
      "prewarm",
      display,
      existing == null ? null : existing.prewarm(),
      candidate.prewarm()
    );
    HeatTrigger mergedKeepWarm = mergeTrigger(
      "keepWarm",
      display,
      existing == null ? null : existing.keepWarm(),
      candidate.keepWarm()
    );
    // Declarations are compared by their effective TTL values, so an empty attribute and an
    // explicit value equal to the global default agree; any real disagreement is dynamic.
    TtlContract mergedTtl =
      existing == null || candidateTtl.equals(existing.ttl()) ? candidateTtl : defaultTtlContract(true);
    return new AnnotationPolicy(mergedPrewarm, mergedKeepWarm, mergedTtl);
  }

  /**
   * Registers one programmatic declaration under an already resolved physical prefix.
   *
   * @param namespace the non-blank physical prefix ending with its format delimiter (guaranteed by
   *                  the caller)
   * @param prewarm   the trigger for loading a missing entry, or {@code null} to inherit
   * @param keepWarm  the trigger for renewing a resident entry, or {@code null} to inherit
   * @param loader    the namespace-scoped loader, or {@code null}
   * @throws IllegalStateException when the registry is already frozen, or the namespace already
   *                               declares a background loader
   */
  public void registerProgrammaticNamespace(
    String namespace,
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm,
    @Nullable CacheLoader<String, ?> loader
  ) {
    String display = displayNamespace(namespace);
    synchronized (writeLock) {
      assertNotFrozen("register namespace '" + display + "'");
      programmaticWarms.compute(namespace, (key, existing) -> {
        if (existing == null) {
          return new ProgrammaticWarm(prewarm, keepWarm, loader);
        }
        if (existing.loader() != null && loader != null) {
          throw new IllegalStateException(
            "namespace '" + display + "' already has a background loader; keep one registration"
          );
        }
        return new ProgrammaticWarm(
          mergeTrigger("prewarm", display, existing.prewarm(), prewarm),
          mergeTrigger("keepWarm", display, existing.keepWarm(), keepWarm),
          loader != null ? loader : existing.loader()
        );
      });
      AnnotationPolicy override = yamlOverrides.get(namespace);
      if (
        override != null &&
        ((prewarm != null && override.prewarm() != null) || (keepWarm != null && override.keepWarm() != null))
      ) {
        log.warn(
          "YAML warm override shadows the programmatic registration for namespace '{}'; the override wins",
          display
        );
      }
    }
  }

  /**
   * Registers the deployment-wide fallback used when a key carries no namespace loader.
   *
   * @param loader the fallback loader, or {@code null} to clear it
   * @throws IllegalStateException when the registry is already frozen, or a fallback loader is
   *                               already registered
   */
  public void setFallbackLoader(@Nullable CacheLoader<String, Object> loader) {
    synchronized (writeLock) {
      assertNotFrozen("set the fallback loader");
      Assert.isTrue(
        fallbackLoader == null || loader == null,
        "a fallback loader is already registered; keep one registration"
      );
      this.fallbackLoader = loader;
    }
  }

  /**
   * Validates every registered namespace and freezes the registry into an immutable snapshot.
   *
   * <p>An override naming no declaration is a typo that would silently disable an emergency stop,
   * so it fails startup. An active trigger without a loader, or a cold prewarm on a dynamic TTL,
   * would fail on the first key, so both fail here instead. Once frozen, the hot path is one lookup.
   *
   * @throws IllegalStateException when an override names an unknown namespace, an active namespace
   *                               has no loader, or a prewarm has no static TTL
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
    Set<String> known = new LinkedHashSet<>();
    known.addAll(annotations.keySet());
    known.addAll(programmaticWarms.keySet());
    for (String namespace : yamlOverrides.keySet()) {
      if (!known.contains(namespace)) {
        throw new IllegalStateException(
          "zeta.local.warm.overrides names unknown namespace '" +
            displayNamespace(namespace) +
            "'; known namespaces: " +
            known
        );
      }
    }

    Map<String, ResolvedNamespacePolicy> snapshot = new HashMap<>(CollectionSizing.capacity(known.size()));
    boolean anyKeepWarm = false;
    boolean anyLocalPrewarm = false;
    for (String namespace : known) {
      ResolvedNamespacePolicy policy = computePolicy(namespace);
      boolean active = policy.prewarm() != HeatTrigger.OFF || policy.keepWarm() != HeatTrigger.OFF;
      if (active && policy.loader() == null) {
        throw new IllegalStateException(
          "namespace '" +
            displayNamespace(namespace) +
            "' activates prewarm=" +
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
      if (policy.prewarm() != HeatTrigger.OFF && !policy.ttl().prewarmable()) {
        throw new IllegalStateException(
          "namespace '" +
            displayNamespace(namespace) +
            "' activates prewarm=" +
            policy.prewarm() +
            " but its TTL is dynamic or conflicting and cannot be cold-prewarmed"
        );
      }
      anyKeepWarm |= isKeepWarmActive(policy);
      anyLocalPrewarm |= isLocalPrewarmActive(policy);
      snapshot.put(namespace, policy);
    }
    // A key with no namespace resolves against this default, so its own keep-warm policy is part
    // of the aggregate the scheduler short-circuits on.
    ResolvedNamespacePolicy defaultPolicy = computePolicy(null);
    boolean defaultKeepWarmActive = isKeepWarmActive(defaultPolicy);
    anyKeepWarm |= defaultKeepWarmActive;
    anyLocalPrewarm |= isLocalPrewarmActive(defaultPolicy);

    Map<String, ResolvedNamespacePolicy> keepWarm = new LinkedHashMap<>();
    for (Map.Entry<String, ResolvedNamespacePolicy> entry : snapshot.entrySet()) {
      if (isKeepWarmActive(entry.getValue())) {
        keepWarm.put(entry.getKey(), entry.getValue());
      }
    }
    this.frozen = new FrozenSnapshot(
      Map.copyOf(snapshot),
      defaultPolicy,
      anyKeepWarm,
      anyLocalPrewarm,
      defaultKeepWarmActive,
      keepWarm.keySet().toArray(new String[0]),
      keepWarm.values().toArray(new ResolvedNamespacePolicy[0])
    );
  }

  private static boolean isKeepWarmActive(ResolvedNamespacePolicy policy) {
    return policy.keepWarm() != HeatTrigger.OFF && policy.loader() != null;
  }

  /**
   * Whether a namespace can spend a <em>local admission</em> on a cold key: its prewarm trigger
   * accepts local heat, it has a loader, and its TTL is static enough to store a prewarmed value.
   * This is the aggregate the scheduler short-circuits on before resolving a read key's namespace.
   */
  private static boolean isLocalPrewarmActive(ResolvedNamespacePolicy policy) {
    return policy.prewarm().allowsLocal() && policy.loader() != null && policy.ttl().prewarmable();
  }

  /**
   * Whether any namespace in this application can ever schedule a renewal. The scheduler asks this
   * once per tide: a deployment whose namespaces all leave keep-warm off pays one boolean read
   * instead of a policy lookup and a heat probe per read key. Before the freeze the answer is
   * {@code true}, because the registry can still gain a declaration.
   *
   * @return {@code true} when at least one namespace has a keep-warm trigger and a loader
   */
  public boolean hasActiveKeepWarm() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null || snapshot.activeKeepWarm();
  }

  /**
   * Whether any namespace in this application can ever spend a local admission on a cold key.
   *
   * @return {@code true} when at least one namespace prewarms from local heat with a static TTL
   */
  public boolean hasActiveLocalPrewarm() {
    FrozenSnapshot snapshot = frozen;
    return snapshot == null || snapshot.activeLocalPrewarm();
  }

  /**
   * Resolves a physical key's effective policy.
   *
   * <p>A frozen registry answers with one prefix read and one map lookup. A key that carries no
   * namespace resolves against the global default.
   *
   * @param cacheKey the physical key
   * @return the resolved TTL, triggers, sources and loader
   */
  public ResolvedNamespacePolicy resolve(String cacheKey) {
    FrozenSnapshot snapshot = frozen;
    if (snapshot == null) {
      return computePolicy(CacheKeysPolicy.physicalPrefixOf(cacheKey));
    }
    return policyAt(snapshot, cacheKey);
  }

  /**
   * A frozen snapshot's policy for a physical key: the namespace's entry, else the default policy a
   * key with no (known) namespace resolves against. One place so the plain resolve path and the
   * keep-warm slow path cannot diverge.
   *
   * @param snapshot the published snapshot
   * @param cacheKey the physical key
   * @return the resolved policy, never {@code null}
   */
  private static ResolvedNamespacePolicy policyAt(FrozenSnapshot snapshot, String cacheKey) {
    String prefix = CacheKeysPolicy.physicalPrefixOf(cacheKey);
    ResolvedNamespacePolicy policy = prefix == null ? null : snapshot.policies().get(prefix);
    return policy != null ? policy : snapshot.defaultPolicy();
  }

  /**
   * Resolves a physical key's policy when the caller only cares about keeping it warm, or
   * {@code null} when no namespace covering the key can.
   *
   * <p><b>Zero allocation on the common miss.</b> A deployment with a few keep-warm namespaces and
   * a default that keeps nothing warm answers with at most eight {@link String#startsWith} calls
   * against pre-split prefixes: no {@code substring} for the key's own prefix, no map lookup, no
   * policy object. That matters on the read tide, where a read key of a namespace that never opted
   * in costs only those prefix tests instead of a split, a lookup and a policy object.
   *
   * @param cacheKey the physical key
   * @return the resolved policy when the key can be kept warm, or {@code null}
   */
  public @Nullable ResolvedNamespacePolicy resolveForKeepWarm(String cacheKey) {
    FrozenSnapshot snapshot = frozen;
    if (snapshot == null) {
      ResolvedNamespacePolicy policy = resolve(cacheKey);
      return isKeepWarmActive(policy) ? policy : null;
    }
    if (!snapshot.activeKeepWarm()) {
      // Nothing can answer yes: no prefix probe, no key split, no map lookup for the caller's key.
      return null;
    }
    if (snapshot.fastKeepWarmLookup()) {
      String[] prefixes = snapshot.keepWarmPrefixes();
      ResolvedNamespacePolicy[] candidates = snapshot.keepWarmPolicies();
      for (int i = 0; i < prefixes.length; i++) {
        if (cacheKey.startsWith(prefixes[i])) {
          // Namespace names cannot carry a delimiter, so no physical prefix can be a prefix of
          // another — the first match is the only match and the longest-wins bookkeeping is dead
          // weight on every read of a warm namespace.
          return candidates[i];
        }
      }
      return null;
    }
    ResolvedNamespacePolicy policy = policyAt(snapshot, cacheKey);
    return isKeepWarmActive(policy) ? policy : null;
  }

  /**
   * The TTL contract of a physical key, independent of the warming policy.
   *
   * @param cacheKey the physical key
   * @return the resolved TTL contract
   */
  public TtlContract resolveTtl(String cacheKey) {
    return resolve(cacheKey).ttl();
  }

  /**
   * Resolve one namespace's policy from every source, in precedence order.
   *
   * <p>Triggers follow YAML override &gt; programmatic &gt; annotation &gt; global. The loader is a
   * separate decision: a namespace with any declaration owns it, so a namespace that deliberately
   * registered no loader never borrows the deployment-wide one — only a key with no namespace at
   * all reaches the fallback.
   *
   * @param namespace the physical prefix, or {@code null} for a key with no namespace
   * @return the resolved policy, never {@code null}
   */
  private ResolvedNamespacePolicy computePolicy(@Nullable String namespace) {
    AnnotationPolicy yaml = namespace == null ? null : yamlOverrides.get(namespace);
    AnnotationPolicy annotation = namespace == null ? null : annotations.get(namespace);
    ProgrammaticWarm programmatic = namespace == null ? null : programmaticWarms.get(namespace);
    // A dynamic declaration has no single baseline to publish, so it reports the global contract and
    // marks itself dynamic: cold prewarm is refused rather than guessed, while a renewal still uses
    // the resident's stored durations.
    TtlContract ttl =
      annotation != null
        ? Objects.requireNonNull(annotation.ttl(), "an annotation declaration carries a TTL contract")
        : defaultTtlContract(false);

    TriggerChoice prewarm = resolveTrigger(
      yaml == null ? null : yaml.prewarm(),
      programmatic == null ? null : programmatic.prewarm(),
      annotation == null ? null : annotation.prewarm(),
      properties.getWarm().getPrewarm().getTrigger()
    );
    // keepWarm is independent of softTtl: a soft window is a read-path stale policy, whereas a
    // renewal is a background-load policy (design decisions: heat plane).
    TriggerChoice keepWarm = resolveTrigger(
      yaml == null ? null : yaml.keepWarm(),
      programmatic == null ? null : programmatic.keepWarm(),
      annotation == null ? null : annotation.keepWarm(),
      properties.getWarm().getKeepWarm().getTrigger()
    );

    // A registered namespace owns its loader decision. Falling back to a deployment-wide loader
    // for a namespace that deliberately has none would let a global bean warm another
    // namespace's key format. Only a key with no namespace at all reaches the fallback: with
    // {@code namespace == null} all three lookups above are already null, so their union alone is
    // the test.
    boolean known = annotation != null || programmatic != null || yaml != null;
    @SuppressWarnings("unchecked")
    CacheLoader<String, Object> loader =
      programmatic != null && programmatic.loader() != null
        ? (CacheLoader<String, Object>) programmatic.loader()
        : known
          ? null
          : fallbackLoader != null
            ? fallbackLoader
            : globalLoader;
    return new ResolvedNamespacePolicy(
      ttl,
      prewarm.trigger(),
      prewarm.source(),
      keepWarm.trigger(),
      keepWarm.source(),
      loader
    );
  }

  /**
   * The one precedence chain for a warming trigger: YAML override, programmatic registration,
   * annotation declaration, then the caller-supplied global default.
   */
  private static TriggerChoice resolveTrigger(
    @Nullable HeatTrigger yaml,
    @Nullable HeatTrigger programmatic,
    @Nullable HeatTrigger annotation,
    HeatTrigger globalDefault
  ) {
    if (yaml != null) {
      return new TriggerChoice(yaml, ResolvedNamespacePolicy.Source.YAML_OVERRIDE);
    }
    if (programmatic != null) {
      return new TriggerChoice(programmatic, ResolvedNamespacePolicy.Source.PROGRAMMATIC);
    }
    if (annotation != null) {
      return new TriggerChoice(annotation, ResolvedNamespacePolicy.Source.ANNOTATION);
    }
    return new TriggerChoice(globalDefault, ResolvedNamespacePolicy.Source.GLOBAL);
  }

  private TtlContract defaultTtlContract(boolean dynamicTtl) {
    return new TtlContract(properties.getHardTtlMs(), properties.getSoftTtlMs(), dynamicTtl);
  }

  private static @Nullable HeatTrigger mergeTrigger(
    String attribute,
    String namespace,
    @Nullable HeatTrigger existing,
    @Nullable HeatTrigger candidate
  ) {
    return Merge.mergeOrThrow(
      existing,
      candidate,
      () ->
        "Conflicting " + attribute + " declarations in namespace " + namespace + ": " + existing + " vs " + candidate
    );
  }

  /**
   * Renders a physical prefix for a log line or an exception: the NUL namespace delimiter is
   * invisible in a terminal and would make two namespaces look identical.
   */
  private static String displayNamespace(String namespace) {
    return namespace.replace("\u0000", "\\u0000");
  }

  /**
   * Rejects a registration that would land after {@link #validateAndFreeze()}: the published
   * snapshot would not contain it, so the declaration would be dropped silently while its owner
   * believes it took effect. An annotation keeps its own tolerate-and-ignore path for a bean
   * proxied after the freeze.
   *
   * @param action the operation being refused, for the exception message
   * @throws IllegalStateException when the registry is already frozen
   */
  private void assertNotFrozen(String action) {
    if (frozen != null) {
      throw new IllegalStateException("NamespacePolicyRegistry is already frozen; cannot " + action);
    }
  }

  /**
   * One annotated method's resolved declaration, in the shape the registry stores.
   *
   * @param namespace  the physical namespace prefix (ends with the delimiter)
   * @param hardTtlMs  declared hard TTL ({@code 0}/{@code -1} = inherit)
   * @param softTtlMs  declared soft TTL ({@code 0} = inherit, {@code -1} = disabled)
   * @param dynamicTtl whether a TTL attribute is evaluated per call
   * @param prewarm    declared prewarm trigger, or {@code null}
   * @param keepWarm   declared keep-warm trigger, or {@code null}
   */
  public record AnnotatedDeclaration(
    String namespace,
    long hardTtlMs,
    long softTtlMs,
    boolean dynamicTtl,
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm
  ) {}

  /**
   * Reads the operator overrides into the physical prefixes a key resolves to.
   *
   * <p>One map, one rule: an entry names a bare namespace — an annotation cache name or a
   * programmatic prefix — and {@link NamespaceKeys#physicalPrefixOf(String)} places it under the
   * configured delimiter. Annotations and programmatic registrations resolve to the same prefix, so
   * the two former maps were aliases with two different validation messages and a bogus "declared in
   * both" conflict that could only fire for the same key written twice.
   *
   * @param overrides the configured overrides, keyed by bare namespace
   * @return an immutable prefix-to-declaration map
   */
  private Map<String, AnnotationPolicy> buildOverrides(
    Map<String, ZetaProperties.Warm.TriggerOverride> overrides
  ) {
    Map<String, AnnotationPolicy> resolved = new LinkedHashMap<>();
    overrides.forEach((namespace, override) -> {
      if (namespace == null || namespace.isBlank() || override == null) {
        return;
      }
      if (CacheKeysPolicy.containsDelimiter(namespace)) {
        throw new IllegalStateException(
          "zeta.local.warm.overrides key '" + namespace + "' must be a bare namespace without ':' or U+0000"
        );
      }
      resolved.put(
        keys.physicalPrefixOf(namespace),
        AnnotationPolicy.yaml(override.getPrewarm(), override.getKeepWarm())
      );
    });
    return Map.copyOf(resolved);
  }

  /** The one immutable state a frozen registry publishes. */
  private record FrozenSnapshot(
    Map<String, ResolvedNamespacePolicy> policies,
    ResolvedNamespacePolicy defaultPolicy,
    boolean activeKeepWarm,
    boolean activeLocalPrewarm,
    boolean defaultKeepWarmActive,
    String[] keepWarmPrefixes,
    ResolvedNamespacePolicy[] keepWarmPolicies
  ) {
    /**
     * Whether a keep-warm lookup can answer from the pre-split arrays: only when no default policy
     * can make an unlisted key warm and the array is small enough that a linear scan beats hashing
     * the key's prefix.
     */
    private boolean fastKeepWarmLookup() {
      return !defaultKeepWarmActive && keepWarmPrefixes.length > 0 && keepWarmPrefixes.length <= 8;
    }
  }

  /** One resolved trigger and the layer that decided it. */
  private record TriggerChoice(HeatTrigger trigger, ResolvedNamespacePolicy.Source source) {}

  /**
   * One namespace declaration: its two triggers and, for an annotation, the TTL baseline its entries
   * are created with. A YAML override carries no TTL — an operator may only stop a trigger.
   *
   * @param prewarm  the declared prewarm trigger, or {@code null} to inherit
   * @param keepWarm the declared keep-warm trigger, or {@code null} to inherit
   * @param ttl      the TTL contract for an annotation declaration, or {@code null} for YAML
   */
  private record AnnotationPolicy(
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm,
    @Nullable TtlContract ttl
  ) {
    /** One YAML override: triggers only. */
    private static AnnotationPolicy yaml(@Nullable HeatTrigger prewarm, @Nullable HeatTrigger keepWarm) {
      return new AnnotationPolicy(prewarm, keepWarm, null);
    }
  }

  /**
   * One namespace's programmatic declaration.
   *
   * @param prewarm  the declared prewarm trigger, or {@code null} to inherit
   * @param keepWarm the declared keep-warm trigger, or {@code null} to inherit
   * @param loader   the namespace's background loader, or {@code null} when it declares none
   */
  private record ProgrammaticWarm(
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm,
    @Nullable CacheLoader<String, ?> loader
  ) {}
}
