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
package io.github.hyshmily.zeta.annotation;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.annotation.AnnotatedWarmLoaderBinder.WarmSpec;
import io.github.hyshmily.zeta.annotation.support.*;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyFormat;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import io.github.hyshmily.zeta.util.Merge;
import java.lang.annotation.Annotation;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.core.*;
import org.springframework.core.annotation.AnnotationFilter;
import org.springframework.core.annotation.MergedAnnotation;
import org.springframework.core.annotation.MergedAnnotations;
import org.springframework.core.annotation.RepeatableContainers;
import org.springframework.expression.spel.SpelCompilerMode;
import org.springframework.expression.spel.SpelParserConfiguration;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

/**
 * Resolves an annotated method group into the single {@link CachePlan} executed by the cache
 * interceptor.
 *
 * <p>Resolution serves as the fail-fast boundary: a blank namespace, a {@code void}/{@code Void}
 * return type, conflicting verbs, an unparsable SpEL expression, an unknown variable, or a pre-body
 * {@code #result} reference fails bean creation rather than waiting for the first request.
 * Annotation lookup reads each method's or type's own {@code DIRECT} declarations through Spring's
 * {@link MergedAnnotations}, so composed annotations and {@code @AliasFor} overrides resolve
 * uniformly while the explicit hierarchy walk decides which type contributes which attribute.
 *
 * <p>The first query against a class resolves every candidate method once; subsequent lookups are
 * served from an immutable per-class table.
 *
 * <p><b>Two-phase initialization.</b> This resolver is constructed while the auto-proxy advisor is
 * built, before {@code BeanPostProcessor} registration completes. It therefore accepts the
 * namespace contract registry and key-format registry as lazy suppliers to avoid eagerly
 * instantiating the cache engine or user beans ahead of post-processing.
 *
 * <p><b>Warm specs.</b> A method declaring {@code selfWarmLoader = true} contributes a
 * {@link WarmSpec} keyed by physical namespace. Two distinct methods claiming the same namespace
 * fail resolution so no ambiguous loader is ever published.
 */
public final class PlanResolver {

  private static final String ZETA_CACHED = "@ZetaCached";
  private static final String ZETA_PUT = "@ZetaPut";
  private static final String ZETA_INVALIDATE = "@ZetaInvalidate";

  private static final RepeatableContainers REPEATABLE_INVALIDATES = RepeatableContainers.of(
    ZetaInvalidate.class,
    ZetaInvalidates.class
  );

  /** Embedded-value resolution for {@code ${...}} in {@code cache} and TTL attributes. */
  private final @Nullable ConfigurableBeanFactory beanFactory;

  /** Late-bound plan-time key-format registry consulted by the first resolved plan. */
  private final Supplier<@Nullable NamespaceKeys> keysSupplier;

  /** Late-bound namespace contract registry consulted by the first plan publishing a contract. */
  private final Supplier<@Nullable NamespacePolicyRegistry> contractsSupplier;

  /** Whether {@link #contracts} has been resolved; written under {@code this}. */
  private volatile boolean contractsResolved;

  /** Resolved key-format registry, falling back to a TYPED-only instance when absent. */
  private volatile @Nullable NamespaceKeys keys;

  /** Resolved contract registry, or {@code null} if the supplier yielded none. */
  private volatile @Nullable NamespacePolicyRegistry contracts;

  /**
   * SpEL parser in {@link SpelCompilerMode#MIXED} mode, bound to the bean factory's class loader
   * (or the default class loader when none is configured).
   */
  private final SpelExpressionParser parser;

  /** Reflection caches shared across evaluation phases and scoped to this resolver's lifecycle. */
  private final ZetaEvaluationContext.ExpressionSupport expressionSupport;

  private final ParameterNameDiscoverer parameterNameDiscoverer = new DefaultParameterNameDiscoverer();

  /**
   * Single-flight locks, one per receiver class currently being scanned. An entry exists only while
   * a scan runs, so the map never retains a scanned class beyond the work it guards.
   */
  private final Map<Class<?>, Object> scanLocks = new ConcurrentHashMap<>();

  /**
   * Per-target-class plan tables. Scoped to this resolver rather than a static {@link ClassValue}
   * so cached plans and compiled SpEL do not pin application class loaders across restarts.
   */
  private final Map<Class<?>, PlanTable> classPlans = new ConcurrentHashMap<>();

  /**
   * Reflective target methods keyed by {@code (plan method, target class)}. A proxy or repository
   * hit asks the same question on every call, and the answer — including the packed signature — is a
   * pure function of that pair.
   */
  private final Map<MethodTargetKey, Optional<InvocableMethod>> invocableMethods = new ConcurrentHashMap<>();

  /** Warmed methods keyed by physical namespace prefix, also acting as the warm-state monitor. */
  private final Map<String, WarmSpec> warmSpecs = new LinkedHashMap<>();

  /**
   * Every read method seen in each PLAIN namespace, used to reject a self-warming loader that would
   * decode keys produced by a sibling method.
   *
   * <p>A set, not one representative: keeping only the first method of a namespace made the check
   * asymmetric — a later subclass override that binds a loader was compared against that one
   * method and released, silently hiding a second, genuinely conflicting reader.
   */
  @GuardedBy("warmSpecs")
  private final Map<String, Set<Method>> plainReads = new HashMap<>();

  /** The self-warming method of each PLAIN namespace. */
  @GuardedBy("warmSpecs")
  private final Map<String, Method> plainWarmOwners = new HashMap<>();

  /**
   * Creates a standalone resolver with no namespace registries: plans are built and validated, no
   * contracts are published, and every namespace uses {@link KeyFormat#TYPED}.
   *
   * @param beanFactory the bean factory backing {@code ${...}} placeholders when it is a
   *                    {@link ConfigurableBeanFactory}; may be {@code null} to disable them
   * @throws IllegalStateException if no class loader is available for SpEL
   */
  public PlanResolver(@Nullable BeanFactory beanFactory) {
    this(beanFactory, () -> null, () -> null);
  }

  /**
   * Creates a plan resolver with lazy namespace registries.
   *
   * @param beanFactory the bean factory backing {@code ${...}} placeholders when it is a
   *                    {@link ConfigurableBeanFactory}; may be {@code null} to disable them
   * @param contracts   supplier returning the registry for namespace TTL and warming contracts, or
   *                    supplying {@code null} to disable contract publication
   * @param keys        supplier returning the plan-time key-format registry, or supplying
   *                    {@code null} for a {@link KeyFormat#TYPED}-only resolver
   * @throws IllegalStateException if no class loader is available for SpEL
   */
  public PlanResolver(
    @Nullable BeanFactory beanFactory,
    Supplier<@Nullable NamespacePolicyRegistry> contracts,
    Supplier<@Nullable NamespaceKeys> keys
  ) {
    this.contractsSupplier = contracts;
    this.keysSupplier = keys;
    this.beanFactory = beanFactory instanceof ConfigurableBeanFactory configurable ? configurable : null;
    ClassLoader classLoader = resolveClassLoader(this.beanFactory);
    this.parser = new SpelExpressionParser(new SpelParserConfiguration(SpelCompilerMode.MIXED, classLoader));
    this.expressionSupport = new ZetaEvaluationContext.ExpressionSupport(beanFactory, classLoader);
  }

  /**
   * Answers Spring's pointcut matching check and triggers fail-fast validation of the target class.
   *
   * <p>Any malformed cache annotation on {@code targetClass} fails here during bean creation rather
   * than on the first invocation.
   *
   * @param method      the candidate method queried by the pointcut
   * @param targetClass the target class resolved by the pointcut
   * @return {@code true} if the method is eligible and carries a resolved {@link CachePlan}
   */
  boolean matches(Method method, Class<?> targetClass) {
    return !ignored(method) && lookupPlanForMethod(method, targetClass) != null;
  }

  /**
   * Resolves the {@link CachePlan} for one method on the given target class.
   *
   * <p>The target class's table is computed once and shared between proxies and their user classes.
   * When a direct lookup misses, resolution falls back first to the method's declaring class (for
   * nested interface proxies whose target does not implement the nested view) and then to the
   * most-specific method on the user class.
   *
   * @param method      the invoked or queried method
   * @param targetClass the class against which the plan is resolved
   * @return the resolved {@link CachePlan}, or {@code null} if no view carries a cache verb
   */
  @Nullable
  CachePlan lookupPlanForMethod(Method method, Class<?> targetClass) {
    PlanTable table = lookupOrScanPlanTable(targetClass);
    CachePlan plan = table.plans().get(method);
    if (plan != null) {
      return plan;
    }
    Class<?> userClass = table.userClass();
    if (!method.getDeclaringClass().isAssignableFrom(userClass)) {
      plan = lookupOrScanPlanTable(method.getDeclaringClass()).plans().get(method);
      if (plan != null) {
        return plan;
      }
    }
    if (table.plans().isEmpty()) {
      return null;
    }
    Method specific = BridgeMethodResolver.getMostSpecificMethod(method, userClass);
    return specific == method ? null : table.plans().get(specific);
  }

  /**
   * Returns the already-cached plan table for a receiver class without triggering a scan.
   *
   * <p>Used on the interceptor's hot path to bypass proxy classification on steady-state hits.
   *
   * @param receiverClass the runtime class of the invocation receiver
   * @return the cached {@link PlanTable}, or {@code null} if the class has not been scanned
   */
  @Nullable
  PlanTable cachedTable(Class<?> receiverClass) {
    return classPlans.get(receiverClass);
  }

  /**
   * Builds a fresh SpEL evaluation context for one invocation phase.
   *
   * @param plan        the plan being executed
   * @param target      the unwrapped target instance, or {@code null}
   * @param targetClass the authoritative target class
   * @param args        the invocation arguments
   * @return a thread-confined evaluation context
   */
  ZetaEvaluationContext createContext(CachePlan plan, @Nullable Object target, Class<?> targetClass, Object[] args) {
    return ZetaEvaluationContext.create(
      target,
      targetClass,
      plan.specific(),
      args,
      plan.bindings(),
      expressionSupport,
      plan.needsRoot()
    );
  }

  /**
   * Builds a context whose only invocation input is {@code #result}, for a background warm loader
   * whose {@code unless} is validated to read nothing else.
   *
   * @param result the method return value, which may be {@code null}
   * @return a result-only evaluation context
   */
  ZetaEvaluationContext createResultContext(@Nullable Object result) {
    return ZetaEvaluationContext.forResult(result, expressionSupport);
  }

  /**
   * Returns an immutable snapshot of all {@link WarmSpec} entries collected during plan resolution.
   *
   * @return an immutable collection of collected warm specifications
   */
  Collection<WarmSpec> warmSpecs() {
    synchronized (warmSpecs) {
      return List.copyOf(warmSpecs.values());
    }
  }

  /**
   * Resolves the concrete reflective {@link Method} to invoke on {@code target} during background
   * refresh, falling back to an erased supertype implementation when necessary, and makes it
   * accessible.
   *
   * @param specific the plan's most-specific method
   * @param target   the unwrapped invocation target
   * @return the accessible method and its packed signature, invocable on {@code target}
   * @throws IllegalStateException if no compatible method exists on {@code target}
   */
  InvocableMethod targetMethod(Method specific, Object target) {
    Class<?> targetType = target.getClass();
    InvocableMethod method = resolveInvocable(specific, targetType);
    if (method == null) {
      throw new IllegalStateException(
        "no method on " + targetType.getName() + " can invoke " + specific + " for a reflective refresh"
      );
    }
    return method;
  }

  /**
   * Returns the cached, accessible target method for one {@code (plan method, target class)} pair,
   * or {@code null} if {@code targetType} exposes no compatible method to invoke.
   */
  private @Nullable InvocableMethod resolveInvocable(Method specific, Class<?> targetType) {
    return invocableMethods
      .computeIfAbsent(new MethodTargetKey(specific, targetType), key -> {
        Method found = findInvocableMethod(key.method(), key.targetType());
        return found == null ? Optional.empty() : Optional.of(InvocableMethod.of(found));
      })
      .orElse(null);
  }

  /**
   * Selects the method to invoke reflectively on {@code targetType}, preferring Spring's invocable
   * view and falling back to an erased declaration the target can actually run.
   */
  private static @Nullable Method findInvocableMethod(Method specific, Class<?> targetType) {
    Method method = null;
    try {
      method = AopUtils.selectInvocableMethod(specific, targetType);
    } catch (IllegalStateException notInvocable) {
      // Fall back to an erased implementation when the target only implements a generic supertype.
    }
    if (
      method == null ||
      !method.getDeclaringClass().isAssignableFrom(targetType) ||
      Modifier.isStatic(method.getModifiers())
    ) {
      method = findErasedMethod(specific, targetType);
    }
    if (method != null) {
      ReflectionUtils.makeAccessible(method);
    }
    return method;
  }

  /**
   * Returns the cached plan table for {@code targetClass}, scanning and publishing it on first
   * access. CGLIB proxies share their user class's table while JDK proxies scan their business
   * interfaces together.
   */
  private PlanTable lookupOrScanPlanTable(Class<?> targetClass) {
    PlanTable cached = classPlans.get(targetClass);
    if (cached != null) {
      return cached;
    }
    Class<?> userClass = ClassUtils.getUserClass(targetClass);
    if (userClass != targetClass) {
      return register(targetClass, userClass, lookupOrScanPlanTable(userClass).plans());
    }
    return Proxy.isProxyClass(userClass) ? scanProxy(userClass) : scanUnderLock(userClass, Set.of(userClass));
  }

  /**
   * Scans one receiver class once, serializing concurrent first callers on a transient per-class
   * lock.
   *
   * <p>Two threads that miss the table at the same time would otherwise both walk the interface
   * graph, both compile every expression and both publish the same warm specs and key-format
   * declarations — duplicated startup work, and a second scan racing the first one's publication.
   * The lock is dropped as soon as the table is published, so it lives only as long as the scan it
   * guards.
   */
  private PlanTable scanUnderLock(Class<?> receiverClass, Set<Class<?>> roots) {
    while (true) {
      Object lock = scanLocks.computeIfAbsent(receiverClass, key -> new Object());
      synchronized (lock) {
        if (scanLocks.get(receiverClass) != lock) {
          // Another scan finished and dropped this lock while this thread was waiting for it, so a
          // second lock now owns the class. Publishing here would scan the same class twice and
          // race the first scan's warm-spec and key-format publication.
          PlanTable existing = classPlans.get(receiverClass);
          if (existing != null) {
            return existing;
          }
          continue;
        }
        try {
          PlanTable existing = classPlans.get(receiverClass);
          if (existing != null) {
            return existing;
          }
          return register(receiverClass, receiverClass, scanRoots(roots));
        } finally {
          scanLocks.remove(receiverClass, lock);
        }
      }
    }
  }

  /**
   * Publishes a newly constructed {@link PlanTable} under {@code targetClass}, returning the
   * existing table if another thread won the race.
   */
  private PlanTable register(Class<?> targetClass, Class<?> userClass, Map<Method, CachePlan> plans) {
    PlanTable created = PlanTable.of(targetClass, userClass, plans);
    PlanTable existing = classPlans.putIfAbsent(targetClass, created);
    return existing != null ? existing : created;
  }

  /**
   * Builds the plan table of a JDK dynamic proxy from its business interfaces.
   *
   * <p>The generated class is an implementation detail no expression may observe, so the table is
   * published under the single business interface whenever the proxy has one. Infrastructure
   * interfaces are excluded by {@link ProxySupport#isInfrastructure(Class)}; a business interface
   * that another business interface already extends is excluded too, because
   * {@link #collectScanClasses} reaches it through the interface graph — Spring Data publishes
   * {@code UserRepository} next to the {@code Repository} marker it extends, and counting both left
   * the proxy with no single view.
   *
   * <p>One root reuses that interface's table, so the proxy lookup and the interface lookup answer
   * with one plan instance and every expression is compiled once. Only a proxy that genuinely
   * exposes sibling business views is scanned as itself.
   */
  private PlanTable scanProxy(Class<?> proxyClass) {
    List<Class<?>> candidates = new ArrayList<>();
    for (Class<?> candidate : proxyClass.getInterfaces()) {
      if (!ProxySupport.isInfrastructure(candidate)) {
        candidates.add(candidate);
      }
    }
    if (candidates.isEmpty()) {
      return register(proxyClass, proxyClass, Map.of());
    }
    List<Class<?>> roots = maximalInterfaces(candidates);
    if (roots.size() == 1) {
      Class<?> single = roots.get(0);
      return register(proxyClass, single, lookupOrScanPlanTable(single).plans());
    }
    return scanUnderLock(proxyClass, new LinkedHashSet<>(roots));
  }

  /**
   * Filters interfaces to those no other one extends.
   *
   * <p>A JDK proxy's business views: a super-interface is reachable from the sub-interface, so it
   * is not an independent peer for the proxy's scan root.
   */
  private static List<Class<?>> maximalInterfaces(List<Class<?>> candidates) {
    List<Class<?>> maximal = new ArrayList<>(candidates.size());
    for (Class<?> candidate : candidates) {
      boolean dominated = false;
      for (Class<?> other : candidates) {
        if (other != candidate && candidate.isAssignableFrom(other)) {
          dominated = true;
          break;
        }
      }
      if (!dominated) {
        maximal.add(candidate);
      }
    }
    return maximal;
  }

  /**
   * Scans one or more root types together, building one {@link CachePlan} per logical method
   * signature group and publishing any validated {@link WarmSpec} declarations.
   *
   * <p>Orchestration delegates to {@link #collectScanClasses}, {@link #groupViewsBySignature},
   * {@link #buildPlansForGroups} and {@link #commitScanState}, which publishes the warm specs and
   * the namespace contracts together.
   */
  private Map<Method, CachePlan> scanRoots(Set<Class<?>> roots) {
    Set<Class<?>> classes = collectScanClasses(roots);
    if (!hasCacheVerb(classes)) {
      // Most beans carry no cache annotation; skip bridge resolution, generic signature building
      // and method grouping for them entirely.
      return Map.of();
    }
    ViewGroups groups = groupViewsBySignature(classes, roots);
    BuiltPlans built = buildPlansForGroups(roots, groups);
    // Nothing is published until every group in this scan has validated: when a later method fails,
    // an earlier method's TTL or trigger declaration must not survive in the registry.
    commitScanState(built.warmed(), built.reads(), built.contracts());
    return Map.copyOf(built.resolved());
  }

  /**
   * Returns whether any scanned class declares a cache verb method. The check runs before the
   * expensive grouping pass so an unannotated bean publishes an empty table immediately.
   */
  private static boolean hasCacheVerb(Set<Class<?>> classes) {
    for (Class<?> candidateClass : classes) {
      for (Method candidate : ReflectionUtils.getDeclaredMethods(candidateClass)) {
        // A method with no declared annotation cannot carry a verb, and this runs for every method
        // of every scanned type; the merged scan below is only paid for a candidate that has one.
        if (ignored(candidate) || candidate.getDeclaredAnnotations().length == 0) {
          continue;
        }
        // The same merged view `declaredVerb` reads, so a repeatable @ZetaInvalidates container and a
        // meta-present verb are detected here exactly as they are there.
        MergedAnnotations annotations = directAnnotations(candidate);
        if (
          annotations.isPresent(ZetaCached.class) ||
          annotations.isPresent(ZetaPut.class) ||
          annotations.isPresent(ZetaInvalidate.class)
        ) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Collects every root type plus its superclass chain and every transitively implemented or
   * extended interface, each exactly once.
   */
  private static Set<Class<?>> collectScanClasses(Set<Class<?>> roots) {
    Set<Class<?>> classes = new LinkedHashSet<>();
    Deque<Class<?>> pending = new ArrayDeque<>(roots);
    while (!pending.isEmpty()) {
      Class<?> current = pending.removeFirst();
      if (current == Object.class || !classes.add(current)) {
        continue;
      }
      Class<?> superclass = current.getSuperclass();
      if (superclass != null) {
        pending.add(superclass);
      }
      Collections.addAll(pending, current.getInterfaces());
    }
    return classes;
  }

  /**
   * Groups all candidate method views by erased signature and determines each group's most-specific
   * owner method.
   *
   * <p>A child interface that specializes its parent's type variable produces no bridge method, so
   * {@code find(Long)} and {@code find(Object)} are two views of one logical method only after the
   * parent view is resolved against the child's type arguments.
   */
  private static ViewGroups groupViewsBySignature(Set<Class<?>> classes, Set<Class<?>> roots) {
    Map<MethodSignature, Method> specificBySignature = new LinkedHashMap<>();
    Map<MethodSignature, Set<Method>> viewsBySignature = new LinkedHashMap<>();
    for (Class<?> candidateClass : classes) {
      for (Method candidate : ReflectionUtils.getDeclaredMethods(candidateClass)) {
        if (ignored(candidate)) {
          continue;
        }
        Method specific = getSpecificMethod(candidate, roots, classes);
        MethodSignature signature = new MethodSignature(specific);
        specificBySignature.merge(signature, specific, PlanResolver::moreSpecificOwner);
        viewsBySignature.computeIfAbsent(signature, key -> new LinkedHashSet<>()).add(candidate);
      }
    }
    return new ViewGroups(specificBySignature, viewsBySignature);
  }

  /**
   * Builds one {@link CachePlan} per signature group and maps every view of the group to that plan.
   *
   * <p>The verb is resolved before any expression is compiled: most scanned methods carry no cache
   * annotation, and a hierarchy scan per unannotated method would otherwise dominate startup.
   */
  private BuiltPlans buildPlansForGroups(Set<Class<?>> roots, ViewGroups groups) {
    List<WarmSpec> warmed = new ArrayList<>();
    List<ReadDeclaration> reads = new ArrayList<>();
    Map<Method, CachePlan> resolved = new HashMap<>();
    List<PendingContract> contracts = new ArrayList<>();
    for (Map.Entry<MethodSignature, Set<Method>> entry : groups.viewsBySignature().entrySet()) {
      Method specific = Objects.requireNonNull(
        groups.specificBySignature().get(entry.getKey()),
        "every signature group has a specific view"
      );
      Set<Method> views = entry.getValue();
      Verb verb = resolveVerb(specific, views);
      if (verb == null) {
        continue;
      }

      Class<?> beanClass = selectBeanClass(roots, specific);
      CachePlan plan = buildPlan(verb, specific, views, beanClass, warmed, reads, contracts);
      resolved.put(specific, plan);
      for (Method view : views) {
        resolved.put(view, plan);
      }
    }
    return new BuiltPlans(resolved, warmed, contracts, reads);
  }

  private CachePlan buildPlan(
    Verb verb,
    Method specific,
    Set<Method> views,
    Class<?> beanClass,
    List<WarmSpec> warmed,
    List<ReadDeclaration> reads,
    List<PendingContract> contracts
  ) {
    String[] parameterNames = parameterNames(verb.view(), specific, views);
    ParameterBindings bindings = ParameterBindings.of(beanClass, specific, parameterNames);
    MethodResolution resolution = new MethodResolution(specific, beanClass, bindings);

    Object declaration = verb.declaration();
    if (declaration instanceof ZetaCached read) {
      return resolution.readPlan(read, warmed, reads, contracts);
    }
    if (declaration instanceof ZetaPut write) {
      return resolution.writePlan(write);
    }
    @SuppressWarnings("unchecked")
    List<ZetaInvalidate> annotations = (List<ZetaInvalidate>) declaration;
    List<CachePlan.Invalidate.Operation> operations = new ArrayList<>(annotations.size());
    for (ZetaInvalidate annotation : annotations) {
      operations.add(resolution.invalidateOperation(annotation));
    }

    return CachePlan.Invalidate.of(specific, bindings, operations, returnsOptional(beanClass, specific));
  }

  /**
   * Publishes one scan's warm specifications and namespace contracts as one step: the batch is
   * first validated against itself and the loaders already published, then the contracts are
   * published under the warm-spec monitor, and only then are the warm specs merged. A commit
   * failure therefore leaves neither a warm loader nor a contract behind, which is the publication
   * contract the scan guard promises. The lock order is {@code warmSpecs} →
   * {@code NamespacePolicyRegistry}; no path takes them in the other order, and the registry lookup
   * itself runs before any of them.
   */
  private void commitScanState(List<WarmSpec> warmed, List<ReadDeclaration> reads, List<PendingContract> contracts) {
    // Resolved before any monitor is taken: the supplier can ask the bean factory for the engine,
    // and Spring holds its singleton lock while creating that bean. Taking the PlanResolver or
    // warm-spec monitor first and then waiting for the factory is the AB-BA pair that stalls
    // startup, so the registry is looked up on the caller's plain stack.
    NamespacePolicyRegistry registry = contracts.isEmpty() ? null : contracts();
    synchronized (warmSpecs) {
      Map<String, WarmSpec> batch = warmed.isEmpty() ? Map.of() : new LinkedHashMap<>(warmed.size());
      for (WarmSpec spec : warmed) {
        String prefix = spec.encoding().physicalPrefix();
        WarmSpec existing = batch.get(prefix);
        if (existing == null) {
          existing = warmSpecs.get(prefix);
        }
        if (existing != null && !sameLoader(existing, spec)) {
          throw new IllegalStateException(
            "namespace '" +
              spec.encoding().namespace() +
              "' declares more than one selfWarmLoader method: " +
              existing.beanClass().getName() +
              " (" +
              existing.specific() +
              ") and " +
              spec.beanClass().getName() +
              " (" +
              spec.specific() +
              ")"
          );
        }
        batch.merge(prefix, spec, PlanResolver::moreSpecificWarmSpec);
      }
      // PLAIN declarations are validated into staging maps and published only after every check and
      // the contract registry have succeeded. Writing them inside the validation loop left the
      // resolver with half a namespace when a later declaration failed, so a follow-up scan (for
      // example after a failed bean) saw state from a scan that never completed and reported
      // conflicts against declarations the application never got.
      Map<String, Method> stagedPlainWarm = new LinkedHashMap<>();
      Map<String, Set<Method>> stagedPlainReads = new LinkedHashMap<>();
      for (ReadDeclaration read : reads) {
        if (!read.plain()) {
          continue;
        }
        String prefix = read.prefix();
        Method warmOwner = stagedPlainWarm.containsKey(prefix) ? stagedPlainWarm.get(prefix) : plainWarmOwners.get(prefix);
        // Both maps are consulted so a batch that scans the same namespace twice cannot hide its
        // own conflict behind the other map's empty slot.
        Method conflict = null;
        if (read.warm()) {
          conflict = firstConflictingRead(plainReads.get(prefix), read.specific(), read.beanClass());
          if (conflict == null) {
            conflict = firstConflictingRead(stagedPlainReads.get(prefix), read.specific(), read.beanClass());
          }
        } else if (warmOwner != null && !sameMethod(warmOwner, read.specific(), read.beanClass())) {
          conflict = warmOwner;
        }
        if (conflict != null) {
          throw new IllegalStateException(
            "PLAIN namespace '" +
              prefix +
              "' cannot bind a selfWarmLoader while another @ZetaCached method addresses the same keys: " +
              conflict +
              " and " +
              read.specific() +
              "; use one warmed read method, TYPED, or a ZetaWarmConfigurer loader"
          );
        }
        if (read.warm()) {
          stagedPlainWarm.put(prefix, read.specific());
        }
        stagedPlainReads.computeIfAbsent(prefix, unused -> new LinkedHashSet<>(2)).add(read.specific());
      }
      if (registry != null) {
        registry.registerAnnotatedNamespaces(toDeclarations(contracts));
      }
      plainWarmOwners.putAll(stagedPlainWarm);
      stagedPlainReads.forEach((prefix, methods) ->
        plainReads.computeIfAbsent(prefix, unused -> new LinkedHashSet<>(2)).addAll(methods)
      );
      batch.forEach((prefix, spec) -> warmSpecs.merge(prefix, spec, PlanResolver::moreSpecificWarmSpec));
    }
  }

  /**
   * The first read method of {@code existing} that is not the same logical method as
   * {@code specific} when dispatched through {@code beanClass}, or {@code null} when they all are.
   *
   * <p>The bean class is what makes an inherited body and an interface view one method; comparing
   * with an unknown target class rejects a perfectly legal {@code interface Api -> class Impl
   * extends Base} inheritance as two readers and blocks startup.
   */
  private static @Nullable Method firstConflictingRead(
    @Nullable Set<Method> existing,
    Method specific,
    Class<?> beanClass
  ) {
    if (existing == null) {
      return null;
    }
    for (Method candidate : existing) {
      if (!sameMethod(candidate, specific, beanClass)) {
        return candidate;
      }
    }
    return null;
  }

  /**
   * Upgrades a published warm spec to the concrete implementation class when the same namespace is
   * first seen through an interface view and later through the bean. The loader identity is already
   * validated by {@link #sameLoader}; only the scanned bean class (used to locate the bean) is
   * refined.
   */
  private static WarmSpec moreSpecificWarmSpec(WarmSpec current, WarmSpec candidate) {
    return current.beanClass() != candidate.beanClass() && current.beanClass().isAssignableFrom(candidate.beanClass())
      ? candidate
      : current;
  }

  /**
   * Resolves the single cache verb declared across all views of a method group, rejecting mixed
   * verb types or conflicting maximal declarations.
   */
  private static @Nullable Verb resolveVerb(Method specific, Set<Method> views) {
    List<Verb> declarations = new ArrayList<>(views.size());
    for (Method view : views) {
      if (view.isBridge() && !view.equals(specific)) {
        continue;
      }
      Verb verb = declaredVerb(view);
      if (verb != null) {
        declarations.add(verb);
      }
    }
    if (declarations.isEmpty()) {
      return null;
    }

    String role = declarations.get(0).role();
    for (Verb verb : declarations) {
      if (!verb.role().equals(role)) {
        throw new IllegalStateException(
          ZETA_CACHED +
            ", " +
            ZETA_PUT +
            " and " +
            ZETA_INVALIDATE +
            " are mutually exclusive, but " +
            specific +
            " declares conflicting verbs: " +
            declarations.stream().map(Verb::role).distinct().toList()
        );
      }
    }

    // Compare only maximal views in the declaring-type partial order: an overridden declaration is
    // an attribute source rather than a competing configuration.
    List<Verb> maximal = new ArrayList<>(declarations.size());
    for (Verb candidate : declarations) {
      boolean dominated = false;
      for (Verb other : declarations) {
        if (other != candidate && dominates(other.view(), candidate.view())) {
          dominated = true;
          break;
        }
      }
      if (!dominated) {
        maximal.add(candidate);
      }
    }
    return chooseWinner(specific, maximal);
  }

  /**
   * Selects the winning maximal verb declaration (preferring the declaration on {@code specific})
   * and rejects any disagreeing maximal sibling declaration.
   */
  private static @NonNull Verb chooseWinner(Method specific, List<Verb> maximal) {
    Verb winner = maximal.get(0);
    for (Verb candidate : maximal) {
      if (candidate.view().equals(specific)) {
        winner = candidate;
        break;
      }
    }
    for (Verb candidate : maximal) {
      if (!winner.sameDeclaration(candidate)) {
        throw new IllegalStateException(
          "conflicting " +
            winner.role() +
            " declarations for " +
            specific +
            ": " +
            winner.declaration() +
            " vs " +
            candidate.declaration() +
            "; declare one on the implementation method"
        );
      }
    }
    return winner;
  }

  /**
   * Inspects direct and meta-annotations on one method view and extracts its single cache verb.
   */
  private static @Nullable Verb declaredVerb(Method method) {
    if (method.getDeclaredAnnotations().length == 0) {
      // A method with no declared annotation cannot carry a verb: a composed annotation is itself
      // declared here, and the merged view below can only add to declared annotations.
      return null;
    }
    MergedAnnotations annotations = directAnnotations(method);
    ZetaPut put = null;
    ZetaCached cached = null;
    List<ZetaInvalidate> invalidates = null;

    for (MergedAnnotation<Annotation> merged : annotations) {
      Class<? extends Annotation> type = merged.getType();
      if (type == ZetaCached.class) {
        cached = mergeAnnotation(ZETA_CACHED, cached, (ZetaCached) merged.synthesize(), method);
      } else if (type == ZetaPut.class) {
        put = mergeAnnotation(ZETA_PUT, put, (ZetaPut) merged.synthesize(), method);
      } else if (type == ZetaInvalidate.class) {
        if (invalidates == null) {
          invalidates = new ArrayList<>(2);
        }
        invalidates.add((ZetaInvalidate) merged.synthesize());
      }
    }

    int kindCount = (cached != null ? 1 : 0) + (put != null ? 1 : 0) + (invalidates != null ? 1 : 0);
    if (kindCount == 0) {
      return null;
    }
    if (kindCount > 1) {
      throw new IllegalStateException(
        ZETA_CACHED + ", " + ZETA_PUT + " and " + ZETA_INVALIDATE + " are mutually exclusive on " + method
      );
    }
    if (cached != null) {
      return new Verb(method, cached);
    }
    if (put != null) {
      return new Verb(method, put);
    }
    return new Verb(method, List.copyOf(new LinkedHashSet<>(invalidates)));
  }

  private static MergedAnnotations directAnnotations(Method method) {
    return MergedAnnotations.from(
      method,
      MergedAnnotations.SearchStrategy.DIRECT,
      REPEATABLE_INVALIDATES,
      AnnotationFilter.PLAIN
    );
  }

  /**
   * Merges a repeated declaration of the same single-value verb annotation on one method view.
   */
  private static <A extends Annotation> A mergeAnnotation(
    String role,
    @Nullable A current,
    A candidate,
    Method method
  ) {
    A merged = Merge.mergeOrThrow(
      current,
      candidate,
      () -> "conflicting " + role + " declarations on " + method + ": " + current + " vs " + candidate
    );
    return Objects.requireNonNull(merged, "mergeAnnotation always receives a candidate declaration");
  }

  /**
   * Discovers parameter names for a method group, prioritizing the view carrying the verb
   * annotation, then the most-specific method, and finally any non-bridge source view.
   */
  private String@Nullable [] parameterNames(Method annotated, Method specific, Set<Method> views) {
    String[] names = parameterNameDiscoverer.getParameterNames(annotated);
    if (names != null) {
      return names;
    }
    if (!specific.equals(annotated)) {
      names = parameterNameDiscoverer.getParameterNames(specific);
      if (names != null) {
        return names;
      }
    }
    for (Method view : views) {
      if (view.isBridge() || view.equals(specific)) {
        continue;
      }
      String[] candidate = parameterNameDiscoverer.getParameterNames(view);
      if (candidate != null) {
        return candidate;
      }
    }
    return null;
  }

  /**
   * Lazily resolves the namespace contract registry at most once.
   *
   * <p>The supplier runs on the caller's plain stack, never under this resolver's monitor: it asks
   * the bean factory for the engine, and Spring holds its singleton lock while creating that bean.
   * Holding the {@link PlanResolver} monitor across that call is one half of the AB-BA pair that
   * stalls startup, because a scan running inside bean creation takes the same monitor. Only the
   * publication of the answer is synchronized, so a racing first caller may ask the factory twice
   * and receives the same singleton.
   */
  private @Nullable NamespacePolicyRegistry contracts() {
    if (contractsResolved) {
      return contracts;
    }
    NamespacePolicyRegistry supplied = contractsSupplier.get();
    synchronized (this) {
      if (!contractsResolved) {
        contracts = supplied;
        contractsResolved = true;
      }
      return contracts;
    }
  }

  /**
   * Lazily resolves the plan-time key-format registry, defaulting to a {@link KeyFormat#TYPED}-only
   * instance when the supplier returns {@code null}. The supplier runs outside the monitor for the
   * same reason as {@link #contracts()}; the fallback is published under it, so every scan stages
   * its declarations into the one registry.
   */
  private NamespaceKeys keys() {
    NamespaceKeys resolved = keys;
    if (resolved != null) {
      return resolved;
    }
    NamespaceKeys supplied = keysSupplier.get();
    NamespaceKeys candidate = supplied != null ? supplied : new NamespaceKeys(KeyFormat.TYPED);
    synchronized (this) {
      if (keys == null) {
        keys = candidate;
      }
      return Objects.requireNonNull(keys, "the key registry was published under this monitor");
    }
  }

  /**
   * Converts one scan's pending contracts to the registry's declaration shape.
   *
   * <p>A contract is constant only when both TTL attributes folded to a constant; a dynamic one has
   * no static baseline to publish and is marked dynamic so a cold prewarm is refused instead of
   * guessed.
   */
  private static List<NamespacePolicyRegistry.AnnotatedDeclaration> toDeclarations(List<PendingContract> contracts) {
    List<NamespacePolicyRegistry.AnnotatedDeclaration> declarations = new ArrayList<>(contracts.size());
    for (PendingContract contract : contracts) {
      boolean constant = contract.hard().isConstant() && contract.soft().isConstant();
      declarations.add(
        new NamespacePolicyRegistry.AnnotatedDeclaration(
          contract.prefix(),
          constant ? contract.hard().evaluate(null) : 0L,
          constant ? contract.soft().evaluate(null) : 0L,
          !constant,
          contract.prewarm(),
          contract.keepWarm()
        )
      );
    }
    return declarations;
  }

  /**
   * Resolves {@code ${...}} placeholders in an annotation attribute and fails fast if resolution
   * errors or leaves any unresolved placeholder token behind.
   */
  private @Nullable String resolvePlaceholders(String role, @Nullable String raw, @Nullable Method method) {
    if (raw == null || !raw.contains("${")) {
      return raw;
    }
    String resolved = raw;
    if (beanFactory != null) {
      try {
        resolved = beanFactory.resolveEmbeddedValue(raw);
      } catch (RuntimeException e) {
        throw new IllegalStateException(role + " placeholder '" + raw + "' could not be resolved" + at(method), e);
      }
    }
    if (resolved != null && resolved.contains("${")) {
      throw new IllegalStateException(
        role +
          " placeholder was not resolved ('" +
          resolved +
          "')" +
          at(method) +
          "; register a placeholder resolver or replace the placeholder"
      );
    }
    return resolved;
  }

  private static ClassLoader resolveClassLoader(@Nullable ConfigurableBeanFactory beanFactory) {
    ClassLoader classLoader = beanFactory == null ? null : beanFactory.getBeanClassLoader();
    if (classLoader == null) {
      classLoader = ClassUtils.getDefaultClassLoader();
    }
    if (classLoader == null) {
      throw new IllegalStateException("no classloader available for SpEL; configure a bean classloader");
    }
    return classLoader;
  }

  /**
   * Returns whether {@code method} is excluded from pointcut matching, scanning, and interception.
   *
   * <p>Bridge methods are retained because they carry erased signatures needed for reflective
   * refresh, while non-bridge synthetic helpers are excluded.
   */
  private static boolean ignored(Method method) {
    return (
      ReflectionUtils.isObjectMethod(method) ||
      Modifier.isStatic(method.getModifiers()) ||
      Modifier.isPrivate(method.getModifiers()) ||
      (method.isSynthetic() && !method.isBridge())
    );
  }

  private static Method getSpecificMethod(Method candidate, Set<Class<?>> roots, Set<Class<?>> classes) {
    Method specific = BridgeMethodResolver.findBridgedMethod(candidate);
    for (Class<?> root : roots) {
      if (!specific.getDeclaringClass().isAssignableFrom(root)) {
        continue;
      }
      // The resolved method is the one `root` dispatches to, so its declaring class need not
      // implement the candidate's view: a body inherited from a superclass that implements nothing
      // is still the implementation. Answering with the view instead would make the plan's method
      // depend on scan order and would hide the body from the reflective refresh.
      specific = BridgeMethodResolver.getMostSpecificMethod(specific, root);
      // An interface root can expose a specialization the bytecode never bridged. It runs after
      // the most-specific lookup and outside its branch so an intermediate interface that only
      // redeclares the erased signature cannot end the walk early.
      if (root.isInterface()) {
        specific = resolveGenericInterfaceOverride(specific, root, classes);
      }
    }
    return specific;
  }

  /**
   * Maps an interface method declared with a type variable to the declaration a sub-interface
   * makes with the resolved type, when no bridge method connects them.
   *
   * <p>Only a parameter that is a type variable or a type-variable array is specialized; every
   * other method answers {@code false} from {@link #hasTypeVariableParameter} without allocating a
   * {@link ResolvableType}. A candidate that resolves back to the erased signature is skipped, so
   * an overload declared in the same interface is never folded into the parent's group.
   */
  private static Method resolveGenericInterfaceOverride(Method specific, Class<?> root, Set<Class<?>> classes) {
    if (!hasTypeVariableParameter(specific)) {
      return specific;
    }
    Class<?> declaring = specific.getDeclaringClass();
    Class<?>[] erased = specific.getParameterTypes();
    Method best = specific;
    for (Class<?> candidateType : classes) {
      if (
        candidateType == declaring ||
        !candidateType.isInterface() ||
        !declaring.isAssignableFrom(candidateType) ||
        !candidateType.isAssignableFrom(root)
      ) {
        continue;
      }
      Class<?>[] resolved = resolveParameterTypes(specific, candidateType, erased);
      if (Arrays.equals(resolved, erased)) {
        continue;
      }
      for (Method method : ReflectionUtils.getDeclaredMethods(candidateType)) {
        if (
          !ignored(method) &&
          method.getName().equals(specific.getName()) &&
          Arrays.equals(method.getParameterTypes(), resolved)
        ) {
          best = moreSpecificOwner(best, method);
        }
      }
    }
    return best;
  }

  private static boolean hasTypeVariableParameter(Method method) {
    for (Type type : method.getGenericParameterTypes()) {
      if (containsTypeVariable(type)) {
        return true;
      }
    }
    return false;
  }

  private static boolean containsTypeVariable(Type type) {
    if (type instanceof TypeVariable<?>) {
      return true;
    }
    return type instanceof GenericArrayType array && containsTypeVariable(array.getGenericComponentType());
  }

  /**
   * Resolves each declared parameter type of {@code method} in the type-argument context of
   * {@code contextType}, falling back to the erased type when resolution is indeterminate.
   */
  private static Class<?>[] resolveParameterTypes(Method method, Class<?> contextType, Class<?>[] erased) {
    Class<?>[] resolved = new Class<?>[erased.length];
    for (int i = 0; i < erased.length; i++) {
      resolved[i] = ResolvableType.forMethodParameter(method, i, contextType).resolve(erased[i]);
    }
    return resolved;
  }

  /**
   * Selects the bean lookup class for a scanned method group: the concrete class root when
   * scanning a class, or the most-specific business interface assignable from the method's
   * declaring type when scanning a JDK proxy.
   */
  private static Class<?> selectBeanClass(Set<Class<?>> roots, Method specific) {
    Class<?> declaring = specific.getDeclaringClass();
    Class<?> selected = null;
    for (Class<?> root : roots) {
      if (!root.isInterface()) {
        return root;
      }
      if (declaring.isAssignableFrom(root) && (selected == null || selected.isAssignableFrom(root))) {
        selected = root;
      }
    }
    return selected != null ? selected : declaring;
  }

  /**
   * Returns the method declared on the more specific type when folding signature group owners: a
   * sub-interface dominates its parent, and between otherwise unrelated declarations the covariant
   * (narrower) return type dominates so the plan's {@code specific} does not depend on scan order.
   */
  private static Method moreSpecificOwner(Method current, Method candidate) {
    Class<?> currentOwner = current.getDeclaringClass();
    Class<?> candidateOwner = candidate.getDeclaringClass();
    if (candidateOwner != currentOwner) {
      if (currentOwner.isAssignableFrom(candidateOwner)) {
        return candidate;
      }
      if (candidateOwner.isAssignableFrom(currentOwner)) {
        return current;
      }
    }
    Class<?> currentReturn = current.getReturnType();
    Class<?> candidateReturn = candidate.getReturnType();
    return candidateReturn != currentReturn && currentReturn.isAssignableFrom(candidateReturn) ? candidate : current;
  }

  private static boolean dominates(Method candidate, Method other) {
    Class<?> candidateClass = candidate.getDeclaringClass();
    Class<?> otherClass = other.getDeclaringClass();
    return candidateClass != otherClass && otherClass.isAssignableFrom(candidateClass);
  }

  /**
   * Returns whether two warmed specifications describe one logical loader: the same bean viewed
   * through an interface and its implementation, or one inherited body reached from two views.
   *
   * <p>A bean class here is either a scanned user class or a business interface (a JDK proxy scan
   * yields the interface); CGLIB proxies are stripped before the scan, so a non-interface bean class
   * is always the concrete bean class. Only an interface and its implementation are two views of
   * one bean; a parent and a child concrete class are two beans competing for one loader slot, even
   * though both may inherit the same annotated method, because the loader invokes one of the two
   * instances. The methods are compared in the context of the narrower bean class — see
   * {@link #sameMethod} — because a body inherited from a superclass that implements no view only
   * resolves there.
   */
  private static boolean sameLoader(WarmSpec first, WarmSpec second) {
    Class<?> firstBean = first.beanClass();
    Class<?> secondBean = second.beanClass();
    if (firstBean != secondBean && !firstBean.isInterface() && !secondBean.isInterface()) {
      return false;
    }
    if (!firstBean.isAssignableFrom(secondBean) && !secondBean.isAssignableFrom(firstBean)) {
      return false;
    }
    // The narrower bean class is the type both scans describe, so it is the only context in which
    // an interface view and an inherited body compare as one method.
    Class<?> beanClass = firstBean.isAssignableFrom(secondBean) ? secondBean : firstBean;
    return sameMethod(first.specific(), second.specific(), beanClass);
  }

  /**
   * Returns whether two methods are one logical method as dispatched by {@code targetClass}.
   *
   * <p>Both owners are resolved against {@code targetClass} when it can dispatch them, because an
   * interface view and the superclass body it reaches need not be related by inheritance: only the
   * bean class relates them. Without a common target the declaring-type relation is the only
   * evidence, and unrelated declarations are treated as different methods.
   *
   * @param first       the first method
   * @param second      the second method
   * @param targetClass the class that dispatches both methods, or {@code null} when unknown
   * @return {@code true} if both methods resolve to the same implementation on {@code targetClass}
   */
  static boolean sameMethod(Method first, Method second, @Nullable Class<?> targetClass) {
    if (first.equals(second)) {
      return true;
    }

    Class<?> firstOwner = first.getDeclaringClass();
    Class<?> secondOwner = second.getDeclaringClass();
    if (targetClass != null && firstOwner.isAssignableFrom(targetClass) && secondOwner.isAssignableFrom(targetClass)) {
      // Bridge normalization: a generic sub-interface declares the specialized method and carries the
      // erased one only as a synthetic bridge, so resolving one view can land on the bridge while the
      // other lands on the declaration. Comparing the bridged forms treats them as the one method
      // they are, instead of reporting two loaders for one body.
      return bridged(first, targetClass).equals(bridged(second, targetClass));
    }
    if (firstOwner.isAssignableFrom(secondOwner)) {
      return BridgeMethodResolver.getMostSpecificMethod(first, secondOwner).equals(second);
    }
    if (secondOwner.isAssignableFrom(firstOwner)) {
      return BridgeMethodResolver.getMostSpecificMethod(second, firstOwner).equals(first);
    }
    return false;
  }

  /**
   * Resolves {@code method} against {@code targetClass} and maps a synthetic bridge back to the
   * declaration it forwards to.
   */
  private static Method bridged(Method method, Class<?> targetClass) {
    return BridgeMethodResolver.findBridgedMethod(BridgeMethodResolver.getMostSpecificMethod(method, targetClass));
  }

  /**
   * Performs a breadth-first search across {@code targetType}'s hierarchy to locate the narrowest
   * non-static, non-private method whose erased parameter types accept {@code specific}'s
   * parameters.
   */
  private static @Nullable Method findErasedMethod(Method specific, Class<?> targetType) {
    Class<?>[] parameterTypes = specific.getParameterTypes();
    Deque<Class<?>> pending = new ArrayDeque<>();
    Set<Class<?>> visited = new HashSet<>();
    Method best = null;
    pending.add(targetType);

    while (!pending.isEmpty()) {
      Class<?> type = pending.removeFirst();
      if (!visited.add(type)) {
        continue;
      }
      for (Method candidate : ReflectionUtils.getDeclaredMethods(type)) {
        if (
          candidate.getName().equals(specific.getName()) &&
          candidate.getParameterCount() == parameterTypes.length &&
          !Modifier.isStatic(candidate.getModifiers()) &&
          !Modifier.isPrivate(candidate.getModifiers()) &&
          accepts(candidate.getParameterTypes(), parameterTypes) &&
          (best == null || moreSpecific(candidate, best))
        ) {
          best = candidate;
        }
      }
      Class<?> superclass = type.getSuperclass();
      if (superclass != null && superclass != Object.class) {
        pending.add(superclass);
      }
      Collections.addAll(pending, type.getInterfaces());
    }
    return best;
  }

  /**
   * Returns whether {@code candidate} narrows every parameter of {@code current} and strictly
   * narrows at least one.
   */
  private static boolean moreSpecific(Method candidate, Method current) {
    Class<?>[] candidateTypes = candidate.getParameterTypes();
    Class<?>[] currentTypes = current.getParameterTypes();
    boolean narrower = false;
    for (int i = 0; i < candidateTypes.length; i++) {
      if (candidateTypes[i] == currentTypes[i]) {
        continue;
      }
      if (!currentTypes[i].isAssignableFrom(candidateTypes[i])) {
        return false;
      }
      narrower = true;
    }
    return narrower;
  }

  /**
   * Returns whether every declared parameter type in {@code declared} accepts the corresponding
   * actual type in {@code actual}.
   */
  private static boolean accepts(Class<?>[] declared, Class<?>[] actual) {
    for (int i = 0; i < declared.length; i++) {
      if (!declared[i].isAssignableFrom(actual[i])) {
        return false;
      }
    }
    return true;
  }

  /**
   * Resolves the declared return type against the scanned bean class, so a generic base method
   * inherited without an override is judged by its specialization ({@code Void}, {@code Optional}).
   */
  private static Class<?> resolvedReturnType(Class<?> beanClass, Method method) {
    Class<?> declared = method.getReturnType();
    return declared == Object.class
      ? ResolvableType.forMethodReturnType(method, beanClass).resolve(declared)
      : declared;
  }

  private static boolean returnsValue(Class<?> beanClass, Method method) {
    Class<?> returnType = resolvedReturnType(beanClass, method);
    return returnType != void.class && returnType != Void.class;
  }

  private static boolean returnsOptional(Class<?> beanClass, Method method) {
    return resolvedReturnType(beanClass, method) == Optional.class;
  }

  /**
   * Formats the optional {@code " for <method>"} suffix for diagnostic error messages.
   */
  private static String at(@Nullable Method method) {
    return method == null ? "" : " for " + method;
  }

  /**
   * Immutable plan table for one resolved class along with its authoritative user class.
   *
   * @param userClass the user class that the plans belong to
   * @param plain     whether the receiver class this table is published under is a plain bean, so
   *                  the interceptor can skip proxy classification on a hit
   * @param plans     the immutable map from every method view to its {@link CachePlan}
   */
  record PlanTable(Class<?> userClass, boolean plain, Map<Method, CachePlan> plans) {
    /**
     * Builds a table for one published receiver class.
     *
     * @param receiverClass the class the table is published under
     * @param userClass     the resolved user class
     * @param plans         the plan map
     * @return the immutable table
     */
    static PlanTable of(Class<?> receiverClass, Class<?> userClass, Map<Method, CachePlan> plans) {
      return new PlanTable(userClass, ProxySupport.isPlain(receiverClass), plans);
    }
  }

  /**
   * Cache key for a reflective target method: the plan's method and the target's runtime class.
   *
   * @param method     the plan's most-specific method
   * @param targetType the runtime class of the invocation target
   */
  private record MethodTargetKey(Method method, Class<?> targetType) {}

  /**
   * A reflective target method with the signature its argument packing needs, resolved once per
   * {@code (plan method, target class)}.
   *
   * <p>A background refresh runs once per elapsed window for every warmed key, so it must not pay a
   * {@code getParameterTypes()} clone and a varargs check per call. {@code mayNeedAdapt} is {@code
   * false} only when the signature can neither be varargs nor declare an array parameter; an
   * argument array of the right length is then already the packed shape and is invoked as-is.
   *
   * @param method          the accessible method to invoke
   * @param parameterTypes  the declared parameter types
   * @param varArgs         whether the method is varargs
   * @param mayNeedAdapt    whether packing can change the argument array
   */
  record InvocableMethod(Method method, Class<?>[] parameterTypes, boolean varArgs, boolean mayNeedAdapt) {
    /**
     * Resolves the signature facts of one target method.
     *
     * @param method the accessible method
     * @return the resolved form
     */
    static InvocableMethod of(Method method) {
      boolean varArgs = method.isVarArgs();
      Class<?>[] types = method.getParameterTypes();
      boolean adapt = varArgs;
      if (!adapt) {
        for (Class<?> type : types) {
          if (type.isArray()) {
            adapt = true;
            break;
          }
        }
      }
      return new InvocableMethod(method, types, varArgs, adapt);
    }

    /**
     * Packs an argument array into the shape {@link Method#invoke} requires.
     *
     * @param args the reported invocation arguments
     * @return {@code args} itself when already packed, otherwise a packed copy
     */
    Object[] packArgs(Object[] args) {
      return !mayNeedAdapt && args.length == parameterTypes.length
        ? args
        : ParameterBindings.pack(parameterTypes, varArgs, args);
    }
  }

  /**
   * Grouped method views produced by one class scan and the canonical owner of each signature.
   *
   * @param specificBySignature map from erased signature to most-specific owner method
   * @param viewsBySignature    map from erased signature to all discovered method views
   */
  private record ViewGroups(
    Map<MethodSignature, Method> specificBySignature,
    Map<MethodSignature, Set<Method>> viewsBySignature
  ) {}

  /**
   * Output of plan construction for one scan: resolved method plans, collected warm specs, the
   * namespace contracts waiting to be published, and the read methods that PLAIN-namespace
   * self-warming validation needs.
   *
   * @param resolved  map from every view of each cached group to its {@link CachePlan}
   * @param warmed    list of {@link WarmSpec} entries declared by self-warming read plans
   * @param contracts list of namespace contracts declared by read plans
   * @param reads     list of read declarations collected by this scan
   */
  private record BuiltPlans(
    Map<Method, CachePlan> resolved,
    List<WarmSpec> warmed,
    List<PendingContract> contracts,
    List<ReadDeclaration> reads
  ) {}

  /**
   * One {@code @ZetaCached} method seen by a scan, reduced to the facts the PLAIN-namespace
   * ambiguity check needs.
   *
   * @param prefix    the physical namespace prefix
   * @param specific  the plan's most-specific method
   * @param beanClass the bean class that dispatches {@code specific}, the only context in which an
   *                  inherited body and its interface view compare as one method
   * @param warm      whether the method binds itself as the namespace loader
   * @param plain     whether the namespace uses the PLAIN format
   */
  private record ReadDeclaration(String prefix, Method specific, Class<?> beanClass, boolean warm, boolean plain) {}

  /**
   * A namespace contract resolved during one scan, published only after every method in that scan
   * has validated.
   *
   * @param prefix   the physical namespace prefix
   * @param hard     the resolved hard TTL
   * @param soft     the resolved soft TTL
   * @param prewarm  the effective prewarm trigger, or {@code null}
   * @param keepWarm the effective keep-warm trigger, or {@code null}
   */
  private record PendingContract(
    String prefix,
    CachePlan.Ttl hard,
    CachePlan.Ttl soft,
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm
  ) {}

  /**
   * Erased method signature used to fold sibling interface and class declarations into one group.
   *
   * @param name           the method name
   * @param parameterTypes the erased parameter types
   */
  private record MethodSignature(String name, List<Class<?>> parameterTypes) {
    /**
     * Creates a signature key from the given {@link Method}.
     *
     * @param method the method whose erased signature is captured
     */
    MethodSignature(Method method) {
      this(method.getName(), List.of(method.getParameterTypes()));
    }
  }

  /**
   * A resolved cache verb declaration: the method view that declares it and its annotation
   * payload — one {@link ZetaCached}, one {@link ZetaPut}, or the deduplicated repeatable
   * {@link ZetaInvalidate} list.
   */
  private record Verb(Method view, Object declaration) {
    /** The human-readable annotation role used in diagnostics. */
    String role() {
      if (declaration instanceof ZetaCached) {
        return ZETA_CACHED;
      }
      return declaration instanceof ZetaPut ? ZETA_PUT : ZETA_INVALIDATE;
    }

    /** Whether another verb carries the same role and equal declaration attributes. */
    boolean sameDeclaration(Verb other) {
      return role().equals(other.role()) && declaration.equals(other.declaration());
    }
  }

  /**
   * Resolved cache namespace name and its configured key encoding.
   *
   * @param cache    the validated logical namespace name
   * @param encoding the namespace's {@link KeyEncoding}
   */
  private record NamespaceRef(String cache, KeyEncoding encoding) {}

  /**
   * Pair of resolved hard and soft TTLs for a single read or write verb.
   *
   * @param hard the hard TTL specification
   * @param soft the soft TTL specification
   */
  private record TtlPair(CachePlan.Ttl hard, CachePlan.Ttl soft) {
    /**
     * Returns whether both TTLs are folded constants, so a policy can hold their values instead of
     * re-evaluating them.
     *
     * @return {@code true} if neither TTL is a dynamic expression
     */
    boolean bothConstant() {
      return hard.isConstant() && soft.isConstant();
    }

    /**
     * Returns whether both TTLs evaluate without a per-invocation context, so a read policy can
     * prebuild its lazy suppliers rather than allocating a context-bound supplier per miss.
     *
     * @return {@code true} if neither TTL reads invocation state
     */
    boolean bothContextFree() {
      return !hard.needsContext() && !soft.needsContext();
    }

    /**
     * Builds the precomputed {@link GetPolicy} for context-free read TTLs. The suppliers stay lazy:
     * a dynamic expression is re-evaluated on each miss that actually creates an entry.
     *
     * @return the prebuilt read policy
     */
    GetPolicy readPolicy() {
      return CachePlan.readPolicy(
        Objects.requireNonNull(hard.staticSupplier(), "a static hard TTL has a supplier"),
        Objects.requireNonNull(soft.staticSupplier(), "a static soft TTL has a supplier"),
        soft.isDisabled()
      );
    }

    /**
     * Builds the precomputed {@link PutPolicy} for constant write TTLs. A dynamic expression is
     * never folded here: its value must be read per write, so {@code CachePlan.Write.policy}
     * evaluates it against the post-body context instead.
     *
     * @param sync whether the write synchronizes across peers
     * @return the prebuilt write policy
     */
    PutPolicy writePolicy(boolean sync) {
      return PutPolicy.create(hard.evaluate(null), soft.evaluate(null), sync);
    }
  }

  /**
   * Structural target shape of one {@link ZetaInvalidate} declaration.
   */
  private enum TargetShape {
    ALL,
    EACH_KEY,
    SINGLE;

    /**
     * Validates mutual-exclusion rules among {@code allEntries}, {@code eachKey}, and {@code key}
     * and classifies the invalidation target shape.
     *
     * @param invalidate the invalidation annotation
     * @param method     the annotated method for error diagnostics
     * @return the classified {@link TargetShape}
     * @throws IllegalStateException if the attribute combination is contradictory
     */
    static TargetShape classify(ZetaInvalidate invalidate, Method method) {
      if (invalidate.allEntries() && invalidate.eachKey()) {
        throw new IllegalStateException(
          ZETA_INVALIDATE + " on " + method + " cannot combine allEntries = true with eachKey = true"
        );
      }
      if (invalidate.allEntries() && !invalidate.key().isBlank()) {
        throw new IllegalStateException(
          ZETA_INVALIDATE +
            " on " +
            method +
            " cannot combine allEntries = true with key = \"" +
            invalidate.key() +
            "\""
        );
      }
      if (invalidate.eachKey() && invalidate.key().isBlank()) {
        throw new IllegalStateException(
          ZETA_INVALIDATE + " on " + method + " requires an explicit key when eachKey = true"
        );
      }
      if (invalidate.allEntries()) {
        return ALL;
      }
      return invalidate.eachKey() ? EACH_KEY : SINGLE;
    }
  }

  /**
   * Per-method resolution context holding the scanned bean class, most-specific method, and
   * parameter slot table.
   */
  private final class MethodResolution {

    private final Method specific;
    private final Class<?> beanClass;
    private final ParameterBindings bindings;

    private MethodResolution(Method specific, Class<?> beanClass, ParameterBindings bindings) {
      this.specific = specific;
      this.beanClass = beanClass;
      this.bindings = bindings;
    }

    /**
     * Rejects {@code void}/{@code Void} methods for cache verbs that must produce a value.
     */
    private void requireValueReturn(String annotation) {
      if (!returnsValue(beanClass, specific)) {
        throw new IllegalStateException(
          annotation +
            " needs a value to cache, but " +
            specific +
            " returns " +
            resolvedReturnType(beanClass, specific)
        );
      }
    }

    /**
     * Resolves a {@link ZetaCached} annotation into a {@link CachePlan.Read}, collecting any
     * {@link WarmSpec} and deferring the namespace contract to the enclosing scan.
     */
    private CachePlan.Read readPlan(
      ZetaCached read,
      List<WarmSpec> warmed,
      List<ReadDeclaration> reads,
      List<PendingContract> contracts
    ) {
      requireValueReturn(ZETA_CACHED);

      NamespaceRef ns = namespace(read.cache());
      TtlPair ttls = ttls(read.hardTtl(), read.softTtl(), false);
      CachePlan.Read plan = CachePlan.Read.of(
        specific,
        bindings,
        key(ns, read.key(), false),
        compiled(read.condition(), "condition", false),
        compiled(read.unless(), "unless", true),
        ttls.hard(),
        ttls.soft(),
        ttls.bothContextFree() ? ttls.readPolicy() : null,
        returnsOptional(beanClass, specific)
      );

      if (read.selfWarmLoader()) {
        warmed.add(WarmSpec.of(beanClass, plan, ns.encoding()));
      }
      String prefix = ns.encoding().physicalPrefix();
      reads.add(
        new ReadDeclaration(prefix, specific, beanClass, read.selfWarmLoader(), ns.encoding().format() == KeyFormat.PLAIN)
      );

      contracts.add(
        new PendingContract(
          prefix,
          ttls.hard(),
          ttls.soft(),
          read.prewarm().toTrigger(),
          read.keepWarm().toTrigger()
        )
      );
      return plan;
    }

    /**
     * Resolves a {@link ZetaPut} annotation into a {@link CachePlan.Write}.
     *
     * <p>A write declares no namespace contract: its TTLs describe entries it writes through the
     * read path, not the baseline a cold prewarm creates. Submitting them would let an unrelated
     * write's TTL mark a read namespace dynamic and refuse its prewarm.
     */
    private CachePlan.Write writePlan(ZetaPut write) {
      requireValueReturn(ZETA_PUT);

      NamespaceRef ns = namespace(write.cache());
      TtlPair ttls = ttls(write.hardTtl(), write.softTtl(), true);

      return CachePlan.Write.of(
        specific,
        ns.cache(),
        bindings,
        key(ns, write.key(), true),
        compiled(write.condition(), "condition", false),
        compiled(write.unless(), "unless", true),
        ttls.hard(),
        ttls.soft(),
        write.sync(),
        ttls.bothConstant() ? ttls.writePolicy(write.sync()) : null,
        returnsOptional(beanClass, specific)
      );
    }

    private CachePlan.Invalidate.Operation invalidateOperation(ZetaInvalidate invalidate) {
      TargetShape shape = TargetShape.classify(invalidate, specific);
      NamespaceRef ns = namespace(invalidate.cache());
      boolean resultAllowed = !invalidate.beforeInvocation() && returnsValue(beanClass, specific);
      InvalidatePolicy policy = new InvalidatePolicy(invalidate.scope(), invalidate.beforeInvocation());
      CompiledExpression condition = compiled(invalidate.condition(), "condition", resultAllowed);
      return switch (shape) {
        case ALL -> CachePlan.Invalidate.Operation.all(ns.cache(), policy, condition);
        case EACH_KEY -> eachKeyOperation(ns, resultAllowed, policy, invalidate, condition);
        case SINGLE -> singleOperation(ns, resultAllowed, policy, invalidate, condition);
      };
    }

    /**
     * Builds an {@code eachKey} invalidation operation that expands an array or iterable into
     * individual physical keys.
     */
    private CachePlan.Invalidate.Operation eachKeyOperation(
      NamespaceRef ns,
      boolean resultAllowed,
      InvalidatePolicy policy,
      ZetaInvalidate invalidate,
      CompiledExpression condition
    ) {
      CompiledExpression expression = compiled(invalidate.key(), "cache key", resultAllowed);
      int slot = expression.directArgumentSlot(specific, bindings, true);
      return CachePlan.Invalidate.Operation.eachKey(ns.cache(), ns.encoding(), expression, slot, policy, condition);
    }

    private CachePlan.Invalidate.Operation singleOperation(
      NamespaceRef ns,
      boolean resultAllowed,
      InvalidatePolicy policy,
      ZetaInvalidate invalidate,
      CompiledExpression condition
    ) {
      return CachePlan.Invalidate.Operation.single(
        ns.cache(),
        key(ns, invalidate.key(), resultAllowed),
        policy,
        condition
      );
    }

    /**
     * Resolves the cache namespace name and its configured key encoding.
     */
    private NamespaceRef namespace(@Nullable String rawCache) {
      String cache = cacheName(rawCache);
      return new NamespaceRef(cache, encoding(cache));
    }

    private CachePlan.Key key(NamespaceRef ns, @Nullable String raw, boolean resultAllowed) {
      return CachePlan.Key.of(ns.encoding(), specific, compiled(raw, "cache key", resultAllowed), bindings);
    }

    private CompiledExpression compiled(@Nullable String raw, String role, boolean resultAllowed) {
      return CompiledExpression.of(
        raw,
        parser,
        expressionSupport.emptyContext(),
        role,
        specific,
        bindings,
        resultAllowed
      );
    }

    /**
     * Resolves and classifies both hard and soft TTL attributes declared on the method.
     */
    private TtlPair ttls(@Nullable String rawHard, @Nullable String rawSoft, boolean resultAllowed) {
      return new TtlPair(ttl("hardTtl", rawHard, resultAllowed, false), ttl("softTtl", rawSoft, resultAllowed, true));
    }

    private CachePlan.Ttl ttl(String role, @Nullable String raw, boolean resultAllowed, boolean disableAllowed) {
      if (raw != null && raw.contains("${")) {
        // A resolved placeholder is data: the attribute author wrote a property key, not SpEL, so
        // the value must already be an integer literal and is never compiled as expression source.
        return CachePlan.Ttl.ofLiteral(role, resolvePlaceholders(role, raw, specific), specific, disableAllowed);
      }
      return CachePlan.Ttl.of(
        role,
        raw,
        parser,
        expressionSupport.emptyContext(),
        specific,
        bindings,
        resultAllowed,
        disableAllowed
      );
    }

    /**
     * Resolves and validates the logical cache name declared on the method.
     */
    private String cacheName(@Nullable String raw) {
      String cache = resolvePlaceholders("cache name", raw, specific);
      if (cache == null || cache.isBlank()) {
        throw new IllegalStateException("cache name must not be blank: set cache on " + specific);
      }
      NamespaceKeys.validateName(cache);
      return cache;
    }

    /**
     * Returns the namespace's configured encoder.
     */
    private KeyEncoding encoding(String cache) {
      return keys().encodingOf(cache);
    }
  }
}
