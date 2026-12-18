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

import io.github.hyshmily.zeta.annotation.support.*;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.PutPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.StalePolicy;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.util.Internal;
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
 * <p>Resolution serves as the fail-fast boundary: a missing or blank key expression, a {@code
 * void}/{@code Void} return type, conflicting verbs, an invalidate declaration that does not name
 * exactly one of {@code key}, {@code keys}, or {@code prefix}, an unparsable SpEL expression, an
 * unknown variable, or a pre-body
 * {@code #result} reference fails bean creation rather than waiting for the first request.
 * Annotation lookup reads each method's or type's own {@code DIRECT} declarations through Spring's
 * {@link MergedAnnotations}, so composed annotations and {@code @AliasFor} overrides resolve
 * uniformly while the explicit hierarchy walk decides which type contributes which attribute.
 *
 * <p>The first query against a class resolves every candidate method once; subsequent lookups are
 * served from an immutable per-class table.
 *
 * <p><b>Warming policy lives outside the plan.</b> A plan describes foreground caching, and a
 * {@link ZetaCached#warmPattern()} declaration records the method as a self-warming loader for
 * {@link AnnotatedWarmLoader}. Prewarm triggers, renewal and static pattern TTLs belong to
 * {@code ZetaWarmConfigurer} and the YAML overrides, because a SpEL key such as {@code "'u:' + #id"}
 * has no pattern the annotation layer can infer on its own.
 *
 * <p><b>Two-phase initialization.</b> This resolver is constructed while the auto-proxy advisor is
 * built, before {@code BeanPostProcessor} registration completes, so it takes nothing but the bean
 * factory: no registry and no engine is instantiated ahead of post-processing.
 */
@Internal
public final class PlanResolver {

  private static final String ZETA_CACHED = "@ZetaCached";
  private static final String ZETA_PUT = "@ZetaPut";
  private static final String ZETA_INVALIDATE = "@ZetaInvalidate";

  private static final RepeatableContainers REPEATABLE_INVALIDATES = RepeatableContainers.of(
    ZetaInvalidate.class,
    ZetaInvalidates.class
  );

  /**
   * SpEL parser in {@link SpelCompilerMode#MIXED} mode, bound to the bean factory's class loader
   * (or the default class loader when none is configured).
   */
  private final SpelExpressionParser parser;

  /** Embedded-value resolution for {@code ${...}} in TTL attributes and {@code warmPattern}. */
  private final @Nullable ConfigurableBeanFactory beanFactory;

  /** Reflection caches shared across evaluation phases and scoped to this resolver's lifecycle. */
  private final ZetaEvaluationContext.ExpressionSupport expressionSupport;

  /**
   * Single-flight locks, one per receiver class currently being scanned. An entry exists only while
   * a scan runs, so the map never retains a scanned class beyond the work it guards.
   */
  private final Map<Class<?>, Object> scanLocks = new ConcurrentHashMap<>();

  /**
   * Self-warming read declarations keyed by pattern, collected while beans are proxied and bound by
   * {@code AnnotatedWarmLoader} once every singleton exists. A {@link ConcurrentHashMap} because two
   * beans may be proxied concurrently; keying by the pattern is what makes "one loader per pattern"
   * a data-structure fact rather than a rule someone has to remember.
   */
  private final Map<String, WarmSpec> warmSpecs = new ConcurrentHashMap<>();

  /**
   * Per-target-class plan tables. Scoped to this resolver rather than a static {@link ClassValue}
   * so cached plans and compiled SpEL do not pin application class loaders across restarts.
   */
  private final Map<Class<?>, PlanTable> classPlans = new ConcurrentHashMap<>();

  private final ParameterNameDiscoverer parameterNameDiscoverer = new DefaultParameterNameDiscoverer();

  /**
   * Reflective target methods keyed by {@code (plan method, target class)}. A proxy or repository
   * hit asks the same question on every call, and the answer — including the packed signature — is a
   * pure function of that pair.
   */
  private final Map<MethodTargetKey, Optional<InvocableMethod>> invocableMethods = new ConcurrentHashMap<>();

  /**
   * Creates a resolver over the bean factory that backs {@code ${...}} placeholders.
   *
   * @param beanFactory the bean factory backing {@code ${...}} placeholders when it is a
   *                    {@link ConfigurableBeanFactory}; may be {@code null} to disable them
   * @throws IllegalStateException if no class loader is available for SpEL
   */
  public PlanResolver(@Nullable BeanFactory beanFactory) {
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
   * Every self-warming read declaration collected so far, one per pattern.
   *
   * @return the validated warm specifications
   */
  List<WarmSpec> warmSpecs() {
    return List.copyOf(warmSpecs.values());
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
   * graph and both compile every expression — duplicated startup work, and a second scan racing the
   * first one's publication.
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
          // race the first scan's publication.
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
   * {@code UserRepository} next to the {@code Repository} marker it extends, and counting both
   * would leave the proxy with no single view.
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
   * signature group and recording any validated {@code warmPattern} specifications atomically once
   * the whole scan succeeds.
   */
  private Map<Method, CachePlan> scanRoots(Set<Class<?>> roots) {
    Set<Class<?>> classes = collectScanClasses(roots);
    if (!hasCacheVerb(classes)) {
      // Most beans carry no cache annotation; skip bridge resolution, generic signature building
      // and method grouping for them entirely.
      return Map.of();
    }
    ViewGroups groups = groupViewsBySignature(classes, roots);
    return buildPlansForGroups(roots, groups);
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
  private Map<Method, CachePlan> buildPlansForGroups(Set<Class<?>> roots, ViewGroups groups) {
    Map<Method, CachePlan> resolved = new HashMap<>();
    List<WarmSpec> collectedWarm = new ArrayList<>();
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
      CachePlan plan = buildPlan(verb, specific, views, beanClass, collectedWarm);
      resolved.put(specific, plan);
      for (Method view : views) {
        resolved.put(view, plan);
      }
    }
    publishWarmSpecs(collectedWarm);
    return Map.copyOf(resolved);
  }

  /**
   * Publishes every validated warm specification of one scanned class atomically, upgrading an
   * abstract/interface view when its concrete implementation is scanned and rolling back every
   * change if a later pattern collides with another declaration.
   */
  private void publishWarmSpecs(List<WarmSpec> collected) {
    if (collected.isEmpty()) {
      return;
    }
    List<WarmRollback> rollback = new ArrayList<>(collected.size());
    try {
      for (WarmSpec candidate : collected) {
        String key = candidate.pattern().raw();
        warmSpecs.compute(key, (ignored, existing) -> {
          if (existing == null) {
            rollback.add(new WarmRollback(key, null, candidate));
            return candidate;
          }
          if (!sameWarmDeclaration(existing, candidate)) {
            throw new IllegalStateException(
              "@ZetaCached(warmPattern = \"" +
                key +
                "\") is declared by both " +
                existing.plan().specific() +
                " and " +
                candidate.plan().specific() +
                "; keep one loader per pattern"
            );
          }
          if (
            existing.beanClass() != candidate.beanClass() &&
            existing.beanClass().isAssignableFrom(candidate.beanClass())
          ) {
            rollback.add(new WarmRollback(key, existing, candidate));
            return candidate;
          }
          return existing;
        });
      }
    } catch (RuntimeException failure) {
      for (int i = rollback.size() - 1; i >= 0; i--) {
        WarmRollback entry = rollback.get(i);
        WarmSpec previous = entry.previous();
        if (previous == null) {
          warmSpecs.remove(entry.key(), entry.applied());
        } else {
          warmSpecs.replace(entry.key(), entry.applied(), previous);
        }
      }
      throw failure;
    }
  }

  /**
   * Whether two warm specifications describe the same logical method on one bean (for example, an
   * interface or abstract supertype view and its implementing bean class scanned separately). Two
   * distinct concrete classes — including a concrete parent and its concrete subclass — answer
   * {@code false} so two beans cannot silently claim one pattern regardless of scan order.
   */
  private static boolean sameWarmDeclaration(WarmSpec first, WarmSpec second) {
    Class<?> firstBean = first.beanClass();
    Class<?> secondBean = second.beanClass();
    if (firstBean == secondBean) {
      return first.plan().specific().equals(second.plan().specific());
    }
    boolean bothConcrete =
      !Modifier.isAbstract(firstBean.getModifiers()) && !Modifier.isAbstract(secondBean.getModifiers());
    if (bothConcrete) {
      return false;
    }
    if (firstBean.isAssignableFrom(secondBean)) {
      return sameMethod(first.plan().specific(), second.plan().specific(), secondBean);
    }
    if (secondBean.isAssignableFrom(firstBean)) {
      return sameMethod(first.plan().specific(), second.plan().specific(), firstBean);
    }
    return false;
  }

  private CachePlan buildPlan(
    Verb verb,
    Method specific,
    Set<Method> views,
    Class<?> beanClass,
    List<WarmSpec> collectedWarm
  ) {
    String[] parameterNames = parameterNames(verb.view(), specific, views);
    ParameterBindings bindings = ParameterBindings.of(beanClass, specific, parameterNames);
    MethodResolution resolution = new MethodResolution(specific, beanClass, bindings);

    ZetaCached read = verb.read();
    if (read != null) {
      return resolution.readPlan(read, collectedWarm);
    }
    ZetaPut write = verb.write();
    if (write != null) {
      return resolution.writePlan(write, verb.invalidates());
    }
    return CachePlan.Invalidate.of(
      specific,
      bindings,
      resolution.invalidateOperations(verb.invalidates()),
      returnsOptional(beanClass, specific)
    );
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

    // One verb family per logical method. A read cannot be combined with a write or a removal, and
    // a write cannot be combined with a removal-only view — but a write may carry removals, so
    // "@ZetaPut + @ZetaInvalidate" is one family, not two.
    Verb.Kind kind = declarations.get(0).kind();
    for (Verb verb : declarations) {
      if (verb.kind() != kind) {
        throw new IllegalStateException(
          ZETA_CACHED +
            " and " +
            ZETA_PUT +
            " / " +
            ZETA_INVALIDATE +
            " are mutually exclusive, and a " +
            ZETA_PUT +
            " view cannot be combined with a removal-only view, but " +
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
            winner.describe() +
            " vs " +
            candidate.describe() +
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
    ZetaPut put = null;
    ZetaCached cached = null;
    List<ZetaInvalidate> invalidates = null;
    MergedAnnotations annotations = directAnnotations(method);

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

    List<ZetaInvalidate> removals = invalidates == null ? List.of() : List.copyOf(new LinkedHashSet<>(invalidates));
    if (cached == null && put == null && removals.isEmpty()) {
      return null;
    }
    if (cached != null && (put != null || !removals.isEmpty())) {
      // A read produces and stores a value; a write stores a value; a removal deletes one. Storing
      // and removing under one key expression is not one action, so the read verb stays exclusive.
      throw new IllegalStateException(
        ZETA_CACHED +
          " and " +
          ZETA_PUT +
          " / " +
          ZETA_INVALIDATE +
          " are mutually exclusive on " +
          method +
          "; declare the read and the write/removal on separate methods"
      );
    }
    return new Verb(method, cached, put, removals);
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
      if (view.isBridge() || view.equals(specific) || view.equals(annotated)) {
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
   * Resolves {@code ${...}} placeholders in an annotation attribute and fails fast if resolution
   * errors or leaves any unresolved placeholder token behind.
   */
  private @Nullable String resolvePlaceholders(String role, String raw, Method method) {
    if (!raw.contains("${")) {
      return raw;
    }
    String resolved = raw;
    if (beanFactory != null) {
      try {
        resolved = beanFactory.resolveEmbeddedValue(raw);
      } catch (RuntimeException e) {
        throw new IllegalStateException(role + " placeholder '" + raw + "' could not be resolved for " + method, e);
      }
    }
    if (resolved != null && resolved.contains("${")) {
      throw new IllegalStateException(
        role +
          " placeholder was not resolved ('" +
          resolved +
          "') for " +
          method +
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
   * Resolves a potentially generic parameter type in the context of {@code contextType}, falling
   * back to the erased declared type when resolution is indeterminate.
   */
  static Class<?> resolveParameterType(Method method, int index, Class<?> contextType, Class<?> declaredType) {
    return ResolvableType.forMethodParameter(method, index, contextType).resolve(declaredType);
  }

  /**
   * Resolves each declared parameter type of {@code method} in the type-argument context of
   * {@code contextType}, falling back to the erased type when resolution is indeterminate.
   */
  static Class<?>[] resolveParameterTypes(Method method, Class<?> contextType, Class<?>[] erased) {
    Class<?>[] resolved = new Class<?>[erased.length];
    for (int i = 0; i < erased.length; i++) {
      resolved[i] = resolveParameterType(method, i, contextType, erased[i]);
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
      if (bridged(first, targetClass).equals(bridged(second, targetClass))) {
        return true;
      }
    }
    if (firstOwner.isAssignableFrom(secondOwner)) {
      return sameSpecializedMethod(first, second, secondOwner);
    }
    if (secondOwner.isAssignableFrom(firstOwner)) {
      return sameSpecializedMethod(second, first, firstOwner);
    }
    return false;
  }

  private static boolean sameSpecializedMethod(Method base, Method sub, Class<?> subOwner) {
    if (BridgeMethodResolver.getMostSpecificMethod(base, subOwner).equals(sub)) {
      return true;
    }
    return (
      subOwner.isInterface() &&
      base.getName().equals(sub.getName()) &&
      base.getParameterCount() == sub.getParameterCount() &&
      hasTypeVariableParameter(base) &&
      Arrays.equals(resolveParameterTypes(base, subOwner, base.getParameterTypes()), sub.getParameterTypes())
    );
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
  static final class InvocableMethod {

    private final Method method;
    private final Class<?>[] parameterTypes;
    private final boolean varArgs;
    private final boolean mayNeedAdapt;

    private InvocableMethod(Method method, Class<?>[] parameterTypes, boolean varArgs, boolean mayNeedAdapt) {
      this.method = method;
      this.parameterTypes = parameterTypes;
      this.varArgs = varArgs;
      this.mayNeedAdapt = mayNeedAdapt;
    }

    Method method() {
      return method;
    }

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
   * One validated self-warming read: the pattern it loads for, the argument type a key reproduces,
   * and the plan whose method performs the load.
   *
   * @param beanClass    the class the plan table was scanned for, used to locate the unique bean
   * @param pattern      the pattern this method loads for
   * @param argumentType the single argument type a key reproduces, or {@code null} for an exact key
   * @param plan         the resolved read plan
   */
  record WarmSpec(Class<?> beanClass, KeyPattern pattern, @Nullable Class<?> argumentType, CachePlan.Read plan) {}

  /** Undo record for {@link #publishWarmSpecs(List)} when a later declaration collides. */
  private record WarmRollback(String key, @Nullable WarmSpec previous, WarmSpec applied) {}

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
   * payload — at most one {@link ZetaCached}, at most one {@link ZetaPut}, and the deduplicated
   * repeatable {@link ZetaInvalidate} list, which a {@code @ZetaPut} may carry.
   *
   * @param view        the method view that declares the verb
   * @param read        the read declaration, or {@code null}
   * @param write       the write declaration, or {@code null}
   * @param invalidates the removals declared on this view; empty when none, and never non-empty
   *                    beside a {@code read}
   */
  private record Verb(
    Method view,
    @Nullable ZetaCached read,
    @Nullable ZetaPut write,
    List<ZetaInvalidate> invalidates
  ) {
    /** The verb family a view declares. Two views of one method must agree on it. */
    enum Kind {
      /** {@code @ZetaCached}: produce and store a value. */
      READ,
      /** {@code @ZetaPut}, with or without removals: store a value, then drop what depends on it. */
      WRITE,
      /** {@code @ZetaInvalidate} alone: drop entries, store nothing. */
      REMOVE,
    }

    Verb {
      invalidates = List.copyOf(invalidates);
    }

    Kind kind() {
      if (read != null) {
        return Kind.READ;
      }
      return write != null ? Kind.WRITE : Kind.REMOVE;
    }

    /** The human-readable annotation role used in diagnostics. */
    String role() {
      return switch (kind()) {
        case READ -> ZETA_CACHED;
        case WRITE -> invalidates.isEmpty() ? ZETA_PUT : ZETA_PUT + " + " + ZETA_INVALIDATE;
        case REMOVE -> ZETA_INVALIDATE;
      };
    }

    /**
     * The declared annotations of this view, for a conflict message.
     *
     * @return the declaration payloads, in a stable order
     */
    String describe() {
      if (read != null) {
        return read.toString();
      }
      if (write != null) {
        return invalidates.isEmpty() ? write.toString() : write + " + " + invalidates;
      }
      return invalidates.toString();
    }

    /** Whether another verb carries the same family and equal declaration attributes. */
    boolean sameDeclaration(Verb other) {
      return (
        kind() == other.kind() &&
        Objects.equals(read, other.read) &&
        Objects.equals(write, other.write) &&
        // Declaration order is part of the declaration: two views that list the same removals in a
        // different order are reported as a conflict, because the order the removals run in is a
        // decision the author made once and a second view cannot silently re-make it.
        invalidates.equals(other.invalidates)
      );
    }
  }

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
     * Returns whether both TTLs are static with respect to the invocation: a literal, keyword,
     * placeholder, constant expression, or a context-free expression that can be evaluated once at
     * startup. A read declaration must be static; an invocation-dependent expression belongs to
     * {@code @ZetaPut}.
     *
     * @return {@code true} if neither TTL reads invocation state or a Spring bean
     */
    boolean bothStatic() {
      return !hard.dependsOnInvocation() && !soft.dependsOnInvocation();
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
      return new PutPolicy(hard.evaluate(null), soft.evaluate(null), sync);
    }
  }

  /**
   * Structural target shape of one {@link ZetaInvalidate} declaration.
   */
  private enum TargetShape {
    KEY,
    KEYS,
    PREFIX;

    /**
     * Validates the mutual-exclusion rules among {@code key}, {@code keys} and {@code prefix},
     * and classifies the target shape.
     *
     * <p>A declaration must name exactly one target. "Remove nothing" is never what an author
     * meant, and letting it pass would leave a permanently stale entry behind a declaration that
     * looks correct; naming multiple targets combines independent operations under one condition,
     * which the plan cannot order or report.
     *
     * @param invalidate the invalidation annotation
     * @param method     the annotated method for error diagnostics
     * @return the classified {@link TargetShape}
     * @throws IllegalStateException when zero or more than one target is non-blank
     */
    static TargetShape classify(ZetaInvalidate invalidate, Method method) {
      boolean hasKey = !invalidate.key().isBlank();
      boolean hasKeys = !invalidate.keys().isBlank();
      boolean hasPrefix = !invalidate.prefix().isBlank();
      int count = (hasKey ? 1 : 0) + (hasKeys ? 1 : 0) + (hasPrefix ? 1 : 0);
      if (count == 0) {
        throw new IllegalStateException(
          ZETA_INVALIDATE + " on " + method + " declares none of key, keys, or prefix; declare exactly one target"
        );
      }
      if (count > 1) {
        throw new IllegalStateException(
          ZETA_INVALIDATE +
            " on " +
            method +
            " declares multiple targets (key = \"" +
            invalidate.key() +
            "\", keys = \"" +
            invalidate.keys() +
            "\", prefix = \"" +
            invalidate.prefix() +
            "\"); key, keys, and prefix are mutually exclusive"
        );
      }
      if (hasPrefix) {
        return PREFIX;
      }
      return hasKeys ? KEYS : KEY;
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
     * Rejects {@code void}/{@code Void} methods for cache verbs that must produce a value and
     * returns whether the resolved return type is {@link Optional}.
     */
    private boolean requireValueReturn(String annotation) {
      Class<?> returnType = resolvedReturnType(beanClass, specific);
      if (returnType == void.class || returnType == Void.class) {
        throw new IllegalStateException(
          annotation + " needs a value to cache, but " + specific + " returns " + returnType
        );
      }
      return returnType == Optional.class;
    }

    /**
     * Resolves a {@link ZetaCached} annotation into a {@link CachePlan.Read}.
     */
    private CachePlan.Read readPlan(ZetaCached read, List<WarmSpec> collectedWarm) {
      boolean optional = requireValueReturn(ZETA_CACHED);

      String rawWarmPattern = read.warmPattern();
      String warmPattern = null;
      if (!rawWarmPattern.isBlank()) {
        warmPattern = resolvePlaceholders("warmPattern", rawWarmPattern, specific);
        if (warmPattern == null || warmPattern.isBlank()) {
          throw new IllegalStateException(
            "@ZetaCached on " + specific + " resolves warmPattern to blank; the placeholder must name a pattern"
          );
        }
      }
      TtlPair ttls = ttls(read.hardTtl(), read.softTtl(), false);
      if (!ttls.bothStatic()) {
        throw new IllegalStateException(
          "@ZetaCached on " +
            specific +
            " declares a hardTtl/softTtl expression that depends on invocation state; a read-entry lifetime must be static (a literal, duration, placeholder, or context-free expression) — write the entry through @ZetaPut for a per-invocation TTL"
        );
      }
      long hardTtlMs;
      long softTtlMs;
      try {
        hardTtlMs = ttls.hard().evaluate(null);
        softTtlMs = ttls.soft().evaluate(null);
      } catch (RuntimeException failure) {
        throw new IllegalStateException(
          "@ZetaCached on " + specific + " has a hardTtl/softTtl expression that cannot be evaluated at startup",
          failure
        );
      }
      CachePlan.Read plan = CachePlan.Read.of(
        specific,
        bindings,
        key(read.key(), false),
        compiled(read.condition(), "condition", false, true),
        compiled(read.unless(), "unless", true, true),
        TtlDeclaration.ofDeclared(hardTtlMs, softTtlMs),
        read.stalePolicy(),
        read.report(),
        optional
      );
      if (warmPattern != null) {
        collectedWarm.add(validateWarmLoader(plan, warmPattern));
      }
      return plan;
    }

    /**
     * Validates one self-warming declaration and returns its {@link WarmSpec} for class-level
     * atomic publication.
     *
     * <p><b>Everything is checked here, not on the first load.</b> The method must be callable from a
     * key alone — an arity, a reversible argument type and a key that is exactly
     * {@code pattern literal + argument text} — and it must not depend on caller state. The check
     * runs the key expression against every probe argument ({@link AnnotatedWarmLoader#probeValues})
     * and verifies round-trip decoding so a constant key, a suffix/case/trim/sign transform, a
     * {@code #root} expression, or a Spring bean reference is refused at startup instead of producing
     * a load that silently mismatches at runtime.
     *
     * @param plan        the resolved read plan
     * @param warmPattern the declared pattern, with placeholders resolved
     * @return the validated warm specification
     * @throws IllegalStateException when the method cannot be a loader for that pattern
     */
    private WarmSpec validateWarmLoader(CachePlan.Read plan, String warmPattern) {
      KeyPattern pattern;
      try {
        pattern = KeyPattern.parse(warmPattern);
      } catch (IllegalArgumentException invalid) {
        throw new IllegalStateException(
          "@ZetaCached(warmPattern = \"" + warmPattern + "\") on " + specific + " is not a valid pattern",
          invalid
        );
      }
      if (!plan.condition().absent()) {
        throw new IllegalStateException(
          "@ZetaCached(warmPattern = \"" + warmPattern + "\") on " + specific + " cannot combine with condition"
        );
      }
      if (plan.unless().referencesInvocationContext()) {
        throw new IllegalStateException(
          "@ZetaCached(warmPattern = \"" + warmPattern + "\") on " + specific + " only allows #result in unless"
        );
      }
      if (plan.key().referencesRoot() || plan.key().referencesBean()) {
        throw new IllegalStateException(
          "@ZetaCached(warmPattern = \"" +
            warmPattern +
            "\") on " +
            specific +
            " cannot reference #root or Spring beans in key; bind the loader with a ZetaWarmConfigurer instead"
        );
      }
      Class<?> argumentType = null;
      if (pattern.prefix()) {
        if (specific.getParameterCount() != 1 || specific.isVarArgs()) {
          throw new IllegalStateException(
            "@ZetaCached(warmPattern = \"" +
              warmPattern +
              "\") on " +
              specific +
              " requires exactly one non-varargs parameter; bind the loader with a ZetaWarmConfigurer instead"
          );
        }
        argumentType = resolveParameterType(specific, 0, beanClass, specific.getParameterTypes()[0]);
        Object[] probes = AnnotatedWarmLoader.probeValues(argumentType);
        if (probes == null) {
          throw new IllegalStateException(
            "@ZetaCached(warmPattern = \"" +
              warmPattern +
              "\") on " +
              specific +
              " declares a parameter type (" +
              argumentType.getName() +
              ") that a key cannot reproduce; bind the loader with a ZetaWarmConfigurer instead"
          );
        }
        for (Object probe : probes) {
          requireInvertibleKey(plan, pattern, argumentType, new Object[] { probe }, warmPattern);
        }
      } else {
        if (specific.getParameterCount() != 0) {
          throw new IllegalStateException(
            "@ZetaCached(warmPattern = \"" +
              warmPattern +
              "\") on " +
              specific +
              " declares an exact key, so the method must take no argument"
          );
        }
        requireInvertibleKey(plan, pattern, null, ParameterBindings.EMPTY_ARGS, warmPattern);
      }
      return new WarmSpec(beanClass, pattern, argumentType, plan);
    }

    /**
     * Proves the key's text is exactly the pattern's literal followed by the one argument and that
     * {@link AnnotatedWarmLoader#decode} reproduces the argument unchanged, which is what lets a
     * background load strip the literal and rebuild the argument.
     */
    private void requireInvertibleKey(
      CachePlan.Read plan,
      KeyPattern pattern,
      @Nullable Class<?> argumentType,
      Object[] probeArgs,
      String warmPattern
    ) {
      if (pattern.prefix() && plan.key().isConstant()) {
        throw new IllegalStateException(
          "@ZetaCached(warmPattern = \"" +
            warmPattern +
            "\") on " +
            specific +
            " must build its key as \"" +
            pattern.literal() +
            "\" followed by only the argument; a constant key could not rebuild the argument. Bind the loader with a ZetaWarmConfigurer instead"
        );
      }
      String probeKey;
      try {
        ZetaEvaluationContext context = plan.key().needsContext()
          ? ZetaEvaluationContext.create(
              null,
              beanClass,
              specific,
              probeArgs,
              plan.bindings(),
              expressionSupport,
              false
            )
          : null;
        probeKey = plan.key().resolve(probeArgs, context);
      } catch (RuntimeException notInvertible) {
        throw new IllegalStateException(
          "@ZetaCached(warmPattern = \"" +
            warmPattern +
            "\") on " +
            specific +
            " has a key that cannot be evaluated without a caller; bind the loader with a ZetaWarmConfigurer instead",
          notInvertible
        );
      }
      String expected = pattern.prefix() ? pattern.literal() + String.valueOf(probeArgs[0]) : pattern.literal();
      if (
        !expected.equals(probeKey) ||
        (pattern.prefix() &&
          !Objects.equals(
            probeArgs[0],
            AnnotatedWarmLoader.decode(
              probeKey.substring(pattern.literal().length()),
              Objects.requireNonNull(argumentType, "a prefix pattern carries its argument type")
            )
          ))
      ) {
        throw new IllegalStateException(
          "@ZetaCached(warmPattern = \"" +
            warmPattern +
            "\") on " +
            specific +
            " must build its key as " +
            (pattern.prefix()
              ? "\"" + pattern.literal() + "\" followed by only the argument"
              : "exactly \"" + pattern.literal() + "\"") +
            "; a probe produced '" +
            CacheKeysPolicy.formatForLog(probeKey) +
            "', so a background load could not rebuild the argument. Bind the loader with a ZetaWarmConfigurer instead"
        );
      }
    }

    /**
     * Resolves a {@link ZetaPut} annotation into a {@link CachePlan.Write}.
     *
     * <p>A write declares no pattern contract: its TTLs describe entries it writes through the read
     * path, not the baseline a cold prewarm creates, which belongs to a {@code ZetaWarmConfigurer}.
     */
    private CachePlan.Write writePlan(ZetaPut write, List<ZetaInvalidate> invalidates) {
      boolean optional = requireValueReturn(ZETA_PUT);

      TtlPair ttls = ttls(write.hardTtl(), write.softTtl(), true);
      boolean sync = write.sync();

      return CachePlan.Write.of(
        specific,
        bindings,
        key(write.key(), true),
        compiled(write.condition(), "condition", false, true),
        compiled(write.unless(), "unless", true, true),
        ttls.hard(),
        ttls.soft(),
        sync,
        ttls.bothConstant() ? ttls.writePolicy(sync) : null,
        invalidateOperations(invalidates),
        optional
      );
    }

    /**
     * Resolves every declared removal of one view: the shared step for a removal-only plan and for
     * the removals a {@code @ZetaPut} carries.
     *
     * @param invalidates the declared removals, in declaration order
     * @return one operation per declaration
     */
    private List<CachePlan.Invalidate.Operation> invalidateOperations(List<ZetaInvalidate> invalidates) {
      if (invalidates.isEmpty()) {
        return List.of();
      }
      List<CachePlan.Invalidate.Operation> operations = new ArrayList<>(invalidates.size());
      for (ZetaInvalidate invalidate : invalidates) {
        operations.add(invalidateOperation(invalidate));
      }
      return operations;
    }

    private CachePlan.Invalidate.Operation invalidateOperation(ZetaInvalidate invalidate) {
      TargetShape shape = TargetShape.classify(invalidate, specific);
      boolean beforeInvocation = invalidate.beforeInvocation();
      boolean resultAllowed = !beforeInvocation && returnsValue(beanClass, specific);
      InvalidatePolicy policy = new InvalidatePolicy(invalidate.scope(), beforeInvocation);
      CompiledExpression condition = compiled(invalidate.condition(), "condition", resultAllowed, true);
      return switch (shape) {
        case PREFIX -> CachePlan.Invalidate.Operation.prefix(
          key(invalidate.prefix(), "cache prefix", resultAllowed),
          policy,
          condition
        );
        case KEYS -> keysOperation(resultAllowed, policy, invalidate, condition);
        case KEY -> CachePlan.Invalidate.Operation.single(
          key(invalidate.key(), "cache key", resultAllowed),
          policy,
          condition
        );
      };
    }

    /**
     * Builds a {@code keys} invalidation operation that expands an array or iterable into
     * individual keys.
     */
    private CachePlan.Invalidate.Operation keysOperation(
      boolean resultAllowed,
      InvalidatePolicy policy,
      ZetaInvalidate invalidate,
      CompiledExpression condition
    ) {
      CompiledExpression expression = compiled(invalidate.keys(), "cache keys", resultAllowed, false);
      int slot = expression.directArgumentSlot(specific, bindings);
      return CachePlan.Invalidate.Operation.keys(expression, slot, policy, condition);
    }

    private CachePlan.Key key(String raw, boolean resultAllowed) {
      return key(raw, "cache key", resultAllowed);
    }

    private CachePlan.Key key(String raw, String role, boolean resultAllowed) {
      return CachePlan.Key.of(specific, compiled(raw, role, resultAllowed, false), bindings, role);
    }

    private CompiledExpression compiled(String raw, String role, boolean resultAllowed, boolean guard) {
      return CompiledExpression.of(
        raw,
        parser,
        expressionSupport.emptyContext(),
        role,
        specific,
        bindings,
        resultAllowed,
        guard
      );
    }

    /**
     * Resolves and classifies both hard and soft TTL attributes declared on the method.
     */
    private TtlPair ttls(String rawHard, String rawSoft, boolean resultAllowed) {
      return new TtlPair(ttl("hardTtl", rawHard, resultAllowed, false), ttl("softTtl", rawSoft, resultAllowed, true));
    }

    private CachePlan.Ttl ttl(String role, String raw, boolean resultAllowed, boolean disableAllowed) {
      if (raw.contains("${")) {
        // A resolved placeholder is data: the attribute author wrote a property key, not SpEL, so
        // the value must be a TTL literal or duration and is never compiled as expression source.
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
  }
}
