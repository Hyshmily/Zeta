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
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.KeyDecoder;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyTemplate;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.annotation.Annotation;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.BaseStream;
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
 * <p>Resolution serves as the fail-fast boundary: an illegal {@code key}/{@code pattern}/
 * {@code decoder} combination, a {@code void}/{@code Void} return type, conflicting verbs, an
 * invalidate declaration that does not name exactly one of {@code key}, {@code keys}, or
 * {@code clearPrefix}, an unparsable SpEL expression, an unknown variable, an ambiguous template
 * delimiter, an unsupported slot type, or a pre-body {@code #result} reference fails bean creation
 * rather than waiting for the first request. Annotation lookup reads each method's or type's own
 * {@code DIRECT} declarations through Spring's {@link MergedAnnotations}, so composed annotations
 * and {@code @AliasFor} overrides resolve uniformly while the explicit hierarchy walk decides which
 * type contributes which attribute.
 *
 * <p>The first query against a class resolves every candidate method once; subsequent lookups are
 * served from an immutable per-class table.
 *
 * <p><b>Warming policy lives outside the plan.</b> A plan describes foreground caching, and a
 * {@link ZetaCached#pattern()} declaration records the method as a self-warming loader for
 * {@link AnnotatedWarmLoader} — either as a unified exact/template key or paired with {@code key}
 * and an explicit {@link KeyDecoder}. Prewarm triggers, renewal and static pattern TTLs belong to
 * {@code ZetaKeyPolicyConfigurer} and the YAML overrides; when the declaration carries a
 * non-{@link WarmTrigger#INHERIT} {@link ZetaCached#prewarm()} or {@link ZetaCached#keepWarm()}
 * trigger, that trigger is recorded on the warm specification and registered with the pattern's
 * loader (still overridable by {@code zeta.warm.overrides}).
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

  /**
   * Repeatable containers this layer understands: repeated {@code @ZetaInvalidate} declarations
   * (explicitly registered from the start) and repeated {@code @ZetaPut} declarations.
   */
  private static final RepeatableContainers REPEATABLE_VERBS = RepeatableContainers.of(
    ZetaInvalidate.class,
    ZetaInvalidates.class
  ).and(ZetaPuts.class, ZetaPut.class);

  /**
   * SpEL parser in {@link SpelCompilerMode#MIXED} mode, bound to the bean factory's class loader
   * (or the default class loader when none is configured).
   */
  private final SpelExpressionParser parser;

  /** Embedded-value resolution for {@code ${...}} in TTL attributes and {@code pattern}. */
  private final @Nullable ConfigurableBeanFactory beanFactory;

  /** Reflection caches shared across evaluation phases and scoped to this resolver's lifecycle. */
  private final ZetaEvaluationContext.ExpressionSupport expressionSupport;

  /**
   * Single-flight locks, one per receiver class currently being scanned. An entry exists only while
   * a scan runs, so the map never retains a scanned class beyond the work it guards.
   */
  private final Map<Class<?>, Object> scanLocks = new ConcurrentHashMap<>();

  /**
   * Self-warming read declarations keyed by canonical {@link KeyPattern}, collected while beans are
   * proxied and bound by {@code AnnotatedWarmLoader} once every singleton exists. Keying by the
   * canonical pattern enforces one loader per pattern identity across template spellings.
   */
  private final Map<KeyPattern, WarmSpec> warmSpecs = new ConcurrentHashMap<>();

  /**
   * Per-target-class plan tables. Scoped to this resolver rather than a static {@link ClassValue}
   * so cached plans and compiled SpEL do not pin application class loaders across restarts.
   */
  private final Map<Class<?>, PlanTable> classPlans = new ConcurrentHashMap<>();

  /** Cached maximal business interfaces per JDK proxy class, avoiding per-call {@code getInterfaces()} clones. */
  private final Map<Class<?>, Class<?>[]> proxyViews = new ConcurrentHashMap<>();

  private final ParameterNameDiscoverer parameterNameDiscoverer = new DefaultParameterNameDiscoverer();

  /**
   * Reflective target methods keyed by {@code (plan method, target class)}. A proxy or repository
   * hit asks the same question on every call, and the answer — including the packed signature — is a
   * pure function of that pair.
   */
  private final Map<MethodTargetKey, InvocableMethod> invocableMethods = new ConcurrentHashMap<>();
  private final Set<String> staticPrefixes = ConcurrentHashMap.newKeySet();
  private final AtomicBoolean unboundedDynamicKey = new AtomicBoolean();
  private volatile @Nullable Consumer<@Nullable String> subscriptionObserver;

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

  /** Returns the cached maximal business interfaces of a JDK proxy class. */
  Class<?>[] proxyBusinessViews(Class<?> proxyClass) {
    return proxyViews.computeIfAbsent(proxyClass, ProxySupport::maximalBusinessInterfaces);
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
  ZetaEvaluationContext createContext(
    CachePlan plan,
    @Nullable Object target,
    Class<?> targetClass,
    @Nullable Object[] args
  ) {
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

  /** Returns the proven static leading key literals discovered across scanned annotations. */
  public Set<String> staticPrefixes() {
    return Set.copyOf(staticPrefixes);
  }

  /** Returns whether any scanned annotation declares a key/prefix without a static leading literal. */
  public boolean hasUnboundedDynamicKey() {
    return unboundedDynamicKey.get();
  }

  /**
   * Registers an observer notified when late-scanned beans (e.g. {@code @Lazy}) introduce a new
   * static prefix (non-null) or an unbounded dynamic key ({@code null}).
   */
  public void setSubscriptionObserver(@Nullable Consumer<@Nullable String> observer) {
    this.subscriptionObserver = observer;
  }

  private void recordPlanSubscription(CachePlan plan) {
    if (plan instanceof CachePlan.Read read) {
      observePlanLiteral(read.key().leadingLiteral());
    } else if (plan instanceof CachePlan.Write write) {
      for (CachePlan.Write.Store store : write.stores()) {
        observePlanLiteral(store.key().leadingLiteral());
      }
      for (CachePlan.Invalidate.Operation op : write.invalidations()) {
        observePlanLiteral(op.leadingLiteral());
      }
    } else if (plan instanceof CachePlan.Invalidate invalidate) {
      for (CachePlan.Invalidate.Operation op : invalidate.operations()) {
        observePlanLiteral(op.leadingLiteral());
      }
    }
  }

  private void observePlanLiteral(@Nullable String literal) {
    if (literal == null || literal.isBlank()) {
      unboundedDynamicKey.set(true);
      Consumer<@Nullable String> observer = subscriptionObserver;
      if (observer != null) {
        observer.accept(null);
      }
    } else if (staticPrefixes.add(literal)) {
      Consumer<@Nullable String> observer = subscriptionObserver;
      if (observer != null) {
        observer.accept(literal);
      }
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
    MethodTargetKey key = new MethodTargetKey(specific, targetType);
    InvocableMethod cached = invocableMethods.get(key);
    if (cached != null) {
      return cached;
    }
    Method found = findInvocableMethod(specific, targetType);
    if (found == null) {
      return null;
    }
    InvocableMethod created = InvocableMethod.of(found);
    InvocableMethod existing = invocableMethods.putIfAbsent(key, created);
    return existing != null ? existing : created;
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
    Class<?>[] roots = proxyBusinessViews(proxyClass);
    if (roots.length == 0) {
      return register(proxyClass, proxyClass, Map.of());
    }
    if (roots.length == 1) {
      Class<?> single = roots[0];
      return register(proxyClass, single, lookupOrScanPlanTable(single).plans());
    }
    return scanUnderLock(proxyClass, new LinkedHashSet<>(List.of(roots)));
  }

  /**
   * Scans one or more root types together, building one {@link CachePlan} per logical method
   * signature group and recording any validated {@code pattern} specifications atomically once
   * the whole scan succeeds.
   */
  private Map<Method, CachePlan> scanRoots(Set<Class<?>> roots) {
    Set<Class<?>> classes = collectScanClasses(roots);
    if (!hasCacheVerb(classes)) {
      // Most beans carry no cache annotation; skip bridge resolution, generic signature building
      // and method grouping for them entirely.
      return Map.of();
    }
    return buildPlansForGroups(roots, groupViewsBySignature(classes, roots));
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
        // The same merged view `declaredVerb` reads, so repeatable @ZetaInvalidates / @ZetaPuts
        // containers and meta-present verbs are detected here exactly as they are there.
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
  private static Collection<ViewGroup> groupViewsBySignature(Set<Class<?>> classes, Set<Class<?>> roots) {
    Map<MethodSignature, ViewGroup> groups = new LinkedHashMap<>();
    for (Class<?> candidateClass : classes) {
      for (Method candidate : ReflectionUtils.getDeclaredMethods(candidateClass)) {
        if (ignored(candidate)) {
          continue;
        }
        Method specific = getSpecificMethod(candidate, roots, classes);
        groups.computeIfAbsent(new MethodSignature(specific), key -> new ViewGroup(specific)).add(specific, candidate);
      }
    }
    return groups.values();
  }

  /**
   * Builds one {@link CachePlan} per signature group and maps every view of the group to that plan.
   *
   * <p>The verb is resolved before any expression is compiled: most scanned methods carry no cache
   * annotation, and a hierarchy scan per unannotated method would otherwise dominate startup.
   */
  private Map<Method, CachePlan> buildPlansForGroups(Set<Class<?>> roots, Collection<ViewGroup> groups) {
    Map<Method, CachePlan> resolved = new HashMap<>();
    List<WarmSpec> collectedWarm = new ArrayList<>();
    for (ViewGroup group : groups) {
      Method specific = group.specific;
      Set<Method> views = group.views;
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
    for (CachePlan plan : new LinkedHashSet<>(resolved.values())) {
      recordPlanSubscription(plan);
    }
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
        KeyPattern key = candidate.pattern();
        warmSpecs.compute(key, (ignored, existing) -> {
          if (existing == null) {
            rollback.add(new WarmRollback(key, null, candidate));
            return candidate;
          }
          if (!sameWarmDeclaration(existing, candidate)) {
            throw new IllegalStateException(
              "@ZetaCached(pattern = \"" +
                key.raw() +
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
    if (!verb.writes().isEmpty()) {
      return resolution.writePlan(verb.writes(), verb.invalidates());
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
    if (declarations.size() == 1) {
      return declarations.get(0);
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
   * Inspects direct and meta-annotations on one method view and extracts its cache verb family:
   * at most one {@link ZetaCached}, every repeatable {@link ZetaPut} in declaration order, and the
   * deduplicated repeatable {@link ZetaInvalidate} list. Repeatable containers are expanded by
   * {@link #REPEATABLE_VERBS} while iterating; explicit container branches are kept as a defensive
   * fallback so the container annotation itself can never slip through as an unknown type.
   */
  private static @Nullable Verb declaredVerb(Method method) {
    if (method.getDeclaredAnnotations().length == 0) {
      // A method with no declared annotation cannot carry a verb: a composed annotation is itself
      // declared here, and the merged view below can only add to declared annotations.
      return null;
    }
    ZetaCached cached = null;
    List<ZetaPut> puts = null;
    List<ZetaInvalidate> invalidates = null;
    MergedAnnotations annotations = directAnnotations(method);

    for (MergedAnnotation<Annotation> merged : annotations) {
      Class<? extends Annotation> type = merged.getType();
      if (type == ZetaCached.class) {
        cached = mergeAnnotation(cached, (ZetaCached) merged.synthesize(), method);
      } else if (type == ZetaPut.class) {
        if (puts == null) {
          puts = new ArrayList<>(2);
        }
        puts.add((ZetaPut) merged.synthesize());
      } else if (type == ZetaPuts.class) {
        if (puts == null) {
          puts = new ArrayList<>(2);
        }
        Collections.addAll(puts, ((ZetaPuts) merged.synthesize()).value());
      } else if (type == ZetaInvalidate.class) {
        if (invalidates == null) {
          invalidates = new ArrayList<>(2);
        }
        invalidates.add((ZetaInvalidate) merged.synthesize());
      } else if (type == ZetaInvalidates.class) {
        if (invalidates == null) {
          invalidates = new ArrayList<>(2);
        }
        Collections.addAll(invalidates, ((ZetaInvalidates) merged.synthesize()).value());
      }
    }

    // Declaration order is part of the plan, so deduplicate exact repeats while preserving the
    // first occurrence of each declaration.
    List<ZetaPut> writes = puts == null ? List.of() : List.copyOf(new LinkedHashSet<>(puts));
    List<ZetaInvalidate> removals = invalidates == null ? List.of() : List.copyOf(new LinkedHashSet<>(invalidates));
    if (cached == null && writes.isEmpty() && removals.isEmpty()) {
      return null;
    }
    if (cached != null && (!writes.isEmpty() || !removals.isEmpty())) {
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
    return new Verb(method, cached, writes, removals);
  }

  private static MergedAnnotations directAnnotations(Method method) {
    return MergedAnnotations.from(
      method,
      MergedAnnotations.SearchStrategy.DIRECT,
      REPEATABLE_VERBS,
      AnnotationFilter.PLAIN
    );
  }

  /**
   * Merges a repeated declaration of the same single-value verb annotation on one method view.
   */
  private static <A extends Annotation> A mergeAnnotation(@Nullable A current, A candidate, Method method) {
    if (current == null || current.equals(candidate)) {
      return candidate;
    }
    throw new IllegalStateException(
      "conflicting " + ZETA_CACHED + " declarations on " + method + ": " + current + " vs " + candidate
    );
  }

  /**
   * Discovers parameter names for a method group, prioritizing the view carrying the verb
   * annotation, then the most-specific method, and finally any non-bridge source view.
   */
  private String @Nullable [] parameterNames(Method annotated, Method specific, Set<Method> views) {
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
     * Packs an argument array into the shape {@link Method#invoke(Object, Object...)} requires.
     *
     * @param args the reported invocation arguments
     * @return {@code args} itself when already packed, otherwise a packed copy
     */
    @Nullable
    Object[] packArgs(@Nullable Object[] args) {
      return !mayNeedAdapt && args.length == parameterTypes.length
        ? args
        : ParameterBindings.pack(parameterTypes, varArgs, args);
    }
  }

  /** One erased signature group: its most-specific owner method and all discovered views. */
  private static final class ViewGroup {

    private Method specific;
    private final Set<Method> views = new LinkedHashSet<>();

    private ViewGroup(Method specific) {
      this.specific = specific;
    }

    private void add(Method resolved, Method view) {
      specific = moreSpecificOwner(specific, resolved);
      views.add(view);
    }
  }

  /**
   * One validated self-warming read: the canonical pattern it loads for, the compiled template (or
   * {@code null} for exact/SpEL shapes), the optional explicit decoder class, the method's
   * {@code ResolvableType}-resolved parameter types, the resolved read plan, and declared triggers.
   */
  record WarmSpec(
    Class<?> beanClass,
    KeyPattern pattern,
    @Nullable KeyTemplate template,
    @Nullable Class<? extends KeyDecoder> decoderClass,
    Class<?>[] parameterTypes,
    CachePlan.Read plan,
    @Nullable HeatTrigger prewarm,
    @Nullable HeatTrigger keepWarm
  ) {}

  /** Undo record for {@link #publishWarmSpecs(List)} when a later declaration collides. */
  private record WarmRollback(KeyPattern key, @Nullable WarmSpec previous, WarmSpec applied) {}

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
   * payload — at most one {@link ZetaCached}, every repeatable {@link ZetaPut} in declaration
   * order ({@link ZetaPuts} expanded), and the deduplicated repeatable {@link ZetaInvalidate} list,
   * which a {@code @ZetaPut} may carry.
   *
   * @param view        the method view that declares the verb
   * @param read        the read declaration, or {@code null}
   * @param writes      the write declarations in declaration order; empty when none, and never
   *                    non-empty beside a {@code read}
   * @param invalidates the removals declared on this view; empty when none, and never non-empty
   *                    beside a {@code read}
   */
  private record Verb(Method view, @Nullable ZetaCached read, List<ZetaPut> writes, List<ZetaInvalidate> invalidates) {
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
      writes = List.copyOf(writes);
      invalidates = List.copyOf(invalidates);
    }

    Kind kind() {
      if (read != null) {
        return Kind.READ;
      }
      return !writes.isEmpty() ? Kind.WRITE : Kind.REMOVE;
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
      if (!writes.isEmpty()) {
        return invalidates.isEmpty() ? writes.toString() : writes + " + " + invalidates;
      }
      return invalidates.toString();
    }

    /** Whether another verb carries the same family and equal declaration attributes. */
    boolean sameDeclaration(Verb other) {
      return (
        kind() == other.kind() &&
        Objects.equals(read, other.read) &&
        // Declaration order is part of the declaration: two views that list the same writes or
        // removals in a different order are reported as a conflict, because the order they run in
        // is a decision the author made once and a second view cannot silently re-make it.
        writes.equals(other.writes) &&
        invalidates.equals(other.invalidates)
      );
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
     * Rejects {@code void}/{@code Void} methods and asynchronous/streaming return types
     * ({@code CompletableFuture}, any {@code Future}, a {@code Stream}/primitive stream, or a
     * reactive {@code org.reactivestreams.Publisher} such as {@code Mono}/{@code Flux}) for
     * synchronous write verbs ({@code @ZetaPut}), and returns whether the resolved return type is
     * {@link Optional}.
     */
    private boolean requireValueReturn() {
      Class<?> returnType = resolvedReturnType(beanClass, specific);
      if (returnType == void.class || returnType == Void.class) {
        throw new IllegalStateException(
          ZETA_PUT + " needs a value to cache, but " + specific + " returns " + returnType
        );
      }
      if (isAsynchronousOrStreaming(returnType)) {
        throw new IllegalStateException(
          ZETA_PUT +
            " on " +
            specific +
            " returns " +
            returnType.getName() +
            ", which is asynchronous or streaming; a cached method must return its value synchronously so L1 can store it"
        );
      }
      return returnType == Optional.class;
    }

    /**
     * Whether {@code returnType} is a future, stream, or reactive publisher: a value that arrives
     * later or in pieces and therefore has no entry this layer could store.
     */
    private static boolean isAsynchronousOrStreaming(Class<?> returnType) {
      return (
        Future.class.isAssignableFrom(returnType) ||
        BaseStream.class.isAssignableFrom(returnType) ||
        implementsPublisher(returnType)
      );
    }

    /**
     * Checks for {@code org.reactivestreams.Publisher} by name so this module never needs a
     * hard compile/runtime dependency on the reactive-streams API merely to reject Mono/Flux.
     */
    private static boolean implementsPublisher(Class<?> type) {
      for (Class<?> current = type; current != null; current = current.getSuperclass()) {
        if (isPublisherType(current)) {
          return true;
        }
      }
      return false;
    }

    private static boolean isPublisherType(Class<?> type) {
      if ("org.reactivestreams.Publisher".equals(type.getName())) {
        return true;
      }
      for (Class<?> parent : type.getInterfaces()) {
        if (isPublisherType(parent)) {
          return true;
        }
      }
      return false;
    }

    private CachePlan.ReturnKind resolveReadReturnKind() {
      Class<?> returnType = resolvedReturnType(beanClass, specific);
      if (returnType == void.class || returnType == Void.class) {
        throw new IllegalStateException(
          ZETA_CACHED + " needs a value to cache, but " + specific + " returns " + returnType
        );
      }
      if (returnType == CompletionStage.class || returnType == CompletableFuture.class) {
        return CachePlan.ReturnKind.COMPLETION_STAGE;
      }
      if (ReactiveBridge.isMono(returnType)) {
        return CachePlan.ReturnKind.MONO;
      }
      if (returnType == Optional.class) {
        return CachePlan.ReturnKind.OPTIONAL;
      }
      if (isAsynchronousOrStreaming(returnType)) {
        throw new IllegalStateException(
          ZETA_CACHED +
            " on " +
            specific +
            " returns " +
            returnType.getName() +
            ", which is asynchronous or streaming; only synchronous values, Optional, CompletionStage, CompletableFuture, or Reactor Mono are supported"
        );
      }
      return CachePlan.ReturnKind.PLAIN;
    }

    /**
     * Resolves a {@link ZetaCached} annotation into a {@link CachePlan.Read} and, when
     * {@code pattern} is declared, collects its validated {@link WarmSpec}.
     */
    private CachePlan.Read readPlan(ZetaCached read, List<WarmSpec> collectedWarm) {
      CachePlan.ReturnKind returnKind = resolveReadReturnKind();

      WarmTrigger prewarmTrigger = read.prewarm();
      WarmTrigger keepWarmTrigger = read.keepWarm();
      Class<? extends KeyDecoder> decoderClass = read.decoder();
      boolean hasDecoder = decoderClass != KeyDecoder.None.class;
      if (decoderClass == KeyDecoder.class) {
        throw new IllegalStateException(
          "@ZetaCached on " +
            specific +
            " specifies decoder = KeyDecoder.class; supply a concrete KeyDecoder implementation or Spring bean interface"
        );
      }

      boolean hasKey = !read.key().isBlank();
      boolean hasKeyPrefix = !read.keyPrefix().isBlank();
      String rawPattern = read.pattern();
      String pattern = null;
      if (!rawPattern.isBlank()) {
        pattern = resolvePlaceholders("pattern", rawPattern, specific);
        if (pattern == null || pattern.isBlank()) {
          throw new IllegalStateException(
            "@ZetaCached on " + specific + " resolves pattern to blank; the placeholder must name a pattern"
          );
        }
      }
      boolean hasPattern = pattern != null;
      boolean hasTrigger = prewarmTrigger != WarmTrigger.INHERIT || keepWarmTrigger != WarmTrigger.INHERIT;

      if (!hasPattern) {
        if (hasDecoder) {
          throw new IllegalStateException(
            "@ZetaCached on " + specific + " declares decoder without pattern; specify pattern = \"...\""
          );
        }
        if (hasTrigger) {
          throw new IllegalStateException(
            "@ZetaCached on " + specific + " declares prewarm/keepWarm without pattern; specify pattern = \"...\""
          );
        }
        if (!hasKey) {
          throw new IllegalStateException(
            "@ZetaCached on " + specific + " declares neither key nor pattern; specify one"
          );
        }
      }

      CachePlan.Ttl hard = ttl("hardTtl", read.hardTtl(), false, false);
      CachePlan.Ttl soft = ttl("softTtl", read.softTtl(), false, true);
      if (hard.dependsOnInvocation() || soft.dependsOnInvocation()) {
        throw new IllegalStateException(
          "@ZetaCached on " +
            specific +
            " declares a hardTtl/softTtl expression that depends on invocation state; a read-entry lifetime must be static (a literal, duration, placeholder, or context-free expression) — write the entry through @ZetaPut for a per-invocation TTL"
        );
      }
      TtlDeclaration fillTtl = TtlDeclaration.ofDeclared(hard.evaluateStatic(), soft.evaluateStatic());
      CompiledExpression condition = compiled(read.condition(), "condition", false, true);
      CompiledExpression unless = compiled(read.unless(), "unless", true, true);

      if (!hasPattern) {
        return CachePlan.Read.of(
          specific,
          bindings,
          key(read.key(), "cache key", false, resolveKeyPrefix(read.keyPrefix(), "@ZetaCached")),
          condition,
          unless,
          fillTtl,
          read.stalePolicy(),
          read.report(),
          returnKind
        );
      }

      return buildWarmReadPlan(
        read,
        Objects.requireNonNull(pattern),
        hasKey,
        hasKeyPrefix,
        hasDecoder ? decoderClass : null,
        condition,
        unless,
        fillTtl,
        returnKind,
        prewarmTrigger.toHeatTrigger(),
        keepWarmTrigger.toHeatTrigger(),
        collectedWarm
      );
    }

    private CachePlan.Read buildWarmReadPlan(
      ZetaCached read,
      String patternText,
      boolean hasKey,
      boolean hasKeyPrefix,
      @Nullable Class<? extends KeyDecoder> decoderClass,
      CompiledExpression condition,
      CompiledExpression unless,
      @Nullable TtlDeclaration fillTtl,
      CachePlan.ReturnKind returnKind,
      @Nullable HeatTrigger prewarm,
      @Nullable HeatTrigger keepWarm,
      List<WarmSpec> collectedWarm
    ) {
      boolean hasDecoder = decoderClass != null;
      if (returnKind == CachePlan.ReturnKind.COMPLETION_STAGE || returnKind == CachePlan.ReturnKind.MONO) {
        throw warmError(patternText, " does not support asynchronous return types (CompletionStage/Mono)");
      }
      KeyPattern.ParsedTemplate parsed;
      try {
        parsed = KeyPattern.parseTemplate(patternText);
      } catch (IllegalArgumentException invalid) {
        throw warmError(patternText, " is not a valid pattern", invalid);
      }
      KeyPattern keyPattern = parsed.pattern();

      if (hasKey && !hasDecoder) {
        throw warmError(
          patternText,
          " cannot combine key and pattern without decoder; use pattern = \"...\" alone or specify decoder"
        );
      }
      if (hasKeyPrefix && !hasKey) {
        throw warmError(patternText, " cannot combine keyPrefix without key; include the prefix in pattern");
      }
      if (!hasKey && parsed.explicitWildcard()) {
        throw warmError(
          patternText,
          hasDecoder
            ? " requires key when pattern uses a wildcard '*'; add key = \"...\" or switch pattern to a template like \"search:{tenant}:{query}\""
            : " requires key and decoder for wildcard pattern; use a template like \"users:{id}\" or supply key and decoder"
        );
      }
      if (hasDecoder && keyPattern.isExact()) {
        throw warmError(patternText, " declares an exact key and takes no decoder");
      }
      if (condition.referencesRoot() || condition.referencesBean()) {
        throw warmError(
          patternText,
          " only allows pure parameter-only expressions in condition (no #root or Spring beans)"
        );
      }
      if (unless.referencesInvocationContext()) {
        throw warmError(patternText, " only allows #result in unless");
      }
      if (specific.isVarArgs() && (!hasKey || !hasDecoder)) {
        throw warmError(
          patternText,
          hasDecoder
            ? " does not support varargs with a template key; supply key alongside decoder"
            : " does not support varargs without an explicit key and decoder"
        );
      }

      Class<?>[] paramTypes = resolveParameterTypes(specific, beanClass, specific.getParameterTypes());
      KeyTemplate template = null;
      CachePlan.Key resolvedKey;

      if (hasKey) {
        resolvedKey = key(read.key(), "cache key", false, resolveKeyPrefix(read.keyPrefix(), "@ZetaCached"));
      } else if (keyPattern.isExact()) {
        if (specific.getParameterCount() != 0) {
          throw warmError(patternText, " declares an exact key, so the method must take no argument");
        }
        resolvedKey = CachePlan.Key.ofConstant(specific, "cache key", keyPattern.literal());
      } else {
        int[] slotToParam = resolveTemplateBindings(patternText, parsed.slotTokens(), paramTypes.length);
        try {
          template = hasDecoder
            ? KeyTemplate.compileForward(keyPattern, parsed.literals(), paramTypes, slotToParam)
            : KeyTemplate.compile(keyPattern, parsed.literals(), paramTypes, slotToParam);
        } catch (IllegalStateException invalidTemplate) {
          throw warmError(patternText, ": " + invalidTemplate.getMessage(), invalidTemplate);
        }
        resolvedKey = CachePlan.Key.ofTemplate(specific, "cache key", template);
      }

      CachePlan.Read plan = CachePlan.Read.of(
        specific,
        bindings,
        resolvedKey,
        condition,
        unless,
        fillTtl,
        read.stalePolicy(),
        read.report(),
        returnKind
      );
      collectedWarm.add(
        new WarmSpec(beanClass, keyPattern, template, decoderClass, paramTypes, plan, prewarm, keepWarm)
      );
      return plan;
    }

    private int[] resolveTemplateBindings(String patternText, String[] tokens, int paramCount) {
      if (tokens.length != paramCount) {
        throw warmError(
          patternText,
          " declares " + tokens.length + " template slot(s), but the method has " + paramCount + " parameter(s)"
        );
      }
      int[] slotToParam = new int[tokens.length];
      boolean[] used = new boolean[paramCount];
      for (int i = 0; i < tokens.length; i++) {
        String token = tokens[i];
        int paramIndex = resolveSlotParam(patternText, token, paramCount);
        if (used[paramIndex]) {
          throw warmError(
            patternText,
            " binds parameter " + paramIndex + " more than once (duplicate slot '{" + token + "}')"
          );
        }
        used[paramIndex] = true;
        slotToParam[i] = paramIndex;
      }
      return slotToParam;
    }

    private int resolveSlotParam(String patternText, String token, int paramCount) {
      if (token.isEmpty()) {
        throw warmError(
          patternText,
          " uses anonymous slot '{}' which requires key and decoder; use a parameter name or positional index like {0}"
        );
      }
      int positional = KeyPattern.parseSlotIndex(token);
      if (positional >= 0) {
        if (positional >= paramCount) {
          throw warmError(
            patternText,
            " slot '{" + token + "}' addresses parameter " + positional + ", but the method declares " + paramCount
          );
        }
        return positional;
      }
      int named = bindings.templateSlotOf(token);
      if (named >= 0) {
        return named;
      }
      if (CompiledExpression.argumentIndex(token) >= 0) {
        throw warmError(
          patternText,
          " slot '{" + token + "}' is not a valid parameter name; use positional syntax like {0} instead"
        );
      }
      if (paramCount > 0 && !bindings.hasParameterNames()) {
        throw warmError(
          patternText,
          " references parameter '{" +
            token +
            "}', but parameter names are not available; compile with -parameters or use positional syntax like {0}"
        );
      }
      throw warmError(patternText, " references unknown parameter '{" + token + "}'");
    }

    private IllegalStateException warmError(String pattern, String detail) {
      return new IllegalStateException("@ZetaCached(pattern = \"" + pattern + "\") on " + specific + detail);
    }

    private IllegalStateException warmError(String pattern, String detail, Throwable cause) {
      return new IllegalStateException("@ZetaCached(pattern = \"" + pattern + "\") on " + specific + detail, cause);
    }

    /**
     * Resolves every {@link ZetaPut} annotation on the method into one {@link CachePlan.Write}
     * holding one {@link CachePlan.Write.Store} per declaration in declaration order, plus the
     * co-declared removals.
     *
     * <p>A write declares no pattern contract: its TTLs describe entries it writes through the read
     * path, not the baseline a cold prewarm creates, which belongs to a
     * {@code ZetaKeyPolicyConfigurer}.
     */
    private CachePlan.Write writePlan(List<ZetaPut> writes, List<ZetaInvalidate> invalidates) {
      boolean optional = requireValueReturn();
      List<CachePlan.Write.Store> stores = new ArrayList<>(writes.size());
      for (ZetaPut write : writes) {
        stores.add(writeStore(write));
      }
      return CachePlan.Write.of(specific, bindings, stores, invalidateOperations(invalidates), optional);
    }

    /** Resolves one {@code @ZetaPut} declaration into its own write store. */
    private CachePlan.Write.Store writeStore(ZetaPut write) {
      return CachePlan.Write.Store.of(
        key(write.key(), "cache key", true, resolveKeyPrefix(write.keyPrefix(), "@ZetaPut")),
        compiled(write.condition(), "condition", false, true),
        compiled(write.unless(), "unless", true, true),
        ttl("hardTtl", write.hardTtl(), true, false),
        ttl("softTtl", write.softTtl(), true, true),
        write.sync(),
        write.immediate()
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
      boolean hasKey = !invalidate.key().isBlank();
      boolean hasKeys = !invalidate.keys().isBlank();
      boolean hasPrefix = !invalidate.clearPrefix().isBlank();
      int targets = (hasKey ? 1 : 0) + (hasKeys ? 1 : 0) + (hasPrefix ? 1 : 0);
      if (targets == 0) {
        throw new IllegalStateException(
          ZETA_INVALIDATE +
            " on " +
            specific +
            " declares none of key, keys, or clearPrefix; declare exactly one target" +
            (invalidate.keyPrefix().isBlank() ? "" : " (keyPrefix only prepends text to key/keys)")
        );
      }
      if (targets > 1) {
        throw new IllegalStateException(
          ZETA_INVALIDATE +
            " on " +
            specific +
            " declares multiple targets (key = \"" +
            invalidate.key() +
            "\", keys = \"" +
            invalidate.keys() +
            "\", clearPrefix = \"" +
            invalidate.clearPrefix() +
            "\"); key, keys, and clearPrefix are mutually exclusive"
        );
      }
      String rawKeyPrefix = invalidate.keyPrefix();
      String keyPrefix = resolveKeyPrefix(rawKeyPrefix, ZETA_INVALIDATE);
      if (keyPrefix != null && hasPrefix) {
        throw new IllegalStateException(
          ZETA_INVALIDATE +
            " on " +
            specific +
            " declares both keyPrefix and clearPrefix; keyPrefix only prepends text to keys resolved from key or keys and cannot combine with a prefix sweep"
        );
      }
      boolean beforeInvocation = invalidate.beforeInvocation();
      boolean immediate = beforeInvocation || invalidate.immediate();
      boolean resultAllowed = !beforeInvocation && returnsValue(beanClass, specific);
      InvalidatePolicy policy = InvalidatePolicy.defaults().withScope(invalidate.scope()).withImmediate(immediate);
      CompiledExpression condition = compiled(invalidate.condition(), "condition", resultAllowed, true);
      if (hasPrefix) {
        return CachePlan.Invalidate.Operation.prefix(
          key(invalidate.clearPrefix(), "cache prefix", resultAllowed, null),
          policy,
          condition,
          beforeInvocation
        );
      }
      if (hasKeys) {
        CompiledExpression expression = compiled(invalidate.keys(), "cache keys", resultAllowed, false);
        return CachePlan.Invalidate.Operation.keys(
          expression,
          expression.directArgumentSlot(specific, bindings),
          policy,
          condition,
          keyPrefix,
          beforeInvocation
        );
      }
      return CachePlan.Invalidate.Operation.single(
        key(invalidate.key(), "cache key", resultAllowed, keyPrefix),
        policy,
        condition,
        beforeInvocation
      );
    }

    private @Nullable String resolveKeyPrefix(String rawKeyPrefix, String owner) {
      if (rawKeyPrefix.isBlank()) {
        return null;
      }
      String resolved = resolvePlaceholders("keyPrefix", rawKeyPrefix, specific);
      if (resolved == null || resolved.isBlank()) {
        throw new IllegalStateException(
          owner +
            " on " +
            specific +
            " resolves keyPrefix to blank; the placeholder must name a non-blank literal prefix"
        );
      }
      String trimmed = resolved.trim();
      if (trimmed.length() >= 2 && trimmed.startsWith("'") && trimmed.endsWith("'")) {
        throw new IllegalStateException(
          owner +
            " on " +
            specific +
            " wraps literal keyPrefix in single quotes (" +
            resolved +
            "); keyPrefix is literal text, not SpEL"
        );
      }
      return resolved;
    }

    private CachePlan.Key key(String raw, String role, boolean resultAllowed, @Nullable String keyPrefix) {
      return CachePlan.Key.of(specific, compiled(raw, role, resultAllowed, false), bindings, role, keyPrefix);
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
