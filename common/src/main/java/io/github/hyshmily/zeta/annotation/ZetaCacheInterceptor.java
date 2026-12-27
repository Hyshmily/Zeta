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

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.annotation.support.CompiledExpression;
import io.github.hyshmily.zeta.annotation.support.ParameterBindings;
import io.github.hyshmily.zeta.annotation.support.ZetaEvaluationContext;
import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.executor.TaskErrors;
import java.io.Serial;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.ProxyMethodInvocation;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.AopProxyUtils;

/**
 * The AOP {@link MethodInterceptor} backing {@link ZetaCached}, {@link ZetaPut}, and
 * {@link ZetaInvalidate}. {@link PlanResolver} compiles each method's plan once; on each
 * invocation this interceptor resolves the plan and key, then executes the corresponding operations
 * against {@link HotKeyCache} and the {@link Zeta} facade.
 *
 * <p><b>The method body is the loader.</b> Reads delegate to {@link HotKeyCache#get}, gaining
 * soft-expiry (stale-while-revalidate) and SingleFlight deduplication automatically. Exceptions
 * thrown by the
 * method body propagate through the engine's failure path and are rethrown unchanged to the caller
 * (checked exceptions are wrapped internally and unwrapped on exit).
 *
 * <p><b>Thread contract.</b> {@link MethodInvocation#proceed()} is single-shot and confined to the
 * invocation thread, preserving transactions, security context, and MDC on foreground misses. The
 * invocation chain is released before the foreground call returns so retained refresh tasks never
 * pin the proxy chain. Background refreshes execute via {@link CacheLoader#reload} using reflective
 * invocation; when only a proxy can reach the method body, the refreshing thread's bypass marker
 * prevents the reflective call from re-entering cache reads.
 */
@Internal
public final class ZetaCacheInterceptor implements MethodInterceptor {

  /**
   * Marker for each thread currently running a reflective refresh, keyed by thread identity.
   *
   * <p>A thread-local would charge every reader that sees a refresh in flight somewhere else in the
   * JVM: {@code get()} creates a null-valued map entry for a marker the thread does not own, and
   * {@code remove()} then deletes it. One refresh on a background executor would therefore mutate
   * the {@code ThreadLocalMap} of every request thread for the duration. A map lookup keyed by the
   * current thread touches no per-thread state and leaves nothing behind.
   */
  private static final ConcurrentHashMap<Thread, RefreshBypass> BYPASSES = new ConcurrentHashMap<>(4);

  /**
   * Number of reflective refresh calls currently in flight across all threads. The steady state is
   * {@code 0}, which lets every cache read answer {@link #consumeBypass} without reading the map at
   * all.
   */
  private static final AtomicInteger ACTIVE_BYPASSES = new AtomicInteger();

  private final Zeta zeta;
  /** The L1 engine serving annotated reads (fresh-hit probe and read-through). */
  private final HotKeyCache cache;
  private final PlanResolver resolver;
  /** Optional Spring error listener notified of swallowed background cache failures. */
  private final @Nullable ZetaErrorListener errorListener;

  /**
   * Creates a cache interceptor bound to the given facade, engine and plan resolver without an
   * error listener; transient cache failures are logged at {@code WARN} by {@link TaskErrors}.
   *
   * @param zeta     the cache facade executing write and invalidation verbs
   * @param cache    the L1 engine serving annotated reads
   * @param resolver the plan resolver shared with the advisor
   */
  public ZetaCacheInterceptor(Zeta zeta, HotKeyCache cache, PlanResolver resolver) {
    this(zeta, cache, resolver, null);
  }

  /**
   * Creates a cache interceptor bound to the given facade, engine, plan resolver and error
   * listener.
   *
   * <p>A fresh L1 hit is served by {@link HotKeyCache#getIfFresh(String, boolean)} before the
   * loader exists. Transient failures the interceptor deliberately swallows (a failing write after
   * the body committed, a failing post-body invalidation) are routed to {@code errorListener}
   * through {@link TaskErrors#report(ZetaErrorListener, String, Throwable)}, which logs at
   * {@code WARN} when no listener is configured.
   *
   * @param zeta          the cache facade executing write and invalidation verbs
   * @param cache         the L1 engine serving annotated reads
   * @param resolver      the plan resolver shared with the advisor
   * @param errorListener the composed Spring error listener, or {@code null} to log only
   */
  public ZetaCacheInterceptor(
    Zeta zeta,
    HotKeyCache cache,
    PlanResolver resolver,
    @Nullable ZetaErrorListener errorListener
  ) {
    this.zeta = zeta;
    this.cache = cache;
    this.resolver = resolver;
    this.errorListener = errorListener;
  }

  /**
   * Intercepts a matched method invocation, resolves its {@link CachePlan}, and dispatches the
   * corresponding read, write, or invalidation lifecycle.
   *
   * <p>Plan lookup is tiered by cost: a plain bean resolves in two map reads via its published
   * table without proxy traversal or an intermediate record. A JDK proxy whose receiver already
   * implements the invoked view delegates to that receiver's table, so an ordinary interface-based
   * bean never scans the generated proxy class and never re-resolves the interface outside its
   * implementation. Only a receiver that does not implement the invoked view — a Spring Data
   * repository's base implementation — is answered by the proxy's own table, because the proxy is
   * then the only object that exposes the annotated view.
   *
   * @param invocation the intercepted method invocation
   * @return the cached or freshly computed method result
   * @throws Throwable any exception thrown by the target method or validation layer
   */
  @Override
  public @Nullable Object invoke(@NonNull MethodInvocation invocation) throws Throwable {
    Method method = invocation.getMethod();
    Class<?> declaring = method.getDeclaringClass();
    if (declaring == Object.class) {
      return invocation.proceed();
    }

    Object target = invocation.getThis();
    if (target != null) {
      if (declaring.isInterface() && invocation instanceof ProxyMethodInvocation pm) {
        Object proxy = pm.getProxy();
        Class<?> proxyClass = proxy.getClass();
        // A repository proxy's body implements the parent interface, not the child that carries the
        // verb, so only the proxy exposes the annotated view. The test is whether the receiver
        // implements the most specific view — not whether the proxy exposes a more specific one than
        // the method's declaring interface: an ordinary service implementation behind a JDK proxy
        // implements every view of its chain, so it belongs on the table below even when the method
        // was declared further up the chain. Scanning the generated proxy class there would miss the
        // implementation's own annotation and hand the refresh the proxy instead of the body.
        if (Proxy.isProxyClass(proxyClass)) {
          Class<?> effectiveView = effectiveProxyView(proxyClass, declaring);
          if (!effectiveView.isInstance(target)) {
            CachePlan plan = resolver.lookupPlanForMethod(method, proxyClass);
            if (plan != null) {
              return dispatch(invocation, plan, proxy, effectiveView);
            }
          }
        }
      }

      // A receiver that cannot even be the method's declaring view is a repository-style target, so
      // its own table describes a parent view at best; the proxy path above resolves it.
      if (declaring.isInstance(target)) {
        PlanResolver.PlanTable table = resolver.cachedTable(target.getClass());
        // The published table already knows whether its receiver class is a body or a proxy, so a
        // steady-state hit answers from one boolean instead of classifying the receiver again.
        if (table != null) {
          CachePlan plan = fastPathPlan(table, method, target);
          if (plan != null) {
            return dispatch(invocation, plan, target, table.userClass());
          }
          // A known-empty table is a negative cache for class-declared methods only: it is not proof
          // that an interface view has no plan, so a miss falls through to the proxy tier instead of
          // proceeding.
          if (table.plain() && !declaring.isInterface()) {
            return invocation.proceed();
          }
        }
      }
    }
    ResolvedInvocation resolved = resolveProxyPlan(invocation, method, target);
    CachePlan plan = resolved.plan();
    return plan == null ? invocation.proceed() : dispatch(invocation, plan, resolved.target(), resolved.targetClass());
  }

  private Class<?> effectiveProxyView(Class<?> proxyClass, Class<?> declaring) {
    Class<?>[] views = resolver.proxyBusinessViews(proxyClass);
    Class<?> specificView =
      views.length == 1 && declaring.isAssignableFrom(views[0])
        ? views[0]
        : ProxySupport.mostSpecificInterface(views, declaring);
    return specificView != null ? specificView : declaring;
  }

  private static @Nullable CachePlan fastPathPlan(PlanResolver.PlanTable table, Method method, Object target) {
    if (table.plain()) {
      return table.plans().get(method);
    }
    if (table.userClass().isInterface() && target instanceof Advised && Proxy.isProxyClass(target.getClass())) {
      // Two layers: this invocation's receiver is the inner interface proxy, whose own target is
      // the plain body. Dispatch on the inner proxy so a refresh keeps the query chain it applies.
      CachePlan proxyPlan = table.plans().get(method);
      if (proxyPlan != null) {
        Object inner = AopProxyUtils.getSingletonTarget(target);
        if (inner != null && ProxySupport.isPlain(inner.getClass()) && !table.userClass().isInstance(inner)) {
          return proxyPlan;
        }
      }
    }
    return null;
  }

  /**
   * Returns the invocation arguments, substituting the shared empty array when the invocation
   * reports none.
   */
  private static @Nullable Object[] arguments(MethodInvocation invocation) {
    @Nullable
    Object[] args = invocation.getArguments();
    return args != null ? args : ParameterBindings.EMPTY_ARGS;
  }

  /**
   * Slow-path resolution for proxies or uncached receivers: unwraps nested proxies to the deepest
   * target that still exposes the method's declaring view, determines the authoritative target
   * class, and falls back to the proxy's business interface views when the target only implements a
   * generic parent interface.
   *
   * <p>{@link MethodInvocation#getThis()} reports the target, not the proxy, so a repository's base
   * implementation would lose the query interceptor the caller's chain applies. The refresh
   * therefore uses the proxy whenever the receiver does not implement the declaring view and the
   * invocation reports one that does; the reflective call then arms the cache bypass so that chain
   * runs without re-entering the read advice.
   *
   * <p>When the resolved target class is an interface and the receiver is a JDK proxy, the lookup
   * is keyed on the proxy's own class: that scan registers the view's table under the proxy class,
   * so from the next call on {@link #invoke} answers it from two map reads instead of unwrapping
   * again. A single business interface reuses that interface's table, so the plan instance is the
   * one the interface lookup returns and the refresh bypass keeps its identity check.
   */
  private ResolvedInvocation resolveProxyPlan(MethodInvocation invocation, Method method, @Nullable Object target) {
    Class<?> declaring = method.getDeclaringClass();
    Object proxy = invocation instanceof ProxyMethodInvocation pm ? pm.getProxy() : null;

    Object unwrapped = ProxySupport.unwrap(target, method);
    if (!declaring.isInstance(unwrapped) && declaring.isInstance(proxy)) {
      // Only the proxy exposes the declaring view; keep it as the reflective refresh target.
      unwrapped = proxy;
    }

    Class<?> targetClass = ProxySupport.targetClass(unwrapped, declaring);
    CachePlan plan = resolver.lookupPlanForMethod(
      method,
      unwrapped != null && targetClass.isInterface() && Proxy.isProxyClass(unwrapped.getClass())
        ? unwrapped.getClass()
        : targetClass
    );
    if (plan == null && proxy != null) {
      plan = resolver.lookupPlanForMethod(method, proxy.getClass());
      if (plan != null && proxy instanceof Advised advised) {
        Class<?> view = ProxySupport.mostSpecificInterface(advised.getProxiedInterfaces(), declaring);
        if (view != null) {
          targetClass = view;
          // The plan came from the proxy's table, so the view it describes is the receiver the
          // refresh must use: the raw target implements only a parent view, and its erased body is
          // not the body the caller ran (a repository's base implementation). Invoking it would
          // drop the query, entity graph and lock the proxy chain applies.
          if (!view.isInstance(unwrapped) && view.isInstance(proxy)) {
            unwrapped = proxy;
          }
        }
      }
    }
    return new ResolvedInvocation(plan, unwrapped, targetClass);
  }

  /**
   * Dispatches execution to the handler matching {@code plan}'s concrete verb type.
   */
  private @Nullable Object dispatch(
    MethodInvocation invocation,
    CachePlan plan,
    @Nullable Object target,
    Class<?> targetClass
  ) throws Throwable {
    @Nullable
    Object[] args = arguments(invocation);
    if (plan instanceof CachePlan.Read read) {
      if (consumeBypass(plan, invocation)) {
        // One-shot: a recursive call to the same cached method from the body is a real business
        // read and must not inherit the refresh bypass.
        return invocation.proceed();
      }
      return read(invocation, read, target, targetClass, args);
    }
    if (plan instanceof CachePlan.Write write) {
      return write(invocation, write, target, targetClass, args);
    }
    // CachePlan is sealed to exactly these three records, so the remaining one is the invalidation.
    return invalidate(invocation, (CachePlan.Invalidate) plan, target, targetClass, args);
  }

  /**
   * Executes a {@link CachePlan.Read} by delegating to the L1 engine with the method body wrapped
   * in a {@link ReadLoader}.
   *
   * <p>A fresh L1 hit is answered by {@link HotKeyCache#getIfFresh(String, boolean)} before the
   * loader exists: the hit is the overwhelmingly common case, and a loader and its argument
   * snapshot are only worth building when the body can actually run. The probe records the access
   * like {@code get} does, and answers {@code null} on a miss or a soft-expired entry, which then
   * takes the full path below.
   *
   * <p>Array arguments are snapshotted only when the signature can carry one and only when it can
   * change the answer: a rejected call, a key failure or an all-scalar signature never pays the
   * copy. A plan with a soft window copies before the read, because the retained loader may
   * refresh after the caller returns; a plan whose {@code softTtl = -1} disables every refresh
   * copies on a foreground miss instead. In both cases the condition and the key keep reading the
   * invocation's own arguments — one view for both — while the loader binds the snapshot, so a
   * post-body {@code unless} cannot evaluate the array the body rewrites in place.
   */
  private @Nullable Object read(
    MethodInvocation invocation,
    CachePlan.Read plan,
    @Nullable Object target,
    Class<?> targetClass,
    @Nullable Object[] args
  ) throws Throwable {
    if (plan.returnKind() == CachePlan.ReturnKind.MONO) {
      @Nullable
      Object[] captured = plan.bindings().mayContainArray() ? ParameterBindings.snapshot(args) : args;
      return ReactiveBridge.deferMono(() -> readAsyncStage(invocation, plan, target, targetClass, captured, true));
    }
    if (plan.returnKind() == CachePlan.ReturnKind.COMPLETION_STAGE) {
      return readAsyncStage(invocation, plan, target, targetClass, args, false);
    }
    ZetaEvaluationContext pre = plan.condition().needsGuardContext()
      ? resolver.createContext(plan, target, targetClass, args)
      : null;
    if (!plan.condition().evalAdmission(args, pre)) {
      return invocation.proceed();
    }
    if (pre == null) {
      pre = preContext(plan, target, targetClass, args);
    }
    String key = plan.key().resolve(args, pre);
    Object hit = cache.getIfFresh(key, plan.policy().report());
    if (hit != null) {
      return plan.optional() ? Optional.of(hit) : hit;
    }
    @Nullable
    Object[] view = plan.snapshotBeforeGet() ? ParameterBindings.snapshot(args) : args;
    ReadLoader loader = new ReadLoader(view, plan, targetClass, target, invocation, view == args ? pre : null);
    try {
      Object value = cache.get(key, loader, plan.policy(), plan.fillTtl());
      loader.rethrowForegroundUnlessFailure();
      return plan.optional() ? Optional.ofNullable(value) : value;
    } catch (CheckedBodyFailure failure) {
      throw failure.original();
    } finally {
      loader.release();
    }
  }

  private CompletionStage<@Nullable Object> readAsyncStage(
    MethodInvocation invocation,
    CachePlan.Read plan,
    @Nullable Object target,
    Class<?> targetClass,
    @Nullable Object[] args,
    boolean mono
  ) {
    ZetaEvaluationContext pre;
    String key;
    try {
      pre = plan.condition().needsGuardContext() ? resolver.createContext(plan, target, targetClass, args) : null;
      if (!plan.condition().evalAdmission(args, pre)) {
        return toStage(invocation.proceed(), mono);
      }
      if (pre == null) {
        pre = preContext(plan, target, targetClass, args);
      }
      key = plan.key().resolve(args, pre);
    } catch (Throwable failure) {
      return failedStage(failure);
    }
    Object hit = cache.getIfFresh(key, plan.policy().report());
    if (hit != null) {
      return CompletableFuture.completedFuture(hit);
    }
    @Nullable
    Object[] view = plan.snapshotBeforeGet() ? ParameterBindings.snapshot(args) : args;
    AsyncReadLoader loader = new AsyncReadLoader(
      view,
      plan,
      targetClass,
      target,
      invocation,
      view == args ? pre : null,
      mono
    );
    CompletionStage<@Nullable Object> stage;
    try {
      BiPredicate<String, @Nullable Object> admission = plan.unless().absent() ? null : loader::isCacheable;
      stage = cache.getAsync(key, loader::loadStage, loader::reloadStage, plan.policy(), plan.fillTtl(), admission);
    } catch (Throwable failure) {
      loader.release();
      return failedStage(failure);
    }
    return stage.whenComplete((value, error) -> loader.release());
  }

  private static CompletionStage<@Nullable Object> toStage(@Nullable Object returned, boolean mono) {
    if (returned == null) {
      return CompletableFuture.completedFuture(null);
    }
    return mono ? ReactiveBridge.toCompletionStage(returned) : castStage(returned);
  }

  private static CompletionStage<@Nullable Object> failedStage(Throwable failure) {
    if (failure instanceof Error err) {
      throw err;
    }
    return CompletableFuture.failedFuture(failure);
  }

  @SuppressWarnings("unchecked")
  private static CompletionStage<@Nullable Object> castStage(Object returned) {
    return (CompletionStage<@Nullable Object>) returned;
  }

  /**
   * Executes a {@link CachePlan.Write}: evaluates each declared {@code @ZetaPut} store's own
   * {@code condition} and result-independent key before running the body, runs the body once,
   * then evaluates each store's {@code unless} and writes the resulting value to {@link Zeta#put}
   * in declaration order, and finally runs the removals the same method declared.
   *
   * <p><b>Each write's condition gates only that write.</b> A {@code false} condition skips that
   * store's key resolution and put; other {@code @ZetaPut} declarations and the co-declared
   * removals still run according to their own guards — a write's condition never suppresses a
   * removal. A {@code null} result, a {@code null} key that only resolves after the body, and an
   * {@code unless} veto gate the <em>value only</em>: the body already committed, so the index and
   * list entries the declaration names are stale regardless of whether this call managed to store
   * the new value. Skipping the removals would leave exactly the stale index entry the declaration
   * exists to remove.
   *
   * <p><b>Every pre-body resolution precedes every pre-body apply.</b> A key that does not read
   * {@code #result} is resolved before the body, and a {@code null} one is a declaration error that
   * throws. That resolve happens before the first pre-body removal is applied: applying it first
   * would leave the index entry removed, the body never run and the caller holding an exception —
   * the same half-applied state {@link #invalidate} refuses by resolving every target before
   * applying any.
   *
   * <p><b>A throwing body runs no post-body removal.</b> The invocation propagates the body's
   * exception, so a removal that was only resolved (or applied) before the body is the only one that
   * took effect — deliberately, because the transaction may still roll back everything the body did.
   *
   * <p><b>Failures are independent per declaration.</b> Every admitted write is attempted in
   * declaration order and every post-body removal still runs even if one fails; the first failure
   * is thrown with later ones attached as suppressed. A rejection the caller or the declaration
   * owns — an unresolvable key, an invalid TTL — propagates; a transient engine failure after the
   * method body committed is reported through {@link #errorListener} (or logged at {@code WARN}
   * by {@link TaskErrors}), so the business result is preserved.
   */
  private @Nullable Object write(
    MethodInvocation invocation,
    CachePlan.Write plan,
    @Nullable Object target,
    Class<?> targetClass,
    @Nullable Object[] args
  ) throws Throwable {
    ZetaEvaluationContext pre = preContext(plan, target, targetClass, args);

    List<CachePlan.Write.Store> stores = plan.stores();
    int storeCount = stores.size();
    boolean singleAdmitted = false;
    @Nullable
    String singleKey = null;
    boolean@Nullable [] admitted = null;
    @Nullable
    String@Nullable [] keys = null;
    if (storeCount == 1) {
      CachePlan.Write.Store store = stores.get(0);
      if (store.condition().evalAdmission(args, pre)) {
        singleAdmitted = true;
        if (!store.key().resultDependent()) {
          singleKey = store.key().resolve(args, pre);
        }
      }
    } else {
      admitted = new boolean[storeCount];
      keys = new @Nullable String[storeCount];
      for (int i = 0; i < storeCount; i++) {
        CachePlan.Write.Store store = stores.get(i);
        if (!store.condition().evalAdmission(args, pre)) {
          continue;
        }
        admitted[i] = true;
        if (!store.key().resultDependent()) {
          keys[i] = store.key().resolve(args, pre);
        }
      }
    }

    List<CachePlan.Invalidate.Operation> removals = plan.invalidations();
    @Nullable
    Object@Nullable [] resolvedRemovals = plan.hasPrePhaseInvalidations()
      ? resolveBeforeBody(args, plan.specific(), pre, removals)
      : null;
    applyBeforeBody(removals, resolvedRemovals);

    @Nullable
    Object[] postArgs = plan.snapshotBeforeBody() ? ParameterBindings.snapshot(args) : args;
    ZetaEvaluationContext postBase = postArgs == args ? pre : null;

    Object returned = invocation.proceed();
    Object value = plan.unwrapResult(returned);
    ZetaEvaluationContext post =
      plan.needsPostContext() && (value != null || plan.hasPostPhaseInvalidations())
        ? postContext(plan, postBase, target, targetClass, postArgs, value)
        : null;
    RuntimeException failure = null;
    if (value != null) {
      if (storeCount == 1) {
        if (singleAdmitted) {
          try {
            store(stores.get(0), singleKey, value, postArgs, post);
          } catch (RuntimeException e) {
            failure = recordFailure(failure, e);
          }
        }
      } else {
        for (int i = 0; i < storeCount; i++) {
          if (!Objects.requireNonNull(admitted)[i]) {
            continue;
          }
          try {
            store(stores.get(i), Objects.requireNonNull(keys)[i], value, postArgs, post);
          } catch (RuntimeException e) {
            failure = recordFailure(failure, e);
          }
        }
      }
    }
    if (plan.hasPostPhaseInvalidations()) {
      try {
        applyAfterBody(removals, resolvedRemovals, plan.specific(), postArgs, post);
      } catch (RuntimeException e) {
        failure = recordFailure(failure, e);
      }
    }
    if (failure != null) {
      throw failure;
    }
    return returned;
  }

  /**
   * Writes one declared method result, honoring every value-side gate the declaration carries: a
   * {@code null} result is never cached, {@code unless} may veto the store, and a result-derived
   * key that resolves to {@code null} writes nothing. A key that does not read {@code #result} was
   * already resolved before the body and cannot be {@code null} here — that form throws instead.
   *
   * @param store   one admitted {@code @ZetaPut} declaration
   * @param key     the pre-body key, or {@code null} when the key reads {@code #result}
   * @param value   the unwrapped, non-{@code null} method result
   * @param args    the argument view the post-body expressions read
   * @param context the post-body evaluation context, or {@code null} when nothing needs one
   */
  private void store(
    CachePlan.Write.Store store,
    @Nullable String key,
    Object value,
    @Nullable Object[] args,
    @Nullable ZetaEvaluationContext context
  ) {
    if (store.unless().evalVeto(args, context)) {
      return;
    }
    String resolvedKey = key != null ? key : store.key().resolveOrNull(args, context);
    if (resolvedKey == null) {
      return;
    }

    PutPolicy policy = store.policy(context);
    try {
      zeta.put(resolvedKey, value, policy);
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (RuntimeException e) {
      TaskErrors.report(
        errorListener,
        "cache put failed for key '" + CacheKeysPolicy.formatForLog(resolvedKey) + "'; the business result is returned",
        e
      );
    }
  }

  /**
   * Executes every declared {@link CachePlan.Invalidate.Operation} in its resolved phase.
   *
   * <p>Targets that do not depend on {@code #result} are resolved and validated before running the
   * body so an invalid later declaration cannot leave an earlier pre-body removal applied without
   * the body running. Post-body operations run all remaining entries even if one fails, suppressing
   * secondary failures onto the first thrown exception.
   */
  private @Nullable Object invalidate(
    MethodInvocation invocation,
    CachePlan.Invalidate plan,
    @Nullable Object target,
    Class<?> targetClass,
    @Nullable Object[] args
  ) throws Throwable {
    List<CachePlan.Invalidate.Operation> operations = plan.operations();
    ZetaEvaluationContext pre = preContext(plan, target, targetClass, args);
    @Nullable
    Object@Nullable [] beforeBody = plan.hasPrePhase()
      ? resolveBeforeBody(args, plan.specific(), pre, operations)
      : null;
    applyBeforeBody(operations, beforeBody);

    @Nullable
    Object[] postArgs = plan.snapshotBeforeBody() ? ParameterBindings.snapshot(args) : args;
    ZetaEvaluationContext postBase = postArgs == args ? pre : null;

    Object returned = invocation.proceed();
    if (!plan.hasPostPhase()) {
      return returned;
    }

    ZetaEvaluationContext post = plan.needsPostContext()
      ? postContext(plan, postBase, target, targetClass, postArgs, plan.unwrapResult(returned))
      : null;
    applyAfterBody(operations, beforeBody, plan.specific(), postArgs, post);
    return returned;
  }

  /**
   * Applies every declared removal whose condition and target resolve before the body: the target is
   * already resolved by {@link #resolveBeforeBody}, and only a {@link CachePlan.Invalidate.Phase#BEFORE_BODY}
   * operation executes here — a deferred one only had its target resolved.
   *
   * @param operations the declared removals, in declaration order
   * @param resolved   the pre-body resolutions, or {@code null} when none was needed
   */
  private void applyBeforeBody(List<CachePlan.Invalidate.Operation> operations, @Nullable Object@Nullable [] resolved) {
    if (resolved == null) {
      return;
    }
    for (int i = 0; i < operations.size(); i++) {
      CachePlan.Invalidate.Operation operation = operations.get(i);
      if (operation.phase() == CachePlan.Invalidate.Phase.BEFORE_BODY) {
        operation.apply(zeta, resolved[i]);
      }
    }
  }

  /**
   * Applies every declared removal that still owes work after the body: a pre-resolved target is
   * applied as-is, an after-body one re-resolves its condition and target against the post-body
   * context.
   *
   * <p>Every entry runs even when one fails: the first failure is thrown and the rest are attached to
   * it, so one broken removal cannot silently skip the property clean-up beside it.
   *
   * @param operations the declared removals, in declaration order
   * @param resolved   the pre-body resolutions, or {@code null} when none was needed
   * @param specific   the plan's most-specific method, used to resolve an after-body target
   * @param args       the post-body argument view
   * @param context    the post-body context, or {@code null} when nothing needs one
   */
  private void applyAfterBody(
    List<CachePlan.Invalidate.Operation> operations,
    @Nullable Object@Nullable [] resolved,
    Method specific,
    @Nullable Object[] args,
    @Nullable ZetaEvaluationContext context
  ) {
    RuntimeException failure = null;
    for (int i = 0; i < operations.size(); i++) {
      CachePlan.Invalidate.Operation operation = operations.get(i);
      try {
        switch (operation.phase()) {
          case BEFORE_BODY -> {
            // Already applied before invoking the method body.
          }
          case PRE_RESOLVE_POST_APPLY -> {
            if (resolved != null) {
              applyInvalidationAfterBody(operation, resolved[i]);
            }
          }
          case AFTER_BODY -> {
            if (operation.condition().evalAdmission(args, context)) {
              applyInvalidationAfterBody(operation, operation.resolve(specific, args, context, true));
            }
          }
        }
      } catch (RuntimeException e) {
        failure = recordFailure(failure, e);
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  /**
   * Applies one resolved removal after the body. A {@code null} target is no work. A caller or
   * configuration rejection propagates like {@code @ZetaPut}'s; a transient engine failure is
   * reported through {@link #errorListener} (or logged at {@code WARN} by {@link TaskErrors}) and
   * the committed business result stands.
   */
  private void applyInvalidationAfterBody(CachePlan.Invalidate.Operation operation, @Nullable Object resolved) {
    try {
      operation.apply(zeta, resolved);
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (RuntimeException e) {
      TaskErrors.report(
        errorListener,
        "cache invalidation failed for " + formatResolved(resolved) + "; the business result is returned",
        e
      );
    }
  }

  private static String formatResolved(@Nullable Object resolved) {
    if (resolved instanceof String text) {
      return "'" + CacheKeysPolicy.formatForLog(text) + "'";
    }
    if (resolved instanceof List<?> list) {
      StringBuilder formatted = new StringBuilder("[");
      for (int i = 0; i < list.size(); i++) {
        if (i > 0) {
          formatted.append(", ");
        }
        formatted.append(CacheKeysPolicy.formatForLog(String.valueOf(list.get(i))));
      }
      return formatted.append(']').toString();
    }
    return String.valueOf(resolved);
  }

  private static RuntimeException recordFailure(@Nullable RuntimeException current, RuntimeException next) {
    if (current == null) {
      return next;
    }
    current.addSuppressed(next);
    return current;
  }

  /**
   * Resolves all invalidation targets that can be evaluated prior to executing the method body.
   *
   * <p>A {@code null} entry indicates no pre-resolved work (either because the operation runs after
   * the body, its pre-body condition evaluated to {@code false}, or its key set was empty).
   */
  private @Nullable Object@Nullable [] resolveBeforeBody(
    @Nullable Object[] args,
    Method specific,
    @Nullable ZetaEvaluationContext pre,
    List<CachePlan.Invalidate.Operation> operations
  ) {
    int size = operations.size();
    @Nullable
    Object[] resolved = new @Nullable Object[size];
    for (int i = 0; i < size; i++) {
      CachePlan.Invalidate.Operation operation = operations.get(i);
      if (operation.phase() == CachePlan.Invalidate.Phase.AFTER_BODY) {
        continue;
      }
      if (
        operation.phase() == CachePlan.Invalidate.Phase.BEFORE_BODY && !operation.condition().evalAdmission(args, pre)
      ) {
        continue;
      }
      resolved[i] = operation.resolve(specific, args, pre, false);
    }
    return resolved;
  }

  private @Nullable ZetaEvaluationContext preContext(
    CachePlan plan,
    @Nullable Object target,
    Class<?> targetClass,
    @Nullable Object[] args
  ) {
    return plan.needsPreContext() ? resolver.createContext(plan, target, targetClass, args) : null;
  }

  /**
   * Returns a post-body evaluation context with {@code #result} bound, reusing {@code pre} when
   * available or creating a fresh context otherwise.
   */
  private ZetaEvaluationContext postContext(
    CachePlan plan,
    @Nullable ZetaEvaluationContext pre,
    @Nullable Object target,
    Class<?> targetClass,
    @Nullable Object[] args,
    @Nullable Object result
  ) {
    ZetaEvaluationContext context = pre != null ? pre : resolver.createContext(plan, target, targetClass, args);
    return context.bindResult(result);
  }

  /**
   * Invokes {@code invocable} reflectively on {@code target}, arming a bypass marker when {@code
   * target} is a proxy so cache read advice is skipped for that single call.
   *
   * <p>The marker is keyed by the calling thread, so a read on any other thread can never match it;
   * the process-wide counter only lets those threads skip the map lookup while no refresh is in
   * flight. The previous marker is restored rather than cleared, so a nested refresh of another
   * method keeps the outer bypass alive.
   *
   * @param args      the invocation arguments
   * @param target    the target object (plain bean or proxy)
   * @param plan      the read plan being bypassed
   * @param invocable the accessible reflective method and its packed signature
   * @return the method invocation result
   * @throws Throwable any exception thrown by the underlying method body
   */
  static @Nullable Object invokeBypassingCache(
    @Nullable Object[] args,
    Object target,
    CachePlan plan,
    PlanResolver.InvocableMethod invocable
  ) throws Throwable {
    if (!ProxySupport.isProxy(target)) {
      return invokeReflective(args, target, invocable);
    }
    Thread current = Thread.currentThread();
    RefreshBypass previous = BYPASSES.put(current, new RefreshBypass(target, plan));
    ACTIVE_BYPASSES.incrementAndGet();
    try {
      return invokeReflective(args, target, invocable);
    } finally {
      if (previous == null) {
        BYPASSES.remove(current);
      } else {
        BYPASSES.put(current, previous);
      }
      ACTIVE_BYPASSES.decrementAndGet();
    }
  }

  /**
   * Invokes {@code invocable} with packed arguments and unwraps {@link InvocationTargetException}.
   */
  private static @Nullable Object invokeReflective(
    @Nullable Object[] args,
    Object target,
    PlanResolver.InvocableMethod invocable
  ) throws Throwable {
    try {
      return invocable.method().invoke(target, invocable.packArgs(args));
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause();
      throw cause != null ? cause : e;
    }
  }

  /**
   * Consumes the current thread's bypass marker when this call is the one the marker describes.
   *
   * <p>The counter answers the common case — no reflective refresh anywhere — without touching the
   * map, so a steady-state read stays on the cache path.
   */
  private static boolean consumeBypass(CachePlan plan, MethodInvocation invocation) {
    if (ACTIVE_BYPASSES.get() == 0) {
      return false;
    }
    Thread current = Thread.currentThread();
    RefreshBypass bypass = BYPASSES.get(current);
    if (
      bypass != null &&
      invocation instanceof ProxyMethodInvocation proxyInvocation &&
      bypass.matches(proxyInvocation.getProxy(), plan)
    ) {
      BYPASSES.remove(current);
      return true;
    }
    return false;
  }

  /**
   * Resolved plan, unwrapped target, and authoritative target class for a single invocation.
   *
   * @param plan        the resolved {@link CachePlan}, or {@code null} if uncached
   * @param target      the unwrapped target receiver, or {@code null}
   * @param targetClass the authoritative class for {@code #root.targetClass}
   */
  private record ResolvedInvocation(@Nullable CachePlan plan, @Nullable Object target, Class<?> targetClass) {}

  /**
   * Bypass token pairing a proxied target with the read plan being refreshed, held by the thread
   * executing the refresh.
   *
   * <p>The token is scoped to one target <em>instance</em>: the deepest singleton target behind the
   * proxied receiver, resolved once here. Matching on the target class instead would make every
   * repository proxy (whose ultimate target class is always {@code SimpleJpaRepository}) and every
   * same-class bean candidate for another bean's token, so a co-located advice that reads a sibling
   * bean before this interceptor runs would consume the bypass meant for the original call.
   */
  private static final class RefreshBypass {

    private final Object proxy;
    private final CachePlan plan;
    private final @Nullable Object singletonTarget;

    RefreshBypass(Object proxy, CachePlan plan) {
      this.proxy = proxy;
      this.plan = plan;
      this.singletonTarget = ProxySupport.deepestSingletonTarget(proxy);
    }

    /**
     * Checks whether this bypass token describes the given proxied receiver and cache plan.
     *
     * @param candidate the intercepted proxy instance
     * @param current   the plan resolved for the intercepted call
     * @return {@code true} if the receiver is this token's target and the plan matches
     */
    boolean matches(Object candidate, CachePlan current) {
      return (
        sameTarget(candidate) &&
        (plan == current ||
          PlanResolver.sameMethod(plan.specific(), current.specific(), AopProxyUtils.ultimateTargetClass(candidate)))
      );
    }

    /**
     * Whether {@code candidate} reaches the same target instance this token was armed for.
     *
     * <p>Identity alone is not enough on the proxy side: an outer RefreshScope-style proxy delegates
     * to the inner AOP proxy, so the re-entrant call arrives with the outer instance while this token
     * holds the inner one. Both must therefore resolve to one singleton target. A dynamic target
     * source (RefreshScope replaces the target on refresh) has no instance identity to compare, so
     * only that case falls back to the target class.
     *
     * @param candidate the intercepted proxy instance
     * @return {@code true} if this token may bypass the call
     */
    private boolean sameTarget(Object candidate) {
      if (candidate == proxy) {
        return true;
      }
      Object candidateTarget = ProxySupport.deepestSingletonTarget(candidate);
      if (singletonTarget != null && candidateTarget != null) {
        return singletonTarget == candidateTarget;
      }
      return AopProxyUtils.ultimateTargetClass(candidate) == AopProxyUtils.ultimateTargetClass(proxy);
    }
  }

  /**
   * Stackless unchecked wrapper carrying a checked exception from a method body across the cache
   * engine's unchecked {@link CacheLoader#load} boundary so {@link #read} can rethrow it intact.
   */
  private static final class CheckedBodyFailure extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final Throwable original;

    /**
     * Wraps a checked exception without capturing a redundant stack trace.
     */
    private CheckedBodyFailure(Throwable original) {
      super(null, original, false, false);
      this.original = original;
    }

    private Throwable original() {
      return original;
    }
  }

  /**
   * {@link CacheLoader} bridging one annotated read invocation to the {@link Zeta} engine.
   *
   * <p>The one-shot {@link MethodInvocation} chain may only be claimed once by the foreground
   * invocation thread during {@link #load} and is cleared in {@link #release()} before returning.
   * Background refreshes through {@link #reload} always invoke the target reflectively.
   */
  private final class ReadLoader implements CacheLoader<Object> {

    private final CachePlan.Read plan;
    private final Class<?> targetClass;
    private final @Nullable Object target;
    private @Nullable Object[] args;
    private @Nullable MethodInvocation chain;
    private volatile @Nullable Thread invocationThread;
    private @Nullable ZetaEvaluationContext foregroundContext;
    private @Nullable RuntimeException foregroundUnlessFailure;
    private volatile PlanResolver.@Nullable InvocableMethod invocable;

    /** Creates a loader bound to one foreground read invocation and its snapshotted arguments. */
    private ReadLoader(
      @Nullable Object[] args,
      CachePlan.Read plan,
      Class<?> targetClass,
      @Nullable Object target,
      @Nullable MethodInvocation chain,
      @Nullable ZetaEvaluationContext foregroundContext
    ) {
      this.args = args;
      this.plan = plan;
      this.targetClass = targetClass;
      this.target = target;
      this.chain = chain;
      this.invocationThread = Thread.currentThread();
      this.foregroundContext = foregroundContext;
    }

    /**
     * Executes a foreground cache-miss load, resuming the invocation chain once on the calling
     * thread or falling back to reflective invocation on any other thread.
     *
     * @param key the cache key being loaded
     * @return the loaded value (unwrapped when the method returns {@link Optional})
     * @throws CheckedBodyFailure if the target method throws a checked exception
     */
    @Override
    public @Nullable Object load(String key) {
      MethodInvocation invocation = claimChain();
      if (invocation != null && plan.snapshotOnMiss()) {
        // A hit never reaches this method, so a plan without a soft window pays the copy only when
        // the body can actually run. The copy still precedes proceed(): the body may rewrite the
        // caller's array in place before a post-body unless reads it.
        @Nullable
        Object[] snapshot = ParameterBindings.snapshot(args);
        if (snapshot != args) {
          args = snapshot;
          foregroundContext = null;
        }
      }
      try {
        Object value = invocation != null ? invocation.proceed() : invokeTarget();
        return plan.unwrapResult(value);
      } catch (Error | RuntimeException failure) {
        throw failure;
      } catch (Throwable checked) {
        throw new CheckedBodyFailure(checked);
      }
    }

    /**
     * Executes a background stale-while-revalidate refresh by invoking the target reflectively
     * without touching the one-shot foreground invocation chain.
     *
     * @param key the cache key being refreshed
     * @return the refreshed value (unwrapped when the method returns {@link Optional})
     * @throws IllegalStateException if the target method throws a checked exception
     */
    @Override
    public @Nullable Object reload(String key) {
      try {
        Object value = invokeTarget();
        return plan.unwrapResult(value);
      } catch (Error | RuntimeException failure) {
        throw failure;
      } catch (Throwable checked) {
        throw new IllegalStateException("background refresh failed for " + plan.specific(), checked);
      }
    }

    /**
     * Checks whether a loaded value may be stored in the cache by rejecting {@code null} and
     * evaluating any configured {@code unless} veto expression against {@code #result}.
     *
     * @param key   the cache key the value was loaded for
     * @param value the candidate loaded value
     * @return {@code true} if {@code value} is non-null and not vetoed by {@code unless}
     */
    @Override
    public boolean isCacheable(String key, @Nullable Object value) {
      if (value == null) {
        return false;
      }
      CompiledExpression unless = plan.unless();
      if (unless.absent()) {
        return true;
      }
      try {
        ZetaEvaluationContext context = unless.needsGuardContext() ? evaluationContext().bindResult(value) : null;
        return !unless.evalVeto(args, context);
      } catch (RuntimeException e) {
        if (Thread.currentThread() == invocationThread) {
          foregroundUnlessFailure = e;
        }
        throw e;
      }
    }

    void rethrowForegroundUnlessFailure() {
      if (foregroundUnlessFailure != null) {
        throw foregroundUnlessFailure;
      }
    }

    /**
     * Releases the foreground invocation chain, its shared evaluation context and the owner thread
     * before {@code get} returns. A background refresh keeps only the detached target, method and
     * arguments; clearing these fields prevents a retained task from pinning the AOP proxy, a bound
     * business value, or a caller thread that would otherwise stay reachable for the entry's TTL.
     */
    void release() {
      invocationThread = null;
      chain = null;
      foregroundContext = null;
      foregroundUnlessFailure = null;
    }

    /**
     * Returns the owner thread's evaluation context, creating it on first use. The thread identity
     * is the only guard: it is written once by the constructing thread and cleared by the same
     * thread in {@link #release()}, so another thread can only ever observe the owner or
     * {@code null} — never itself — and builds a stack-local context instead. A retained task
     * therefore cannot pin the invocation's bound result.
     */
    private ZetaEvaluationContext evaluationContext() {
      if (Thread.currentThread() == invocationThread) {
        ZetaEvaluationContext current = foregroundContext;
        if (current == null) {
          current = resolver.createContext(plan, target, targetClass, args);
          foregroundContext = current;
        }
        return current;
      }
      return resolver.createContext(plan, target, targetClass, args);
    }

    /**
     * Claims and clears the one-shot {@link MethodInvocation} if called on the foreground thread.
     */
    private @Nullable MethodInvocation claimChain() {
      if (Thread.currentThread() != invocationThread) {
        return null;
      }
      MethodInvocation invocation = chain;
      chain = null;
      return invocation;
    }

    /**
     * Invokes the underlying target method reflectively while bypassing cache read advice.
     */
    private @Nullable Object invokeTarget() throws Throwable {
      if (target == null) {
        throw new IllegalStateException("cannot refresh " + plan.specific() + ": the invocation has no target object");
      }
      // The retained snapshot is the refresh's only record of the caller's arguments: a body that
      // sorts or overwrites an array in place must receive a copy, or the next refresh loads from
      // the mutated values.
      @Nullable
      Object[] callArgs = plan.bindings().mayContainArray() ? ParameterBindings.snapshot(args) : args;
      PlanResolver.InvocableMethod method = this.invocable;
      if (method == null) {
        method = resolver.targetMethod(plan.specific(), target);
        this.invocable = method;
      }
      return invokeBypassingCache(callArgs, target, plan, method);
    }
  }

  /**
   * Async counterpart of {@link ReadLoader} for {@code CompletionStage}, {@code CompletableFuture},
   * and Reactor {@code Mono} read methods.
   */
  private final class AsyncReadLoader {

    private final boolean mono;
    private final CachePlan.Read plan;
    private final Class<?> targetClass;
    private final @Nullable Object target;
    private @Nullable Object[] args;
    private @Nullable MethodInvocation chain;
    private @Nullable ZetaEvaluationContext foregroundContext;
    private volatile @Nullable Thread invocationThread;
    private volatile PlanResolver.@Nullable InvocableMethod invocable;

    private AsyncReadLoader(
      @Nullable Object[] args,
      CachePlan.Read plan,
      Class<?> targetClass,
      @Nullable Object target,
      @Nullable MethodInvocation chain,
      @Nullable ZetaEvaluationContext foregroundContext,
      boolean mono
    ) {
      this.args = args;
      this.plan = plan;
      this.targetClass = targetClass;
      this.target = target;
      this.chain = chain;
      this.foregroundContext = foregroundContext;
      this.invocationThread = Thread.currentThread();
      this.mono = mono;
    }

    CompletionStage<@Nullable Object> loadStage() {
      MethodInvocation invocation = claimChain();
      if (invocation != null && plan.snapshotOnMiss()) {
        @Nullable
        Object[] snapshot = ParameterBindings.snapshot(args);
        if (snapshot != args) {
          args = snapshot;
          foregroundContext = null;
        }
      }
      try {
        Object returned = invocation != null ? invocation.proceed() : invokeTarget();
        return toStage(returned, mono);
      } catch (Throwable failure) {
        return failedStage(failure);
      }
    }

    CompletionStage<@Nullable Object> reloadStage() {
      try {
        return toStage(invokeTarget(), mono);
      } catch (Throwable failure) {
        return failedStage(failure);
      }
    }

    boolean isCacheable(String key, @Nullable Object value) {
      if (value == null) {
        return false;
      }
      CompiledExpression unless = plan.unless();
      if (unless.absent()) {
        return true;
      }
      ZetaEvaluationContext context = unless.needsGuardContext() ? evaluationContext().bindResult(value) : null;
      return !unless.evalVeto(args, context);
    }

    void release() {
      invocationThread = null;
      chain = null;
      foregroundContext = null;
    }

    private ZetaEvaluationContext evaluationContext() {
      if (Thread.currentThread() == invocationThread) {
        ZetaEvaluationContext current = foregroundContext;
        if (current == null) {
          current = resolver.createContext(plan, target, targetClass, args);
          foregroundContext = current;
        }
        return current;
      }
      return resolver.createContext(plan, target, targetClass, args);
    }

    private @Nullable MethodInvocation claimChain() {
      if (Thread.currentThread() != invocationThread) {
        return null;
      }
      MethodInvocation invocation = chain;
      chain = null;
      return invocation;
    }

    private @Nullable Object invokeTarget() throws Throwable {
      if (target == null) {
        throw new IllegalStateException("cannot refresh " + plan.specific() + ": the invocation has no target object");
      }
      @Nullable
      Object[] callArgs = plan.bindings().mayContainArray() ? ParameterBindings.snapshot(args) : args;
      PlanResolver.InvocableMethod method = this.invocable;
      if (method == null) {
        method = resolver.targetMethod(plan.specific(), target);
        this.invocable = method;
      }
      return invokeBypassingCache(callArgs, target, plan, method);
    }
  }
}
