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

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.annotation.support.*;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.PutPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.StalePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.exception.ZetaModeException;
import io.github.hyshmily.zeta.policy.KeyFormat;
import io.github.hyshmily.zeta.util.CollectionSizing;
import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.*;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.spel.standard.SpelExpressionParser;

/**
 * What one annotated method does, resolved once per (method, user class). A sealed hierarchy
 * rather than one record with unused fields: an attribute that cannot apply to a verb is not
 * representable.
 *
 * <p>The plan is the annotation layer's immutable data model. It owns the key shape, the TTL
 * classification and evaluation, and the write policy assembled from the resolved TTLs; the
 * interceptor owns the per-invocation orchestration and the evaluation context.
 */
sealed interface CachePlan {
  /** The group's most-specific method: the reflective refresh target and {@code #root.methodName}. */
  Method specific();

  /** The plan's parameter slot table, built once at resolution. */
  ParameterBindings bindings();

  /**
   * Whether any expression evaluated before the body needs an evaluation context. The interceptor
   * builds a pre-body context only when this is {@code true}, so a plan whose condition and key are
   * plain constants never pays for SpEL setup on the read path.
   *
   * @return {@code true} when a pre-body context must be created
   */
  boolean needsPreContext();

  /**
   * Whether any expression evaluated for this plan reads {@code #root}. When {@code false}, the
   * per-invocation context can skip the root object and its {@link org.springframework.expression.TypedValue}.
   *
   * @return {@code true} when a root object must be built
   */
  boolean needsRoot();

  /** Whether the annotated method returns {@link Optional}, so its result must be unwrapped. */
  boolean optional();

  /**
   * Unwraps a method result when the method returns {@link Optional}. One definition for the read,
   * write, invalidate and background-load paths, so they cannot disagree about an empty value.
   *
   * @param value the returned value, or {@code null}
   * @return the contained value, or {@code null} when absent or empty
   */
  default @Nullable Object unwrapResult(@Nullable Object value) {
    return optional() && value instanceof Optional<?> optional ? optional.orElse(null) : value;
  }

  /**
   * {@code @ZetaCached}. {@code optional} is the one per-call decision resolved at plan time;
   * whether an {@code unless} is declared is a direct field query on the guard itself.
   */
  record Read(
    Method specific,
    ParameterBindings bindings,
    Key key,
    CompiledExpression condition,
    CompiledExpression unless,
    Ttl hardTtl,
    Ttl softTtl,
    @Nullable GetPolicy prebuiltPolicy,
    boolean needsRoot,
    boolean snapshotBeforeGet,
    boolean snapshotOnMiss,
    boolean optional
  ) implements CachePlan {
    /**
     * Builds a read plan and settles its argument-snapshot policy.
     *
     * <p>A soft window may hand the retained loader to a background refresh after the caller
     * returns, so array arguments must be copied before {@code zeta.get} when a soft window can be
     * armed. A constant {@code softTtl = -1} guarantees no refresh, so the copy can wait until a
     * foreground miss and be skipped entirely on a hit. On a miss it still precedes the body: only
     * then can a post-body {@code unless} or dynamic hard TTL read the pre-body array after the body
     * mutated it in place.
     *
     * @param specific        the group's most-specific method
     * @param bindings        the parameter slot table
     * @param key             the resolved key shape
     * @param condition       the admission guard
     * @param unless          the veto guard
     * @param hardTtl         the hard TTL
     * @param softTtl         the soft TTL
     * @param prebuiltPolicy  the constant read policy, or {@code null}
     * @param optional        whether the method returns {@link Optional}
     * @return the read plan
     */
    static Read of(
      Method specific,
      ParameterBindings bindings,
      Key key,
      CompiledExpression condition,
      CompiledExpression unless,
      Ttl hardTtl,
      Ttl softTtl,
      @Nullable GetPolicy prebuiltPolicy,
      boolean optional
    ) {
      boolean needsRoot =
        condition.referencesRoot() ||
        key.referencesRoot() ||
        unless.referencesRoot() ||
        hardTtl.referencesRoot() ||
        softTtl.referencesRoot();
      boolean mayArray = bindings.mayContainArray();
      boolean softDisabled = softTtl.isDisabled();
      boolean snapshotBeforeGet = mayArray && !softDisabled;
      boolean snapshotOnMiss =
        mayArray && softDisabled && (unless.referencesInvocationContext() || hardTtl.needsContext());
      return new Read(
        specific,
        bindings,
        key,
        condition,
        unless,
        hardTtl,
        softTtl,
        prebuiltPolicy,
        needsRoot,
        snapshotBeforeGet,
        snapshotOnMiss,
        optional
      );
    }

    @Override
    public boolean needsPreContext() {
      return condition.needsGuardContext() || key.needsContext();
    }

    boolean hasUnless() {
      return !unless.absent();
    }
  }

  /**
   * {@code @ZetaPut}. {@code cache} is the logical namespace, carried so a failed write reports it
   * without re-deriving it from the key.
   */
  record Write(
    Method specific,
    String cache,
    ParameterBindings bindings,
    Key key,
    CompiledExpression condition,
    CompiledExpression unless,
    Ttl hardTtl,
    Ttl softTtl,
    @Nullable PutPolicy prebuiltPolicy,
    boolean sync,
    boolean needsRoot,
    boolean needsPreContext,
    boolean needsPostContext,
    boolean snapshotBeforeBody,
    boolean optional
  ) implements CachePlan {
    static Write of(
      Method specific,
      String cache,
      ParameterBindings bindings,
      Key key,
      CompiledExpression condition,
      CompiledExpression unless,
      Ttl hardTtl,
      Ttl softTtl,
      boolean sync,
      @Nullable PutPolicy prebuiltPolicy,
      boolean optional
    ) {
      boolean preContext = condition.needsGuardContext() || (!key.resultDependent() && key.needsContext());
      boolean postContext =
        unless.needsGuardContext() || key.resultDependent() || hardTtl.needsContext() || softTtl.needsContext();
      boolean needsRoot =
        condition.referencesRoot() ||
        key.referencesRoot() ||
        unless.referencesRoot() ||
        hardTtl.referencesRoot() ||
        softTtl.referencesRoot();
      boolean snapshotBeforeBody =
        bindings.mayContainArray() &&
        (unless.referencesInvocationContext() ||
          (key.resultDependent() && key.readsArguments()) ||
          hardTtl.needsContext() ||
          softTtl.needsContext());
      return new Write(
        specific,
        cache,
        bindings,
        key,
        condition,
        unless,
        hardTtl,
        softTtl,
        prebuiltPolicy,
        sync,
        needsRoot,
        preContext,
        postContext,
        snapshotBeforeBody,
        optional
      );
    }

    /**
     * The write policy: the prebuilt one, else the TTLs evaluated against the post-body context.
     *
     * @param context the post-body context, or {@code null} when no expression needs one
     * @return the write policy
     */
    PutPolicy policy(@Nullable ZetaEvaluationContext context) {
      if (prebuiltPolicy != null) {
        return prebuiltPolicy;
      }
      return PutPolicy.create(hardTtl.evaluate(context), softTtl.evaluate(context), sync);
    }
  }

  /**
   * {@code @ZetaInvalidate}: every removal declared on one method. Each operation owns its target,
   * condition and policy, so one declaration's skipped condition or empty expansion can neither
   * suppress nor re-resolve another's removal.
   */
  @lombok.extern.slf4j.Slf4j
  record Invalidate(
    Method specific,
    ParameterBindings bindings,
    List<Operation> operations,
    boolean needsRoot,
    boolean needsPreContext,
    boolean needsPostContext,
    boolean hasPrePhase,
    boolean hasPostPhase,
    boolean snapshotBeforeBody,
    boolean optional
  ) implements CachePlan {
    public Invalidate {
      operations = List.copyOf(operations);
    }

    static Invalidate of(Method specific, ParameterBindings bindings, List<Operation> operations, boolean optional) {
      boolean needsRoot = false;
      boolean preContext = false;
      boolean postContext = false;
      boolean prePhase = false;
      boolean postPhase = false;
      boolean postReadsArguments = false;
      for (Operation operation : operations) {
        needsRoot |= operation.referencesRoot();
        preContext |= operation.needsPreContext();
        postContext |= operation.needsPostContext();
        prePhase |= operation.phase() != Phase.AFTER_BODY;
        postPhase |= operation.phase() != Phase.BEFORE_BODY;
        postReadsArguments |= operation.phase() == Phase.AFTER_BODY && operation.readsArgumentsAfterBody();
      }
      return new Invalidate(
        specific,
        bindings,
        operations,
        needsRoot,
        preContext,
        postContext,
        prePhase,
        postPhase,
        postReadsArguments && bindings.mayContainArray(),
        optional
      );
    }

    /** The execution stage of one removal, decided once at resolution. */
    enum Phase {
      /** The condition and target run before the body; the removal is applied immediately. */
      BEFORE_BODY,
      /** The target resolves before the body and the removal is applied after it returns. */
      PRE_RESOLVE_POST_APPLY,
      /** The condition and target resolve after the body, against the one post-body context. */
      AFTER_BODY,
    }

    /**
     * One declared removal. The target is a sealed hierarchy rather than a set of mutually exclusive
     * nullable fields, so an operation always names exactly one removal shape.
     */
    record Operation(String cache, InvalidatePolicy policy, CompiledExpression condition, Phase phase, Target target) {
      static Operation single(String cache, Key key, InvalidatePolicy policy, CompiledExpression condition) {
        return create(cache, policy, condition, new Target.Single(key));
      }

      static Operation eachKey(
        String cache,
        KeyEncoding encoding,
        CompiledExpression expression,
        int slot,
        InvalidatePolicy policy,
        CompiledExpression condition
      ) {
        return create(cache, policy, condition, new Target.Each(encoding, expression, slot));
      }

      static Operation all(String cache, InvalidatePolicy policy, CompiledExpression condition) {
        return create(cache, policy, condition, Target.All.INSTANCE);
      }

      /**
       * Builds an operation and fixes its execution phase at plan time. Immediate invalidations run
       * before the body. A deferred invalidation runs after the body when its condition or target
       * reads invocation state; otherwise resolution happens before the body and only the apply is
       * deferred. Fixing the phase here keeps the interceptor free of per-call branching.
       *
       * @param cache     the logical cache namespace
       * @param policy    the invalidation policy
       * @param condition the guard expression
       * @param target    the removal shape
       * @return the operation with its phase settled
       */
      private static Operation create(
        String cache,
        InvalidatePolicy policy,
        CompiledExpression condition,
        Target target
      ) {
        Phase phase = policy.immediate()
          ? Phase.BEFORE_BODY
          : condition.absent() && !target.resultDependent()
            ? Phase.PRE_RESOLVE_POST_APPLY
            : Phase.AFTER_BODY;
        return new Operation(cache, policy, condition, phase, target);
      }

      boolean referencesRoot() {
        return condition.referencesRoot() || target.referencesRoot();
      }

      boolean needsPreContext() {
        return switch (phase) {
          case BEFORE_BODY -> condition.needsGuardContext() || target.needsContext();
          case PRE_RESOLVE_POST_APPLY -> target.needsContext();
          case AFTER_BODY -> false;
        };
      }

      boolean needsPostContext() {
        return phase == Phase.AFTER_BODY && (condition.needsGuardContext() || target.needsContext());
      }

      /**
       * Whether the after-body work reads the invocation arguments, so the arguments must be copied
       * before the body can rewrite them in place.
       *
       * @return {@code true} when this operation reads an argument after the body returns
       */
      boolean readsArgumentsAfterBody() {
        return condition.referencesInvocationContext() || target.readsArguments();
      }

      /**
       * Resolves one phase.
       *
       * @return the target's resolved form, or {@code null} when nothing is to be removed
       */
      @Nullable
      Object resolve(Method specific, Object[] args, @Nullable ZetaEvaluationContext context, boolean afterBody) {
        return target.resolve(specific, args, context, afterBody);
      }

      /**
       * Apply one resolved removal. A {@code null} target is no work.
       *
       * @param zeta     the cache facade
       * @param resolved the resolved target, or {@code null} when the condition rejected it or the
       *                 target expanded to nothing
       */
      void apply(Zeta zeta, @Nullable Object resolved) {
        if (resolved != null) {
          target.apply(zeta, cache, policy, resolved);
        }
      }

      /**
       * Apply one resolved removal after the body. A {@code null} target is no work. A caller or
       * configuration rejection propagates like {@code @ZetaPut}'s; a transient engine failure is
       * logged and the committed business result stands.
       *
       * @param zeta     the cache facade
       * @param resolved the resolved target, or {@code null} when nothing is to be removed
       */
      void applyAfterBody(Zeta zeta, @Nullable Object resolved) {
        try {
          apply(zeta, resolved);
        } catch (ZetaModeException | IllegalArgumentException e) {
          throw e;
        } catch (RuntimeException e) {
          log.warn("[Zeta] cache invalidation failed for namespace '{}'; the business result is returned", cache, e);
        }
      }

      /** The mutually exclusive removal shapes one declaration can name. */
      sealed interface Target permits Target.All, Target.Single, Target.Each {
        /** Whether the target reads {@code #result}, so its phase cannot precede the body. */
        default boolean resultDependent() {
          return false;
        }

        /** Whether resolving the target reads invocation state. */
        default boolean needsContext() {
          return false;
        }

        /** Whether resolving the target reads {@code #root}. */
        default boolean referencesRoot() {
          return false;
        }

        /**
         * Whether resolving the target reads the invocation arguments.
         *
         * @return {@code true} when the target reads at least one argument
         */
        default boolean readsArguments() {
          return false;
        }

        /**
         * Resolves the removal at one phase.
         *
         * @return the resolved form this target applies, or {@code null} when nothing is to be removed
         */
        @Nullable
        Object resolve(Method specific, Object[] args, @Nullable ZetaEvaluationContext context, boolean afterBody);

        /**
         * Applies one non-null resolved form.
         *
         * @param zeta     the cache facade
         * @param cache    the logical cache namespace
         * @param policy   the invalidation policy
         * @param resolved the form this target's {@code resolve} produced
         */
        void apply(Zeta zeta, String cache, InvalidatePolicy policy, Object resolved);

        /** The table-wide clear: every entry of the namespace. */
        enum All implements Target {
          INSTANCE;

          @Override
          public Object resolve(
            Method specific,
            Object[] args,
            @Nullable ZetaEvaluationContext context,
            boolean afterBody
          ) {
            return this;
          }

          @Override
          public void apply(Zeta zeta, String cache, InvalidatePolicy policy, Object resolved) {
            zeta.clearNamespace(cache, policy);
          }
        }

        /** One exact key resolved from the invocation. */
        record Single(Key key) implements Target {
          @Override
          public boolean resultDependent() {
            return key.resultDependent();
          }

          @Override
          public boolean needsContext() {
            return key.needsContext();
          }

          @Override
          public boolean referencesRoot() {
            return key.referencesRoot();
          }

          @Override
          public boolean readsArguments() {
            return key.readsArguments();
          }

          @Override
          public @Nullable Object resolve(
            Method specific,
            Object[] args,
            @Nullable ZetaEvaluationContext context,
            boolean afterBody
          ) {
            return afterBody ? key.resolveOrNull(args, context) : key.resolve(args, context);
          }

          @Override
          public void apply(Zeta zeta, String cache, InvalidatePolicy policy, Object resolved) {
            zeta.invalidate((String) resolved, policy);
          }
        }

        /** An argument or expression expanded into the keys it names. */
        record Each(KeyEncoding encoding, CompiledExpression expression, int slot) implements Target {
          private static final int MAX_EACH_KEYS = 1024;

          @Override
          public boolean resultDependent() {
            return slot < 0 && expression.referencesResult();
          }

          @Override
          public boolean needsContext() {
            return slot < 0 && expression.needsContext();
          }

          @Override
          public boolean referencesRoot() {
            return slot < 0 && expression.referencesRoot();
          }

          @Override
          public boolean readsArguments() {
            return slot >= 0 || expression.referencesInvocationContext();
          }

          @Override
          public @Nullable Object resolve(
            Method specific,
            Object[] args,
            @Nullable ZetaEvaluationContext context,
            boolean afterBody
          ) {
            Object value = slot >= 0 ? (slot < args.length ? args[slot] : null) : expression.getValue(context);
            if (value == null) {
              if (!afterBody) {
                throw new IllegalStateException(
                  "cache key '" + expression.raw() + "' resolved to null for " + specific
                );
              }
              return null;
            }
            List<String> keys = expand(encoding, value, specific);
            return keys.isEmpty() ? null : keys;
          }

          @Override
          @SuppressWarnings("unchecked")
          public void apply(Zeta zeta, String cache, InvalidatePolicy policy, Object resolved) {
            zeta.invalidate((List<String>) resolved, policy);
          }

          /**
           * Expands an array or iterable target into distinct encoded keys, stopping at
           * {@link #MAX_EACH_KEYS}. Null elements are skipped and insertion order is preserved so the
           * resulting batch is stable. The cap turns an unbounded SpEL result into a fail-fast
           * declaration error instead of a large invalidation burst.
           *
           * <p>An array is read reflectively, one element per removal: this runs once per declared
           * batch invalidation, never on a read path, so the boxing {@link Array#get} charges per
           * element buys one loop over every array shape.
           *
           * @param encoding the namespace encoder
           * @param value    the array or iterable of raw keys
           * @param specific the method named in errors
           * @return the encoded, deduplicated keys
           * @throws IllegalStateException when the value is neither array nor iterable, or exceeds the cap
           */
          private static List<String> expand(KeyEncoding encoding, Object value, Method specific) {
            if (value instanceof Iterable<?> iterable) {
              return expandIterable(encoding, iterable, specific);
            }
            if (!value.getClass().isArray()) {
              throw new IllegalStateException(
                "eachKey requires an array or Iterable, got " + value.getClass().getName()
              );
            }
            return expandArray(encoding, value, specific);
          }

          private static List<String> expandIterable(KeyEncoding encoding, Iterable<?> iterable, Method specific) {
            Iterator<?> elements = iterable.iterator();
            if (!elements.hasNext()) {
              return List.of();
            }
            Object first = elements.next();
            if (!elements.hasNext()) {
              return first == null ? List.of() : List.of(encoding.encodeSingle(first));
            }
            Set<String> keys = new LinkedHashSet<>(
              iterable instanceof Collection<?> collection
                ? CollectionSizing.capacity(Math.min(collection.size(), MAX_EACH_KEYS))
                : 16
            );
            addKey(keys, encoding, first, specific);
            while (elements.hasNext()) {
              addKey(keys, encoding, elements.next(), specific);
            }
            return List.copyOf(keys);
          }

          private static List<String> expandArray(KeyEncoding encoding, Object array, Method specific) {
            int length = Array.getLength(array);
            if (length == 0) {
              return List.of();
            }
            Object first = Array.get(array, 0);
            if (length == 1) {
              return first == null ? List.of() : List.of(encoding.encodeSingle(first));
            }
            Set<String> keys = new LinkedHashSet<>(CollectionSizing.capacity(Math.min(length, MAX_EACH_KEYS)));
            addKey(keys, encoding, first, specific);
            for (int i = 1; i < length; i++) {
              addKey(keys, encoding, Array.get(array, i), specific);
            }
            return List.copyOf(keys);
          }

          /**
           * Adds one expanded key, skipping a null element and failing once the batch exceeds the cap.
           *
           * @param keys     the accumulating distinct keys
           * @param encoding the namespace encoder
           * @param element  the raw element, or {@code null}
           * @param specific the method named in the error
           * @throws IllegalStateException when the batch exceeds {@link #MAX_EACH_KEYS}
           */
          private static void addKey(
            Set<String> keys,
            KeyEncoding encoding,
            @Nullable Object element,
            Method specific
          ) {
            if (element != null && keys.add(encoding.encodeSingle(element)) && keys.size() > MAX_EACH_KEYS) {
              throw tooManyKeys(specific);
            }
          }

          private static IllegalStateException tooManyKeys(Method specific) {
            return new IllegalStateException(
              "eachKey on " + specific + " expands more than " + MAX_EACH_KEYS + " keys; split the batch"
            );
          }
        }
      }
    }
  }

  /**
   * The one read-policy shape every annotation read uses. {@code callerRunsLoader} keeps the
   * elected first-miss leader on the invocation thread, so {@code MethodInvocation.proceed()}
   * preserves the caller's transaction, security context and MDC.
   *
   * <p>A disabled soft window makes the stale policy {@link StalePolicy#RETURN}: the entry is
   * served, but no load is scheduled. {@link StalePolicy#SOFT_REFRESH} would hand this method's
   * loader to the refresh thread, and the method body may depend on the caller's transaction,
   * security context or {@code ThreadLocal} — the exact state a background thread does not have.
   *
   * @param hardTtlMs    the lazy hard TTL override
   * @param softTtlMs    the lazy soft TTL override
   * @param softDisabled whether the declaration disabled the soft window outright
   * @return the read policy
   */
  static GetPolicy readPolicy(LongSupplier hardTtlMs, LongSupplier softTtlMs, boolean softDisabled) {
    return new GetPolicy(
      hardTtlMs,
      softTtlMs,
      softDisabled ? StalePolicy.RETURN : StalePolicy.SOFT_REFRESH,
      true,
      true
    );
  }

  /**
   * The resolved shape of a method's key. Four mutually exclusive forms: a fixed physical key, one
   * argument value, the canonical argument-list key, or a SpEL expression. The shape is chosen once
   * at resolution, so a plain hit never reclassifies it.
   */
  sealed interface Key permits Key.Constant, Key.SingleArgument, Key.DefaultArguments, Key.Expression {
    /**
     * Whether the key reads the post-body {@code #result}. A result-dependent key cannot be resolved
     * before the body, so a deferred removal that uses one runs after the body and against the one
     * post-body context instead of a pre-body snapshot.
     */
    default boolean resultDependent() {
      return false;
    }

    /** Whether resolution needs a SpEL context. */
    default boolean needsContext() {
      return false;
    }

    /** Whether resolving this key reads {@code #root}. */
    default boolean referencesRoot() {
      return false;
    }

    /**
     * Whether resolving this key reads the invocation arguments, so a deferred resolution must see
     * the caller's values rather than an array the method body may have rewritten in place.
     *
     * @return {@code true} when the key reads at least one argument
     */
    default boolean readsArguments() {
      return false;
    }

    /**
     * The physical key, or {@code null} when the selected value is {@code null}.
     *
     * <p>A {@code null} argument yields {@code null} in every shape, including the canonical
     * argument list: the caller decides whether that is fatal (a read) or a no-op (an after-body
     * removal).
     */
    @Nullable
    String resolveOrNull(Object[] args, @Nullable ZetaEvaluationContext context);

    /**
     * The physical key.
     *
     * @throws IllegalStateException when the key resolves to {@code null}
     */
    String resolve(Object[] args, @Nullable ZetaEvaluationContext context);

    static Key of(KeyEncoding encoding, Method method, CompiledExpression compiled, ParameterBindings bindings) {
      if (encoding.format() == KeyFormat.PLAIN && (compiled.absent() || compiled.wholeRootArgs())) {
        throw new IllegalStateException(
          "PLAIN namespace '" +
            encoding.namespace() +
            "' cannot use a default key on " +
            method +
            "; declare one explicit key or use TYPED"
        );
      }
      String constantKey = constantKeyOf(encoding, method, compiled);
      if (constantKey != null) {
        return new Constant(constantKey);
      }
      int index = compiled.directArgumentSlot(method, bindings, false);
      if (index >= 0) {
        return new SingleArgument(encoding, method, index, compiled);
      }
      if (compiled.absent() || compiled.wholeRootArgs()) {
        return new DefaultArguments(encoding, method, compiled);
      }
      return new Expression(encoding, method, compiled);
    }

    /**
     * Folds a startup-constant key into its physical form when it needs no invocation state. An
     * absent expression on a no-arg method folds to the namespace default; a pure expression is
     * evaluated once here so a non-encoding or null result fails at startup instead of on the
     * first invocation.
     *
     * @return the folded key, or {@code null} when the key must be resolved per invocation
     */
    private static @Nullable String constantKeyOf(KeyEncoding encoding, Method method, CompiledExpression compiled) {
      if ((compiled.absent() || compiled.wholeRootArgs()) && method.getParameterCount() == 0) {
        return encoding.encodeArgs(new Object[0]);
      }
      if (!compiled.isPureConstant()) {
        return null;
      }
      Object value;
      try {
        value = compiled.getValue(null);
      } catch (RuntimeException e) {
        throw new IllegalStateException(
          "cache key '" + compiled.raw() + "' on " + method + " cannot be evaluated at startup",
          e
        );
      }
      if (value == null) {
        throw new IllegalStateException("cache key '" + compiled.raw() + "' resolved to null for " + method);
      }
      return encoding.encodeSingle(value);
    }

    private static String nullArgumentMessage(int index, @Nullable String raw, Method method) {
      String prefix = "null argument " + index + " for " + method + ": ";
      return raw == null
        ? prefix + "pass a non-null argument or declare an explicit key"
        : prefix +
          "key = \"" +
          raw +
          "\" requires every argument to be non-null; pass a non-null argument or declare an expression that tolerates null";
    }

    /** A physical key folded once at resolution. */
    record Constant(String physicalKey) implements Key {
      @Override
      public @Nullable String resolveOrNull(Object[] args, @Nullable ZetaEvaluationContext context) {
        return physicalKey;
      }

      @Override
      public String resolve(Object[] args, @Nullable ZetaEvaluationContext context) {
        return physicalKey;
      }
    }

    /** One selected argument, encoded as the namespace's single-value key. */
    record SingleArgument(
      KeyEncoding encoding,
      Method method,
      int argumentIndex,
      CompiledExpression expression
    ) implements Key {
      @Override
      public boolean readsArguments() {
        return true;
      }

      @Override
      public @Nullable String resolveOrNull(Object[] args, @Nullable ZetaEvaluationContext context) {
        if (argumentIndex >= args.length) {
          return null;
        }
        Object argument = args[argumentIndex];
        return argument == null ? null : encoding.encodeSingle(argument);
      }

      @Override
      public String resolve(Object[] args, @Nullable ZetaEvaluationContext context) {
        String resolved = resolveOrNull(args, context);
        if (resolved != null) {
          return resolved;
        }
        if (expression.absent()) {
          throw new IllegalStateException(Key.nullArgumentMessage(argumentIndex, null, method));
        }
        throw new IllegalStateException("cache key '" + expression.raw() + "' resolved to null for " + method);
      }
    }

    /** The canonical argument-list key: every parameter contributes, in order. */
    record DefaultArguments(KeyEncoding encoding, Method method, CompiledExpression expression) implements Key {
      @Override
      public boolean readsArguments() {
        return true;
      }

      @Override
      public @Nullable String resolveOrNull(Object[] args, @Nullable ZetaEvaluationContext context) {
        // One pass encodes the arguments and reports a null top-level element; only the failure
        // path re-scans to name the offending position.
        return encoding.encodeArgs(args);
      }

      @Override
      public String resolve(Object[] args, @Nullable ZetaEvaluationContext context) {
        String resolved = resolveOrNull(args, context);
        if (resolved != null) {
          return resolved;
        }
        for (int i = 0; i < args.length; i++) {
          if (args[i] == null) {
            throw new IllegalStateException(Key.nullArgumentMessage(i, expression.raw(), method));
          }
        }
        throw new IllegalStateException("cache key '" + expression.raw() + "' resolved to null for " + method);
      }
    }

    /** A SpEL expression resolved against the invocation's context. */
    record Expression(KeyEncoding encoding, Method method, CompiledExpression expression) implements Key {
      @Override
      public boolean resultDependent() {
        return expression.referencesResult();
      }

      @Override
      public boolean needsContext() {
        return expression.needsContext();
      }

      @Override
      public boolean referencesRoot() {
        return expression.referencesRoot();
      }

      @Override
      public boolean readsArguments() {
        return expression.referencesInvocationContext();
      }

      @Override
      public @Nullable String resolveOrNull(Object[] args, @Nullable ZetaEvaluationContext context) {
        Object value = expression.getValue(context);
        return value == null ? null : encoding.encodeSingle(value);
      }

      @Override
      public String resolve(Object[] args, @Nullable ZetaEvaluationContext context) {
        String resolved = resolveOrNull(args, context);
        if (resolved != null) {
          return resolved;
        }
        throw new IllegalStateException("cache key '" + expression.raw() + "' resolved to null for " + method);
      }
    }
  }

  /**
   * One TTL attribute. A constant is a folded millisecond value with no expression; a dynamic
   * attribute is the compiled expression evaluated lazily.
   *
   * <p>The declaration vocabulary: {@code 0} inherits the configured default, {@code -1} disables
   * a soft window (and inherits a hard one, which has no "off" state), every positive value is used
   * exactly as written, and {@code Long.MAX_VALUE} never expires. Any other negative literal fails
   * resolution; a negative dynamic result fails evaluation. Both rules exist because a silent
   * fallback would turn a mistyped TTL into the configured default.
   */
  sealed interface Ttl permits Ttl.Constant, Ttl.Dynamic {
    /** The disable sentinel: a soft window is skipped where allowed, otherwise the default is used. */
    long DISABLE = -1L;

    default boolean isConstant() {
      return false;
    }

    /** Whether evaluating this TTL reads invocation state, so a phase context is required. */
    default boolean needsContext() {
      return false;
    }

    /** Whether evaluating this TTL reads {@code #root}. */
    default boolean referencesRoot() {
      return false;
    }

    /**
     * Whether this TTL is the constant {@link #DISABLE} sentinel. A dynamic expression may still
     * evaluate to it, so only a folded constant answers {@code true}.
     *
     * @return {@code true} for a constant {@code -1}
     */
    default boolean isDisabled() {
      return false;
    }

    /** Whether this TTL reads {@code #result}. */
    default boolean resultDependent() {
      return false;
    }

    /**
     * This TTL as a supplier evaluated without a per-invocation context, or {@code null} when the
     * expression reads invocation state. A constant always answers itself, so a plan whose TTLs are
     * context-free can prebuild its policy instead of allocating a context-bound supplier.
     *
     * @return the context-free supplier, or {@code null}
     */
    @Nullable
    LongSupplier staticSupplier();

    /**
     * Evaluate this TTL against the context of the current phase. A constant returns its folded
     * value without a context; an absent dynamic result clamps to {@code 0} (use the configured
     * default). A negative, floating-point or out-of-range result is a configuration error and is
     * thrown, not silently degraded.
     *
     * <p>An integral result must be exactly representable as a {@code long}: a {@code BigInteger} or
     * {@code BigDecimal} outside the range fails instead of wrapping, because a wrapped negative
     * value would either disable a window or throw "must be &gt;= -1" for a value the caller never
     * wrote.
     */
    long evaluate(@Nullable ZetaEvaluationContext context);

    static Ttl of(
      String role,
      @Nullable String raw,
      SpelExpressionParser parser,
      EvaluationContext emptyContext,
      Method method,
      ParameterBindings bindings,
      boolean resultAllowed,
      boolean disableAllowed
    ) {
      String literal = raw == null ? null : raw.strip();
      if (literal == null || literal.isEmpty()) {
        return new Constant(0L);
      }
      Ttl parsedLiteral = tryParseLiteral(role, literal, method, disableAllowed);
      if (parsedLiteral != null) {
        return parsedLiteral;
      }
      CompiledExpression compiled = CompiledExpression.of(
        literal,
        parser,
        emptyContext,
        role,
        method,
        bindings,
        resultAllowed
      );
      if (!compiled.isPureConstant()) {
        return new Dynamic(compiled, role, method, disableAllowed);
      }
      return new Constant(fold(role, literal, method, compiled, disableAllowed));
    }

    /**
     * Resolves an attribute whose {@code ${...}} placeholder already produced its text.
     *
     * <p>The resolved value is data, not expression source: only an optionally signed integer
     * literal (with an optional {@code L} suffix) is accepted, and anything else fails startup with
     * the role and method. Compiling it instead would let a configuration value such as
     * {@code "1/0"} or {@code "T(java.lang.Runtime)"} run as code the annotation author never wrote.
     *
     * @param role           the attribute role for diagnostics
     * @param raw            the resolved text, or {@code null}
     * @param method         the annotated method
     * @param disableAllowed whether {@code -1} keeps its disable meaning
     * @return the constant TTL; {@code 0} when the text is absent
     * @throws IllegalStateException when the text is not an integer millisecond literal
     */
    static Ttl ofLiteral(String role, @Nullable String raw, Method method, boolean disableAllowed) {
      String literal = raw == null ? null : raw.strip();
      if (literal == null || literal.isEmpty()) {
        return new Constant(0L);
      }
      Ttl parsed = tryParseLiteral(role, literal, method, disableAllowed);
      if (parsed != null) {
        return parsed;
      }
      throw new IllegalStateException(
        role +
          " placeholder resolved to '" +
          literal +
          "' on " +
          method +
          ", which is not an integer millisecond literal"
      );
    }

    /**
     * Parses an optionally signed integer literal with an optional {@code L} suffix.
     *
     * @return the constant TTL, or {@code null} when the text is not a numeric literal
     * @throws IllegalStateException when the literal is numeric but outside the {@code long} range
     */
    private static @Nullable Ttl tryParseLiteral(String role, String literal, Method method, boolean disableAllowed) {
      String numeric =
        literal.endsWith("L") || literal.endsWith("l") ? literal.substring(0, literal.length() - 1) : literal;
      if (!isDigits(numeric)) {
        return null;
      }
      try {
        return constant(role, Long.parseLong(numeric), literal, method, disableAllowed);
      } catch (NumberFormatException overflow) {
        throw new IllegalStateException(
          role + " literal '" + literal + "' on " + method + " exceeds the long range",
          overflow
        );
      }
    }

    /**
     * Evaluates a context-free expression once at resolution so the stored attribute is a constant.
     *
     * @param role           the attribute role for diagnostics
     * @param literal        the stripped attribute text
     * @param method         the annotated method
     * @param compiled       the context-free expression
     * @param disableAllowed whether {@code -1} keeps its disable meaning
     * @return the folded millisecond value
     * @throws IllegalStateException if the expression fails or produces an invalid TTL
     */
    private static long fold(
      String role,
      String literal,
      Method method,
      CompiledExpression compiled,
      boolean disableAllowed
    ) {
      try {
        return new Dynamic(compiled, role, method, disableAllowed).foldValue();
      } catch (IllegalStateException invalid) {
        throw invalid;
      } catch (RuntimeException failure) {
        throw new IllegalStateException(
          role + " '" + literal + "' on " + method + " cannot be evaluated at startup",
          failure
        );
      }
    }

    /**
     * Whether text is an optionally signed ASCII integer literal. This distinguishes an
     * out-of-range literal from a SpEL expression when parsing fails, so an oversized number is
     * reported as a range error instead of being compiled as code.
     */
    private static boolean isDigits(String text) {
      int length = text.length();
      if (length == 0) {
        return false;
      }
      int start = (text.charAt(0) == '+' || text.charAt(0) == '-') ? 1 : 0;
      if (start == length) {
        return false;
      }
      for (int i = start; i < length; i++) {
        char ch = text.charAt(i);
        if (ch < '0' || ch > '9') {
          return false;
        }
      }
      return true;
    }

    /**
     * Validates and folds a numeric TTL literal. {@code -1} becomes the inherited value unless the
     * attribute allows a disable sentinel; other negative values are rejected at declaration time.
     * A positive value must fit the packed entry fields, so an unencodable literal is reported
     * where it was written.
     *
     * @param role           the attribute name for errors
     * @param millis         the parsed literal
     * @param literal        the original text for errors
     * @param method         the declaring method for errors
     * @param disableAllowed whether {@code -1} is a valid disable value here
     * @return the constant TTL
     * @throws IllegalStateException for a negative literal below {@code -1} or an out-of-range value
     */
    private static Ttl constant(String role, long millis, String literal, Method method, boolean disableAllowed) {
      if (millis < DISABLE) {
        throw new IllegalStateException(
          role +
            " '" +
            literal +
            "' on " +
            method +
            " is negative; only -1 and >= 0 are accepted (use a long literal such as 2592000000L)"
        );
      }
      if (millis == DISABLE) {
        return new Constant(disableAllowed ? DISABLE : 0L);
      }
      try {
        CacheEntry.requireEncodableTtl(millis, role);
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException(role + " '" + literal + "' on " + method + " is out of range: " + millis, e);
      }
      return new Constant(millis);
    }

    /** A folded millisecond value, resolved once at bean creation. */
    record Constant(long millis) implements Ttl, LongSupplier {
      @Override
      public boolean isConstant() {
        return true;
      }

      @Override
      public boolean isDisabled() {
        return millis == DISABLE;
      }

      @Override
      public @Nullable LongSupplier staticSupplier() {
        return this;
      }

      @Override
      public long getAsLong() {
        return millis;
      }

      @Override
      public long evaluate(@Nullable ZetaEvaluationContext context) {
        return millis;
      }
    }

    /** A compiled expression evaluated lazily against the current phase's context. */
    record Dynamic(
      CompiledExpression expression,
      String role,
      Method method,
      boolean disableAllowed
    ) implements Ttl, LongSupplier {
      @Override
      public boolean needsContext() {
        return expression.needsContext();
      }

      @Override
      public boolean referencesRoot() {
        return expression.referencesRoot();
      }

      @Override
      public boolean resultDependent() {
        return expression.referencesResult();
      }

      @Override
      public @Nullable LongSupplier staticSupplier() {
        return expression.needsContext() ? null : this;
      }

      @Override
      public long getAsLong() {
        return evaluate(null);
      }

      @Override
      public long evaluate(@Nullable ZetaEvaluationContext context) {
        Number value = expression.getNumber(context);
        return value == null ? 0L : toMillis(value);
      }

      /**
       * Folds a context-free expression at resolution; a {@code null} result is a declaration
       * error because only a dynamic expression may inherit the default TTL at evaluation time.
       *
       * @return the folded millisecond value
       */
      long foldValue() {
        Number value = expression.getNumber(null);
        if (value == null) {
          throw invalidValue("null", "must be an integral number of milliseconds");
        }
        return toMillis(value);
      }

      private long toMillis(Number value) {
        long evaluated;
        if (value instanceof Double || value instanceof Float) {
          throw invalidValue(value, "must be an integral number of milliseconds");
        } else if (value instanceof BigInteger integer) {
          try {
            evaluated = integer.longValueExact();
          } catch (ArithmeticException overflow) {
            throw invalidValue(value, "exceeds the long range");
          }
        } else if (value instanceof BigDecimal decimal) {
          try {
            evaluated = decimal.longValueExact();
          } catch (ArithmeticException invalid) {
            throw invalidValue(value, "must be an integral number of milliseconds within the long range");
          }
        } else {
          evaluated = value.longValue();
        }
        if (evaluated == DISABLE) {
          return disableAllowed ? DISABLE : 0L;
        }
        if (evaluated < 0L) {
          throw invalidValue(value, "must be >= -1");
        }
        CacheEntry.requireEncodableTtl(evaluated, role);
        return evaluated;
      }

      private IllegalStateException invalidValue(Object value, String requirement) {
        return new IllegalStateException(
          role + " evaluated to " + value + " for " + method + "; the value " + requirement
        );
      }
    }
  }
}
