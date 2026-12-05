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
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.spel.standard.SpelExpressionParser;

/**
 * What one annotated method does, resolved once per (method, user class).
 *
 * <p>The three verbs are records because {@code Read}, {@code Write} and {@code Invalidate} are
 * genuinely orthogonal plans. Their hot-path carriers — {@link Key}, {@link Ttl} and
 * {@link Invalidate.Operation} — are single final classes with one exclusive kind each: an L1 hit
 * calls {@code key.resolve}, a dynamic TTL calls {@code evaluate}, and a guard calls
 * {@code evalAdmission}, so one implementation per carrier keeps those call sites monomorphic.
 */
sealed interface CachePlan {
  /** The group's most-specific method: the reflective refresh target and {@code #root.methodName}. */
  Method specific();

  /** The plan's parameter slot table, built once at resolution. */
  ParameterBindings bindings();

  /** Whether any expression evaluated before the body needs an evaluation context. */
  boolean needsPreContext();

  /** Whether any expression evaluated for this plan reads {@code #root}. */
  boolean needsRoot();

  /** Whether the annotated method returns {@link Optional}, so its result must be unwrapped. */
  boolean optional();

  /**
   * Unwraps a method result when the method returns {@link Optional}. One definition for the read,
   * write, invalidate and background-load paths, so they cannot disagree about an empty value.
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
      boolean needsRoot = anyReferencesRoot(key, condition, unless, hardTtl, softTtl);
      boolean softDisabled = softTtl.isDisabled();
      boolean mayArray = bindings.mayContainArray();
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
      boolean needsRoot = anyReferencesRoot(key, condition, unless, hardTtl, softTtl);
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

    /** The write policy: the prebuilt one, else the TTLs evaluated against the post-body context. */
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
      boolean prePhase = false;
      boolean needsRoot = false;
      boolean postPhase = false;
      boolean preContext = false;
      boolean postContext = false;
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
     * One declared removal. Its kind is exclusive, so an operation always names exactly one removal
     * shape: the table-wide clear, one exact key, or an expanded key batch.
     */
    @Slf4j
    static final class Operation {

      /** The removal shape this operation declares. */
      enum Kind {
        ALL,
        SINGLE,
        EACH,
      }

      private static final int MAX_EACH_KEYS = 1024;

      private final int slot;
      private final Kind kind;
      private final Phase phase;
      private final String cache;
      private final @Nullable Key key;
      private final InvalidatePolicy policy;
      private final CompiledExpression condition;
      private final @Nullable KeyEncoding encoding;
      private final @Nullable CompiledExpression expression;

      private Operation(
        int slot,
        Kind kind,
        Phase phase,
        String cache,
        @Nullable Key key,
        InvalidatePolicy policy,
        CompiledExpression condition,
        @Nullable KeyEncoding encoding,
        @Nullable CompiledExpression expression
      ) {
        this.slot = slot;
        this.kind = kind;
        this.phase = phase;
        this.cache = cache;
        this.key = key;
        this.policy = policy;
        this.condition = condition;
        this.encoding = encoding;
        this.expression = expression;
      }

      static Operation single(String cache, Key key, InvalidatePolicy policy, CompiledExpression condition) {
        return create(-1, Kind.SINGLE, cache, key, key.resultDependent(), policy, condition, null, null);
      }

      static Operation eachKey(
        String cache,
        KeyEncoding encoding,
        CompiledExpression expression,
        int slot,
        InvalidatePolicy policy,
        CompiledExpression condition
      ) {
        boolean resultDependent = slot < 0 && expression.referencesResult();
        return create(slot, Kind.EACH, cache, null, resultDependent, policy, condition, encoding, expression);
      }

      static Operation all(String cache, InvalidatePolicy policy, CompiledExpression condition) {
        return create(-1, Kind.ALL, cache, null, false, policy, condition, null, null);
      }

      /**
       * Builds an operation and fixes its execution phase at plan time. Immediate invalidations run
       * before the body. A deferred invalidation runs after the body when its condition or target
       * reads invocation state; otherwise resolution happens before the body and only the apply is
       * deferred. Fixing the phase here keeps the interceptor free of per-call branching.
       */
      private static Operation create(
        int slot,
        Kind kind,
        String cache,
        @Nullable Key key,
        boolean resultDependent,
        InvalidatePolicy policy,
        CompiledExpression condition,
        @Nullable KeyEncoding encoding,
        @Nullable CompiledExpression expression
      ) {
        Phase phase = policy.immediate()
          ? Phase.BEFORE_BODY
          : condition.absent() && !resultDependent
            ? Phase.PRE_RESOLVE_POST_APPLY
            : Phase.AFTER_BODY;
        return new Operation(slot, kind, phase, cache, key, policy, condition, encoding, expression);
      }

      Phase phase() {
        return phase;
      }

      CompiledExpression condition() {
        return condition;
      }

      boolean referencesRoot() {
        return condition.referencesRoot() || kindReferencesRoot();
      }

      private boolean kindReferencesRoot() {
        return switch (kind) {
          case ALL -> false;
          case SINGLE -> key().referencesRoot();
          case EACH -> slot < 0 && expression().referencesRoot();
        };
      }

      boolean needsPreContext() {
        return switch (phase) {
          case BEFORE_BODY -> condition.needsGuardContext() || kindNeedsContext();
          case PRE_RESOLVE_POST_APPLY -> kindNeedsContext();
          case AFTER_BODY -> false;
        };
      }

      boolean needsPostContext() {
        return phase == Phase.AFTER_BODY && (condition.needsGuardContext() || kindNeedsContext());
      }

      private boolean kindNeedsContext() {
        return switch (kind) {
          case ALL -> false;
          case SINGLE -> key().needsContext();
          case EACH -> slot < 0 && expression().needsContext();
        };
      }

      /** Whether the after-body work reads the invocation arguments. */
      boolean readsArgumentsAfterBody() {
        return condition.referencesInvocationContext() || kindReadsArguments();
      }

      private boolean kindReadsArguments() {
        return switch (kind) {
          case ALL -> false;
          case SINGLE -> key().readsArguments();
          case EACH -> slot >= 0 || expression().referencesInvocationContext();
        };
      }

      /**
       * Resolves one phase.
       *
       * @return the resolved target, or {@code null} when nothing is to be removed
       */
      @Nullable
      Object resolve(Method specific, Object[] args, @Nullable ZetaEvaluationContext context, boolean afterBody) {
        return switch (kind) {
          case ALL -> this;
          case SINGLE -> afterBody ? key().resolveOrNull(args, context) : key().resolve(args, context);
          case EACH -> resolveEach(args, specific, afterBody, context);
        };
      }

      private @Nullable Object resolveEach(
        Object[] args,
        Method specific,
        boolean afterBody,
        @Nullable ZetaEvaluationContext context
      ) {
        Object value = slot >= 0 ? (slot < args.length ? args[slot] : null) : expression().getValue(context);
        if (value == null) {
          if (!afterBody) {
            throw new IllegalStateException("cache key '" + expression().raw() + "' resolved to null for " + specific);
          }
          return null;
        }
        List<String> keys = expand(value, specific, encoding());
        return keys.isEmpty() ? null : keys;
      }

      /** Apply one resolved removal. A {@code null} target is no work. */
      void apply(Zeta zeta, @Nullable Object resolved) {
        if (resolved == null) {
          return;
        }
        switch (kind) {
          case ALL -> zeta.clearNamespace(cache, policy);
          case SINGLE -> zeta.invalidate((String) resolved, policy);
          case EACH -> zeta.invalidate(castKeys(resolved), policy);
        }
      }

      /**
       * Apply one resolved removal after the body. A {@code null} target is no work. A caller or
       * configuration rejection propagates like {@code @ZetaPut}'s; a transient engine failure is
       * logged and the committed business result stands.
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

      @SuppressWarnings("unchecked")
      private static List<String> castKeys(Object resolved) {
        return (List<String>) resolved;
      }

      private Key key() {
        return Objects.requireNonNull(key, "a single-key operation carries a key");
      }

      private KeyEncoding encoding() {
        return Objects.requireNonNull(encoding, "an eachKey operation carries an encoding");
      }

      private CompiledExpression expression() {
        return Objects.requireNonNull(expression, "an eachKey operation carries an expression");
      }

      /**
       * Expands an array or iterable target into distinct encoded keys, stopping at
       * {@link #MAX_EACH_KEYS}. Null elements are skipped and insertion order is preserved so the
       * resulting batch is stable. The cap turns an unbounded SpEL result into a fail-fast
       * declaration error instead of a large invalidation burst.
       */
      private static List<String> expand(Object value, Method specific, KeyEncoding encoding) {
        if (value instanceof Iterable<?> iterable) {
          return expandIterable(specific, encoding, iterable);
        }
        if (!value.getClass().isArray()) {
          throw new IllegalStateException("eachKey requires an array or Iterable, got " + value.getClass().getName());
        }
        return expandArray(specific, encoding, value);
      }

      private static List<String> expandIterable(Method specific, KeyEncoding encoding, Iterable<?> iterable) {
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
        addKey(specific, keys, encoding, first);
        while (elements.hasNext()) {
          addKey(specific, keys, encoding, elements.next());
        }
        return List.copyOf(keys);
      }

      private static List<String> expandArray(Method specific, KeyEncoding encoding, Object array) {
        int length = Array.getLength(array);
        if (length == 0) {
          return List.of();
        }
        Object first = Array.get(array, 0);
        if (length == 1) {
          return first == null ? List.of() : List.of(encoding.encodeSingle(first));
        }
        Set<String> keys = new LinkedHashSet<>(CollectionSizing.capacity(Math.min(length, MAX_EACH_KEYS)));
        addKey(specific, keys, encoding, first);
        for (int i = 1; i < length; i++) {
          addKey(specific, keys, encoding, Array.get(array, i));
        }
        return List.copyOf(keys);
      }

      private static void addKey(Method specific, Set<String> keys, KeyEncoding encoding, @Nullable Object element) {
        if (element != null && keys.add(encoding.encodeSingle(element)) && keys.size() > MAX_EACH_KEYS) {
          throw new IllegalStateException(
            "eachKey on " + specific + " expands more than " + MAX_EACH_KEYS + " keys; split the batch"
          );
        }
      }
    }
  }

  private static boolean anyReferencesRoot(
    Key key,
    CompiledExpression condition,
    CompiledExpression unless,
    Ttl hardTtl,
    Ttl softTtl
  ) {
    return (
      condition.referencesRoot() ||
      key.referencesRoot() ||
      unless.referencesRoot() ||
      hardTtl.referencesRoot() ||
      softTtl.referencesRoot()
    );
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
   * The resolved shape of a method's key, in exactly one of four kinds: a fixed physical key, one
   * argument value, the canonical argument-list key, or a SpEL expression. The kind is chosen once
   * at resolution, so a plain hit never reclassifies it.
   */
  final class Key {

    /** The exclusive key shape. */
    enum Kind {
      CONSTANT,
      ARGUMENT,
      ARGUMENTS,
      EXPRESSION,
    }

    private final Kind kind;
    private final Method method;
    private final int argumentIndex;
    private final KeyEncoding encoding;
    private final @Nullable String physicalKey;
    private final CompiledExpression expression;

    private Key(
      Kind kind,
      Method method,
      int argumentIndex,
      KeyEncoding encoding,
      @Nullable String physicalKey,
      CompiledExpression expression
    ) {
      this.kind = kind;
      this.method = method;
      this.argumentIndex = argumentIndex;
      this.encoding = encoding;
      this.physicalKey = physicalKey;
      this.expression = expression;
    }

    Kind kind() {
      return kind;
    }

    /** The physical key of a {@link Kind#CONSTANT} key. */
    String physicalKey() {
      return Objects.requireNonNull(physicalKey, "a constant key carries its physical form");
    }

    /** The zero-based argument slot of an {@link Kind#ARGUMENT} key. */
    int argumentIndex() {
      return argumentIndex;
    }

    /** Whether the key reads the post-body {@code #result}, so it cannot resolve before the body. */
    boolean resultDependent() {
      return kind == Kind.EXPRESSION && expression.referencesResult();
    }

    /** Whether resolution needs a SpEL context. */
    boolean needsContext() {
      return kind == Kind.EXPRESSION && expression.needsContext();
    }

    /** Whether resolving this key reads {@code #root}. */
    boolean referencesRoot() {
      return kind == Kind.EXPRESSION && expression.referencesRoot();
    }

    /** Whether resolving this key reads the invocation arguments. */
    boolean readsArguments() {
      return switch (kind) {
        case CONSTANT -> false;
        case ARGUMENT, ARGUMENTS -> true;
        case EXPRESSION -> expression.referencesInvocationContext();
      };
    }

    /**
     * The physical key, or {@code null} when the selected value is {@code null}.
     *
     * <p>A {@code null} argument yields {@code null} in every shape, including the canonical
     * argument list: the caller decides whether that is fatal (a read) or a no-op (an after-body
     * removal).
     */
    @Nullable
    String resolveOrNull(Object[] args, @Nullable ZetaEvaluationContext context) {
      return switch (kind) {
        case CONSTANT -> physicalKey;
        case ARGUMENT -> resolveArgument(args);
        case ARGUMENTS -> encoding.encodeArgs(args);
        case EXPRESSION -> resolveExpression(context);
      };
    }

    /**
     * The physical key.
     *
     * @throws IllegalStateException when the key resolves to {@code null}
     */
    String resolve(Object[] args, @Nullable ZetaEvaluationContext context) {
      String resolved = resolveOrNull(args, context);
      if (resolved != null) {
        return resolved;
      }
      if (kind == Kind.ARGUMENT && expression.absent()) {
        throw new IllegalStateException(nullArgumentMessage(argumentIndex, method, null));
      }
      if (kind == Kind.ARGUMENTS) {
        for (int i = 0; i < args.length; i++) {
          if (args[i] == null) {
            throw new IllegalStateException(nullArgumentMessage(i, method, expression.raw()));
          }
        }
      }
      throw new IllegalStateException("cache key '" + expression.raw() + "' resolved to null for " + method);
    }

    private @Nullable String resolveArgument(Object[] args) {
      if (argumentIndex >= args.length) {
        return null;
      }
      Object argument = args[argumentIndex];
      return argument == null ? null : encoding.encodeSingle(argument);
    }

    private @Nullable String resolveExpression(@Nullable ZetaEvaluationContext context) {
      Object value = expression.getValue(context);
      return value == null ? null : encoding.encodeSingle(value);
    }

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
      String constantKey = constantKeyOf(method, encoding, compiled);
      if (constantKey != null) {
        return new Key(Kind.CONSTANT, method, -1, encoding, constantKey, CompiledExpression.ABSENT);
      }
      int index = compiled.directArgumentSlot(method, bindings, false);
      if (index >= 0) {
        return new Key(Kind.ARGUMENT, method, index, encoding, null, compiled);
      }
      if (compiled.absent() || compiled.wholeRootArgs()) {
        return new Key(Kind.ARGUMENTS, method, -1, encoding, null, compiled);
      }
      return new Key(Kind.EXPRESSION, method, -1, encoding, null, compiled);
    }

    /**
     * Folds a startup-constant key into its physical form when it needs no invocation state. An
     * absent expression on a no-arg method folds to the namespace default; a pure expression is
     * evaluated once here so a non-encoding or null result fails at startup instead of on the
     * first invocation.
     */
    private static @Nullable String constantKeyOf(Method method, KeyEncoding encoding, CompiledExpression compiled) {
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

    private static String nullArgumentMessage(int index, Method method, @Nullable String raw) {
      String prefix = "null argument " + index + " for " + method + ": ";
      return raw == null
        ? prefix + "pass a non-null argument or declare an explicit key"
        : prefix +
          "key = \"" +
          raw +
          "\" requires every argument to be non-null; pass a non-null argument or declare an expression that tolerates null";
    }
  }

  /**
   * One TTL attribute: a folded millisecond value, or the compiled expression evaluated lazily
   * against the current phase's context.
   *
   * <p>The declaration vocabulary: {@code 0} inherits the configured default, {@code -1} disables
   * a soft window (and inherits a hard one, which has no "off" state), every positive value is used
   * exactly as written, and {@code Long.MAX_VALUE} never expires. Any other negative literal fails
   * resolution; a negative dynamic result fails evaluation. Both rules exist because a silent
   * fallback would turn a mistyped TTL into the configured default.
   */
  final class Ttl implements LongSupplier {

    /** The disable sentinel: a soft window is skipped where allowed, otherwise the default is used. */
    static final long DISABLE = -1L;

    private final long millis;
    private final String role;
    private final Method method;
    private final boolean disableAllowed;
    private final @Nullable CompiledExpression expression;

    private Ttl(
      long millis,
      String role,
      Method method,
      boolean disableAllowed,
      @Nullable CompiledExpression expression
    ) {
      this.millis = millis;
      this.role = role;
      this.method = method;
      this.disableAllowed = disableAllowed;
      this.expression = expression;
    }

    private static Ttl constant(long millis, String role, Method method, boolean disableAllowed) {
      return new Ttl(millis, role, method, disableAllowed, null);
    }

    private static Ttl dynamic(String role, Method method, boolean disableAllowed, CompiledExpression expression) {
      return new Ttl(0L, role, method, disableAllowed, expression);
    }

    boolean isConstant() {
      return expression == null;
    }

    /** Whether evaluating this TTL reads invocation state, so a phase context is required. */
    boolean needsContext() {
      return expression != null && expression.needsContext();
    }

    /** Whether evaluating this TTL reads {@code #root}. */
    boolean referencesRoot() {
      return expression != null && expression.referencesRoot();
    }

    /**
     * Whether this TTL is the constant {@link #DISABLE} sentinel. A dynamic expression may still
     * evaluate to it, so only a folded constant answers {@code true}.
     */
    boolean isDisabled() {
      return expression == null && millis == DISABLE;
    }

    /** Whether this TTL reads {@code #result}. */
    boolean resultDependent() {
      return expression != null && expression.referencesResult();
    }

    /**
     * This TTL as a supplier evaluated without a per-invocation context, or {@code null} when the
     * expression reads invocation state.
     */
    @Nullable
    LongSupplier staticSupplier() {
      return needsContext() ? null : this;
    }

    @Override
    public long getAsLong() {
      return evaluate(null);
    }

    /**
     * Evaluate this TTL against the context of the current phase. A constant returns its folded
     * value without a context; an absent dynamic result clamps to {@code 0} (use the configured
     * default). A negative, floating-point or out-of-range result is a configuration error and is
     * thrown, not silently degraded.
     */
    long evaluate(@Nullable ZetaEvaluationContext context) {
      CompiledExpression expr = expression;
      if (expr == null) {
        return millis;
      }
      Number value = expr.getNumber(context);
      return value == null ? 0L : toMillis(value);
    }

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
      String literal = raw == null ? "" : raw.strip();
      if (literal.isEmpty()) {
        return constant(0L, role, method, disableAllowed);
      }
      Ttl parsedLiteral = tryParseLiteral(role, method, literal, disableAllowed);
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
        return dynamic(role, method, disableAllowed, compiled);
      }
      return constant(fold(role, method, literal, disableAllowed, compiled), role, method, disableAllowed);
    }

    /**
     * Resolves an attribute whose {@code ${...}} placeholder already produced its text.
     *
     * <p>The resolved value is data, not expression source: only an optionally signed integer
     * literal (with an optional {@code L} suffix) is accepted, and anything else fails startup with
     * the role and method. Compiling it instead would let a configuration value such as
     * {@code "1/0"} or {@code "T(java.lang.Runtime)"} run as code the annotation author never wrote.
     */
    static Ttl ofLiteral(String role, @Nullable String raw, Method method, boolean disableAllowed) {
      String literal = raw == null ? "" : raw.strip();
      if (literal.isEmpty()) {
        return constant(0L, role, method, disableAllowed);
      }
      Ttl parsed = tryParseLiteral(role, method, literal, disableAllowed);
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

    /** Parses an optionally signed integer literal with an optional {@code L} suffix. */
    private static @Nullable Ttl tryParseLiteral(String role, Method method, String literal, boolean disableAllowed) {
      String numeric =
        literal.endsWith("L") || literal.endsWith("l") ? literal.substring(0, literal.length() - 1) : literal;
      if (!isDigits(numeric)) {
        return null;
      }
      try {
        return constantOf(Long.parseLong(numeric), role, method, literal, disableAllowed);
      } catch (NumberFormatException overflow) {
        throw new IllegalStateException(
          role + " literal '" + literal + "' on " + method + " exceeds the long range",
          overflow
        );
      }
    }

    /** Evaluates a context-free expression once at resolution so the stored attribute is a constant. */
    private static long fold(
      String role,
      Method method,
      String literal,
      boolean disableAllowed,
      CompiledExpression compiled
    ) {
      try {
        return dynamic(role, method, disableAllowed, compiled).foldValue();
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

    /** Validates and folds a numeric TTL literal. */
    private static Ttl constantOf(long millis, String role, Method method, String literal, boolean disableAllowed) {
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
        return constant(disableAllowed ? DISABLE : 0L, role, method, disableAllowed);
      }
      try {
        CacheEntry.requireEncodableTtl(millis, role);
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException(role + " '" + literal + "' on " + method + " is out of range: " + millis, e);
      }
      return constant(millis, role, method, disableAllowed);
    }

    /**
     * Folds a context-free expression at resolution; a {@code null} result is a declaration error
     * because only a dynamic expression may inherit the default TTL at evaluation time.
     */
    private long foldValue() {
      Number value = Objects.requireNonNull(expression, "only a dynamic TTL folds").getNumber(null);
      if (value == null) {
        throw invalidValue("null", "must be an integral number of milliseconds");
      }
      return toMillis(value);
    }

    /**
     * An integral result must be exactly representable as a {@code long}: a {@code BigInteger} or
     * {@code BigDecimal} outside the range fails instead of wrapping, because a wrapped negative
     * value would either disable a window or throw "must be &gt;= -1" for a value the caller never
     * wrote.
     */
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
