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
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.KeyTemplate;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.StalePolicy;
import io.github.hyshmily.zeta.util.CollectionSizing;
import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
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
  /** Return-type family resolved once at plan construction. */
  enum ReturnKind {
    PLAIN,
    OPTIONAL,
    COMPLETION_STAGE,
    MONO;

    /** Whether this return kind is asynchronous ({@code CompletionStage} or {@code Mono}). */
    boolean isAsync() {
      return this == COMPLETION_STAGE || this == MONO;
    }
  }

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
   *
   * <p>{@code fillTtl} is the plan's static lifetime declaration (null when both attributes inherit)
   * and {@code policy} the prebuilt constant read options; neither is evaluated per call.
   */
  record Read(
    Method specific,
    ParameterBindings bindings,
    Key key,
    CompiledExpression condition,
    CompiledExpression unless,
    @Nullable TtlDeclaration fillTtl,
    GetPolicy policy,
    boolean needsRoot,
    boolean snapshotBeforeGet,
    boolean snapshotOnMiss,
    ReturnKind returnKind
  ) implements CachePlan {
    @Override
    public boolean optional() {
      return returnKind == ReturnKind.OPTIONAL;
    }

    /** Whether this read method declares an asynchronous return type ({@code CompletionStage} or {@code Mono}). */
    boolean isAsync() {
      return returnKind.isAsync();
    }

    /**
     * Builds a read plan and settles its argument-snapshot policy.
     *
     * <p>A soft window may hand the retained loader to a background refresh after the caller
     * returns, so array arguments must be copied before the read when a soft window can be armed. A
     * constant {@code softTtl = -1} guarantees no refresh, so the copy can wait until a foreground
     * miss and be skipped entirely on a hit. On a miss it still precedes the body: only then can a
     * post-body {@code unless} read the pre-body array after the body mutated it in place.
     *
     * <p>A declared {@code REVALIDATE} on a method whose soft window is a constant {@code -1}
     * cannot be honored: there is no window to be stale against, so the plan refuses it here rather
     * than letting the engine silently degrade it to {@code RETURN} on every read.
     */
    static Read of(
      Method specific,
      ParameterBindings bindings,
      Key key,
      CompiledExpression condition,
      CompiledExpression unless,
      @Nullable TtlDeclaration fillTtl,
      StalePolicy stalePolicy,
      boolean report,
      ReturnKind returnKind
    ) {
      boolean needsRoot = anyReferencesRoot(key, condition, unless);
      boolean softDisabled = fillTtl != null && fillTtl.isSoftDisabled();
      if (softDisabled && stalePolicy == StalePolicy.REVALIDATE) {
        throw new IllegalStateException(
          "@ZetaCached on " +
            specific +
            " declares stalePolicy = REVALIDATE but its soft TTL is disabled (constant \"-1\" or \"off\"); a disabled soft window has nothing to revalidate"
        );
      }
      boolean mayArray = bindings.mayContainArray();
      boolean canBackgroundRefresh = !softDisabled && stalePolicy == StalePolicy.SOFT_REFRESH;
      boolean snapshotBeforeGet = mayArray && canBackgroundRefresh;
      boolean snapshotOnMiss = mayArray && !canBackgroundRefresh && unless.referencesInvocationContext();
      return new Read(
        specific,
        bindings,
        key,
        condition,
        unless,
        fillTtl,
        readPolicy(softDisabled, stalePolicy, report),
        needsRoot,
        snapshotBeforeGet,
        snapshotOnMiss,
        returnKind
      );
    }

    @Override
    public boolean needsPreContext() {
      return condition.needsGuardContext() || key.needsContext();
    }
  }

  /**
   * {@code @ZetaPut} (one or more declarations), optionally with the removals declared alongside
   * them.
   *
   * <p><b>One written value per declaration plus N removals.</b> "Write the primary entry, then
   * drop the index and list entries that now describe a stale set" is one business action, so it
   * is one plan: {@code @ZetaPut(key = "'users:' + #result.id")} may be repeated on one method (and
   * carry any number of {@code @ZetaInvalidate} declarations). Every write declaration is one
   * {@link Store} with its own key, condition, unless, TTLs, sync and immediate flags; the stores
   * execute in declaration order once the body returned. The removals keep their own target,
   * condition and policy — the same {@link Invalidate.Operation} the removal-only plan runs — so
   * one declaration's skipped condition or empty expansion can neither suppress nor re-resolve
   * another's.
   */
  record Write(
    Method specific,
    ParameterBindings bindings,
    List<Store> stores,
    List<Invalidate.Operation> invalidations,
    boolean needsRoot,
    boolean needsPreContext,
    boolean needsPostContext,
    boolean hasPrePhaseInvalidations,
    boolean hasPostPhaseInvalidations,
    boolean snapshotBeforeBody,
    boolean optional
  ) implements CachePlan {
    public Write {
      stores = List.copyOf(stores);
      invalidations = List.copyOf(invalidations);
    }

    /**
     * Builds a write plan holding every declared {@code @ZetaPut}, in declaration order, together
     * with the co-declared removals.
     */
    static Write of(
      Method specific,
      ParameterBindings bindings,
      List<Store> stores,
      List<Invalidate.Operation> invalidations,
      boolean optional
    ) {
      Invalidate.Summary removals = Invalidate.Summary.of(invalidations);
      boolean preContext = removals.needsPreContext();
      boolean postContext = removals.needsPostContext();
      boolean needsRoot = removals.needsRoot();
      boolean postReadsArguments = removals.postReadsArguments();
      for (Store store : stores) {
        preContext |= store.needsPreContext();
        postContext |= store.needsPostContext();
        needsRoot |= store.needsRoot();
        postReadsArguments |= store.postReadsArguments();
      }
      boolean snapshotBeforeBody = bindings.mayContainArray() && postReadsArguments;
      return new Write(
        specific,
        bindings,
        stores,
        invalidations,
        needsRoot,
        preContext,
        postContext,
        removals.hasPrePhase(),
        removals.hasPostPhase(),
        snapshotBeforeBody,
        optional
      );
    }

    /**
     * One declared {@code @ZetaPut}: its key shape, its own condition/unless guards, TTLs, and
     * sync/immediate flags. Derived phase facts are fixed at resolution so the interceptor does not
     * reclassify expressions per call.
     */
    static final class Store {

      private final Key key;
      private final CompiledExpression condition;
      private final CompiledExpression unless;
      private final Ttl hardTtl;
      private final Ttl softTtl;
      private final boolean sync;
      private final boolean immediate;
      private final @Nullable PutPolicy prebuiltPolicy;
      private final boolean needsRoot;
      private final boolean needsPreContext;
      private final boolean needsPostContext;
      private final boolean postReadsArguments;

      private Store(
        Key key,
        CompiledExpression condition,
        CompiledExpression unless,
        Ttl hardTtl,
        Ttl softTtl,
        boolean sync,
        boolean immediate
      ) {
        this.key = key;
        this.condition = condition;
        this.unless = unless;
        this.hardTtl = hardTtl;
        this.softTtl = softTtl;
        this.sync = sync;
        this.immediate = immediate;
        this.prebuiltPolicy =
          hardTtl.isConstant() && softTtl.isConstant()
            ? PutPolicy.fromDeclared(hardTtl.evaluate(null), softTtl.evaluate(null), sync, immediate)
            : null;
        this.needsRoot = anyReferencesRoot(key, condition, unless, hardTtl, softTtl);
        this.needsPreContext = condition.needsGuardContext() || (!key.resultDependent() && key.needsContext());
        this.needsPostContext =
          unless.needsGuardContext() || key.resultDependent() || hardTtl.needsContext() || softTtl.needsContext();
        this.postReadsArguments =
          unless.referencesInvocationContext() ||
          (key.resultDependent() && key.readsArguments()) ||
          hardTtl.referencesInvocationContext() ||
          softTtl.referencesInvocationContext();
      }

      static Store of(
        Key key,
        CompiledExpression condition,
        CompiledExpression unless,
        Ttl hardTtl,
        Ttl softTtl,
        boolean sync,
        boolean immediate
      ) {
        return new Store(key, condition, unless, hardTtl, softTtl, sync, immediate);
      }

      Key key() {
        return key;
      }

      CompiledExpression condition() {
        return condition;
      }

      CompiledExpression unless() {
        return unless;
      }

      boolean needsRoot() {
        return needsRoot;
      }

      boolean needsPreContext() {
        return needsPreContext;
      }

      boolean needsPostContext() {
        return needsPostContext;
      }

      boolean postReadsArguments() {
        return postReadsArguments;
      }

      /** The write policy: the prebuilt one, else the TTLs evaluated against the post-body context. */
      PutPolicy policy(@Nullable ZetaEvaluationContext context) {
        if (prebuiltPolicy != null) {
          return prebuiltPolicy;
        }
        return PutPolicy.fromDeclared(hardTtl.evaluate(context), softTtl.evaluate(context), sync, immediate);
      }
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
      Summary summary = Summary.of(operations);
      return new Invalidate(
        specific,
        bindings,
        operations,
        summary.needsRoot(),
        summary.needsPreContext(),
        summary.needsPostContext(),
        summary.hasPrePhase(),
        summary.hasPostPhase(),
        summary.postReadsArguments() && bindings.mayContainArray(),
        optional
      );
    }

    /** Shared phase and context summary across a list of invalidation operations. */
    record Summary(
      boolean needsRoot,
      boolean needsPreContext,
      boolean needsPostContext,
      boolean hasPrePhase,
      boolean hasPostPhase,
      boolean postReadsArguments
    ) {
      private static final Summary EMPTY = new Summary(false, false, false, false, false, false);

      static Summary of(List<Operation> operations) {
        if (operations.isEmpty()) {
          return EMPTY;
        }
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
        return new Summary(needsRoot, preContext, postContext, prePhase, postPhase, postReadsArguments);
      }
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
     * shape: one prefix's whole family, one exact key, or a key batch ({@code keys}).
     */
    static final class Operation {

      /** The removal shape this operation declares. */
      enum Kind {
        PREFIX,
        SINGLE,
        KEYS,
      }

      private static final int MAX_KEYS = 1024;

      private final int slot;
      private final Kind kind;
      private final Phase phase;
      private final @Nullable Key target;
      private final InvalidatePolicy policy;
      private final CompiledExpression condition;
      private final @Nullable CompiledExpression expression;
      private final boolean resultDependent;
      private final @Nullable String keyPrefix;

      private Operation(
        int slot,
        Kind kind,
        Phase phase,
        @Nullable Key target,
        InvalidatePolicy policy,
        CompiledExpression condition,
        @Nullable CompiledExpression expression,
        boolean resultDependent,
        @Nullable String keyPrefix
      ) {
        this.slot = slot;
        this.kind = kind;
        this.phase = phase;
        this.target = target;
        this.policy = policy;
        this.condition = condition;
        this.expression = expression;
        this.resultDependent = resultDependent;
        this.keyPrefix = keyPrefix;
      }

      static Operation single(
        Key key,
        InvalidatePolicy policy,
        CompiledExpression condition,
        boolean beforeInvocation
      ) {
        return create(-1, Kind.SINGLE, key.resultDependent(), policy, condition, key, null, null, beforeInvocation);
      }

      static Operation prefix(
        Key prefix,
        InvalidatePolicy policy,
        CompiledExpression condition,
        boolean beforeInvocation
      ) {
        return create(
          -1,
          Kind.PREFIX,
          prefix.resultDependent(),
          policy,
          condition,
          prefix,
          null,
          null,
          beforeInvocation
        );
      }

      /**
       * Builds a batch operation; {@code keyPrefix} (when non-null and non-empty) is prepended
       * verbatim to every expanded key.
       */
      static Operation keys(
        CompiledExpression expression,
        int slot,
        InvalidatePolicy policy,
        CompiledExpression condition,
        @Nullable String keyPrefix,
        boolean beforeInvocation
      ) {
        boolean resultDependent = slot < 0 && expression.referencesResult();
        String prefix = keyPrefix == null || keyPrefix.isEmpty() ? null : keyPrefix;
        return create(slot, Kind.KEYS, resultDependent, policy, condition, null, expression, prefix, beforeInvocation);
      }

      /**
       * Builds an operation and fixes its execution phase at plan time. Pre-invocation removals run
       * before the body. A post-invocation removal runs after the body when its condition or target
       * reads invocation state; otherwise resolution happens before the body and only the apply is
       * deferred. {@code policy.isImmediate()} controls only transaction {@code afterCommit}
       * deferral, never the phase relative to the method body. Fixing the phase here keeps the
       * interceptor free of per-call branching.
       *
       * <p>{@code resultDependent} is the null-key tolerance fact, fixed from the target
       * expression: only a target that reads {@code #result} may resolve to {@code null} and skip;
       * every other target treats a {@code null} resolution as a declaration error when its
       * removal would run, whether or not a condition is present.
       */
      private static Operation create(
        int slot,
        Kind kind,
        boolean resultDependent,
        InvalidatePolicy policy,
        CompiledExpression condition,
        @Nullable Key target,
        @Nullable CompiledExpression expression,
        @Nullable String keyPrefix,
        boolean beforeInvocation
      ) {
        Phase phase = beforeInvocation
          ? Phase.BEFORE_BODY
          : condition.absent() && !resultDependent
            ? Phase.PRE_RESOLVE_POST_APPLY
            : Phase.AFTER_BODY;
        return new Operation(slot, kind, phase, target, policy, condition, expression, resultDependent, keyPrefix);
      }

      Phase phase() {
        return phase;
      }

      CompiledExpression condition() {
        return condition;
      }

      /** Proven non-blank leading literal for this removal target, or {@code null} if unbounded. */
      @Nullable
      String leadingLiteral() {
        return switch (kind) {
          case PREFIX, SINGLE -> target().leadingLiteral();
          case KEYS -> keyPrefix == null || keyPrefix.isBlank() ? null : keyPrefix;
        };
      }

      boolean referencesRoot() {
        return condition.referencesRoot() || kindReferencesRoot();
      }

      private boolean kindReferencesRoot() {
        return switch (kind) {
          case PREFIX, SINGLE -> target().referencesRoot();
          case KEYS -> slot < 0 && expression().referencesRoot();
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
          case PREFIX, SINGLE -> target().needsContext();
          case KEYS -> slot < 0 && expression().needsContext();
        };
      }

      /** Whether the after-body work reads the invocation arguments. */
      boolean readsArgumentsAfterBody() {
        return condition.referencesInvocationContext() || kindReadsArguments();
      }

      private boolean kindReadsArguments() {
        return switch (kind) {
          case PREFIX, SINGLE -> target().readsArguments();
          case KEYS -> slot >= 0 || expression().referencesInvocationContext();
        };
      }

      /**
       * Resolves one phase.
       *
       * <p>A {@code null} resolved key fails fast unless the target expression reads
       * {@code #result}: adding a condition must never flip a null-key mistake into a silent
       * no-op.
       *
       * @return the resolved target, or {@code null} when nothing is to be removed
       */
      @Nullable
      Object resolve(
        Method specific,
        @Nullable Object[] args,
        @Nullable ZetaEvaluationContext context,
        boolean afterBody
      ) {
        return switch (kind) {
          case PREFIX, SINGLE -> afterBody && resultDependent
            ? target().resolveOrNull(args, context)
            : target().resolve(args, context);
          case KEYS -> resolveKeys(args, specific, afterBody, context);
        };
      }

      private @Nullable Object resolveKeys(
        @Nullable Object[] args,
        Method specific,
        boolean afterBody,
        @Nullable ZetaEvaluationContext context
      ) {
        Object value = slot >= 0 ? args[slot] : expression().getValue(context);
        if (value == null) {
          if (!afterBody || !resultDependent) {
            throw nullKeyException(expression(), specific, "cache keys");
          }
          return null;
        }
        List<String> keys = expand(value, specific, keyPrefix);
        return keys.isEmpty() ? null : keys;
      }

      /** Apply one resolved removal. A {@code null} target is no work. */
      void apply(Zeta zeta, @Nullable Object resolved) {
        if (resolved == null) {
          return;
        }
        switch (kind) {
          case PREFIX -> zeta.invalidatePrefix((String) resolved, policy);
          case SINGLE -> zeta.invalidate((String) resolved, policy);
          case KEYS -> zeta.invalidateAll(castKeys(resolved), policy);
        }
      }

      @SuppressWarnings("unchecked")
      private static List<String> castKeys(Object resolved) {
        return (List<String>) resolved;
      }

      private Key target() {
        return Objects.requireNonNull(target, "a single-target operation carries its key");
      }

      private CompiledExpression expression() {
        return Objects.requireNonNull(expression, "a keys operation carries an expression");
      }

      /**
       * Expands an array or iterable target into distinct keys, stopping at {@link #MAX_KEYS}.
       * Null elements are skipped and insertion order is preserved so the resulting batch is stable.
       * The cap turns an unbounded SpEL result into a fail-fast declaration error instead of a large
       * invalidation burst. A non-null {@code keyPrefix} is prepended verbatim to each key.
       */
      private static List<String> expand(Object value, Method specific, @Nullable String keyPrefix) {
        if (value instanceof Iterable<?> iterable) {
          return expandIterable(specific, iterable, keyPrefix);
        }
        if (!value.getClass().isArray()) {
          throw new IllegalStateException("keys requires an array or Iterable, got " + value.getClass().getName());
        }
        return expandArray(specific, value, keyPrefix);
      }

      private static List<String> expandIterable(Method specific, Iterable<?> iterable, @Nullable String keyPrefix) {
        Iterator<?> elements = iterable.iterator();
        if (!elements.hasNext()) {
          return List.of();
        }
        Object first = elements.next();
        if (!elements.hasNext()) {
          String key = stringifyPrefixed(first, specific, keyPrefix);
          return key == null ? List.of() : List.of(key);
        }
        Set<String> keys = new LinkedHashSet<>(
          iterable instanceof Collection<?> collection
            ? CollectionSizing.capacity(Math.min(collection.size(), MAX_KEYS))
            : 16
        );
        addKey(specific, keys, first, keyPrefix);
        while (elements.hasNext()) {
          addKey(specific, keys, elements.next(), keyPrefix);
        }
        return List.copyOf(keys);
      }

      private static List<String> expandArray(Method specific, Object array, @Nullable String keyPrefix) {
        int length = Array.getLength(array);
        if (length == 0) {
          return List.of();
        }
        Object first = Array.get(array, 0);
        if (length == 1) {
          String key = stringifyPrefixed(first, specific, keyPrefix);
          return key == null ? List.of() : List.of(key);
        }
        Set<String> keys = new LinkedHashSet<>(CollectionSizing.capacity(Math.min(length, MAX_KEYS)));
        addKey(specific, keys, first, keyPrefix);
        for (int i = 1; i < length; i++) {
          addKey(specific, keys, Array.get(array, i), keyPrefix);
        }
        return List.copyOf(keys);
      }

      private static void addKey(
        Method specific,
        Set<String> keys,
        @Nullable Object element,
        @Nullable String keyPrefix
      ) {
        String key = stringifyPrefixed(element, specific, keyPrefix);
        if (key != null && keys.add(key) && keys.size() > MAX_KEYS) {
          throw new IllegalStateException(
            "keys on " + specific + " expands more than " + MAX_KEYS + " keys; split the batch"
          );
        }
      }

      /** Converts one batch element to its key and prepends the declared literal prefix when any. */
      private static @Nullable String stringifyPrefixed(
        @Nullable Object element,
        Method specific,
        @Nullable String keyPrefix
      ) {
        String key = stringifyKey(element, specific);
        return key == null || keyPrefix == null ? key : keyPrefix + key;
      }
    }
  }

  /**
   * Converts one expression result into a cache key.
   *
   * <p><b>One rule, deliberately narrow.</b> A {@code String} is the key as written; any other
   * non-null scalar is converted with {@link String#valueOf(Object)}, so {@code "#id"} on a
   * {@code Long} addresses {@code "42"} and nothing else — no type tag, no length prefix, hence
   * {@code 42L} and {@code Integer.valueOf(42)} share one entry, which is exactly what a flat key
   * space means.
   *
   * <p><b>A container is refused.</b> An array, a {@code Collection} or a {@code Map} stringifies
   * to an identity hash ({@code [I@1a2b3c}), which is never a key anyone meant and changes every
   * run. Failing names the declaration instead of writing an entry no later read can find.
   *
   * @param value  the expression result, or {@code null}
   * @param method the method whose declaration produced it, for the error message
   * @return the key, or {@code null} when the result was {@code null}
   * @throws IllegalStateException when the result is blank or a container
   */
  static @Nullable String stringifyKey(@Nullable Object value, Method method) {
    return stringifyKey(value, method, "cache key");
  }

  private static @Nullable String stringifyKey(@Nullable Object value, Method method, String role) {
    if (value == null) {
      return null;
    }
    if (KeyTemplate.isContainer(value)) {
      throw containerKeyException(role, method, value);
    }
    String text = value instanceof String string ? string : String.valueOf(value);
    if (text.isBlank()) {
      throw blankKeyException(role, method);
    }
    return text;
  }

  private static IllegalStateException containerKeyException(String role, Method method, Object value) {
    return new IllegalStateException(
      role +
        " on " +
        method +
        " resolved to a container (" +
        value.getClass().getName() +
        "); build an explicit String key in SpEL"
    );
  }

  private static IllegalStateException blankKeyException(String role, Method method) {
    return new IllegalStateException(role + " resolved to a blank string for " + method);
  }

  private static IllegalStateException nullKeyException(CompiledExpression expression, Method method, String role) {
    return new IllegalStateException(role + " '" + expression.raw() + "' resolved to null for " + method);
  }

  private static boolean anyReferencesRoot(Key key, CompiledExpression condition, CompiledExpression unless) {
    return condition.referencesRoot() || key.referencesRoot() || unless.referencesRoot();
  }

  private static boolean anyReferencesRoot(
    Key key,
    CompiledExpression condition,
    CompiledExpression unless,
    Ttl hardTtl,
    Ttl softTtl
  ) {
    return anyReferencesRoot(key, condition, unless) || hardTtl.referencesRoot() || softTtl.referencesRoot();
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
   * A caller-declared {@code REVALIDATE} on a disabled window is refused when the plan is built
   * ({@link Read#of}), so this method never has to arbitrate it.
   *
   * @param softDisabled whether the declaration disables the soft window outright
   * @param stalePolicy  the declared stale-entry policy
   * @param report       whether reads feed the Worker detection plane
   * @return the read policy
   */
  static GetPolicy readPolicy(boolean softDisabled, StalePolicy stalePolicy, boolean report) {
    return GetPolicy.defaults()
      .withStalePolicy(softDisabled ? StalePolicy.RETURN : stalePolicy)
      .withReport(report)
      .withCallerRunsLoader(true);
  }

  /**
   * A method's key in one exclusive shape: a startup constant, a compiled {@link KeyTemplate}, a
   * zero-SpEL string-concat chain, a bare argument slot ({@code key = "#p0"}), or a general SpEL
   * expression. The shape is chosen once so steady-state hits never reclassify it.
   */
  final class Key {

    private final int slot;
    private final String role;
    private final Method method;
    private final @Nullable Concat concat;
    private final @Nullable String constant;
    private final @Nullable String keyPrefix;
    private final CompiledExpression expression;
    private final @Nullable KeyTemplate template;

    private Key(
      Method method,
      String role,
      @Nullable String constant,
      @Nullable KeyTemplate template,
      @Nullable Concat concat,
      @Nullable String keyPrefix,
      int slot,
      CompiledExpression expression
    ) {
      this.slot = slot;
      this.role = role;
      this.method = method;
      this.concat = concat;
      this.constant = constant;
      this.keyPrefix = keyPrefix;
      this.expression = expression;
      this.template = template;
    }

    private record Concat(
      String[] literals,
      int[] slots,
      boolean @Nullable [] canBeContainer,
      int capacity,
      int prefixLength,
      boolean checkBlank
    ) {
      static Concat of(CompiledExpression.ConcatTemplate compiled, @Nullable String keyPrefix) {
        String[] rawLiterals = compiled.literals();
        // Any non-blank literal segment from the SpEL expression guarantees the formatted key
        // (after keyPrefix) is never blank, letting steady-state hits skip the whitespace scan.
        boolean checkBlank = true;
        int capacity = compiled.slots().length * 8;
        for (String literal : rawLiterals) {
          capacity += literal.length();
          if (checkBlank && !literal.isBlank()) {
            checkBlank = false;
          }
        }

        String[] literals = rawLiterals;
        int prefixLength = 0;
        if (keyPrefix != null) {
          literals = rawLiterals.clone();
          literals[0] = keyPrefix + literals[0];
          prefixLength = keyPrefix.length();
          capacity += prefixLength;
        }
        return new Concat(literals, compiled.slots(), compiled.canBeContainer(), capacity, prefixLength, checkBlank);
      }
    }

    private boolean isSpel() {
      return slot < 0 && template == null && concat == null;
    }

    /** Whether this key folded to a startup constant independent of any invocation argument. */
    boolean isConstant() {
      return constant != null;
    }

    /** Whether the key reads the post-body {@code #result}, so it cannot resolve before the body. */
    boolean resultDependent() {
      return isSpel() && expression.referencesResult();
    }

    /** Whether resolution needs a SpEL context. */
    boolean needsContext() {
      return isSpel() && expression.needsContext();
    }

    /** Whether resolving this key reads {@code #root}. */
    boolean referencesRoot() {
      return isSpel() && expression.referencesRoot();
    }

    /** Whether resolving this key references a Spring bean ({@code @beanName}). */
    boolean referencesBean() {
      return isSpel() && expression.referencesBean();
    }

    /** Whether resolving this key reads the invocation arguments. */
    boolean readsArguments() {
      return !isSpel() || expression.referencesInvocationContext();
    }

    /** Proven non-blank leading literal produced by this key, or {@code null} if unbounded. */
    @Nullable
    String leadingLiteral() {
      if (constant != null) {
        return constant;
      }
      if (template != null) {
        String literal = template.leadingLiteral();
        return literal.isBlank() ? null : literal;
      }
      if (concat != null) {
        String first = concat.literals()[0];
        return first.isBlank() ? null : first;
      }
      String exprPrefix = expression.leadingStringLiteral();
      if (keyPrefix != null) {
        String combined = exprPrefix == null ? keyPrefix : keyPrefix + exprPrefix;
        return combined.isBlank() ? null : combined;
      }
      return exprPrefix;
    }

    /**
     * The key, or {@code null} when the expression resolved to {@code null}.
     *
     * <p>A {@code null} expression result yields {@code null} for direct-slot and general SpEL
     * shapes; the caller decides whether that is fatal or a no-op. Template and concat shapes fail
     * fast on any {@code null} slot. A literal {@link #keyPrefix} is prepended only to a
     * non-{@code null} key.
     */
    @Nullable
    String resolveOrNull(@Nullable Object[] args, @Nullable ZetaEvaluationContext context) {
      if (constant != null) {
        return constant;
      }
      if (template != null) {
        return template.format(args, method, role);
      }
      if (concat != null) {
        return formatConcat(args, concat);
      }
      Object value = slot >= 0 ? args[slot] : expression.getValue(context);
      String text = stringifyKey(value, method, role);
      return text == null || keyPrefix == null ? text : keyPrefix + text;
    }

    private String formatConcat(@Nullable Object[] args, Concat plan) {
      int[] slots = plan.slots();
      String[] literals = plan.literals();
      StringBuilder out = new StringBuilder(plan.capacity());
      boolean @Nullable [] containerChecks = plan.canBeContainer();

      for (int i = 0; i < slots.length; i++) {
        out.append(literals[i]);
        Object value = args[slots[i]];
        if (value == null) {
          throw nullKeyException(expression, method, role);
        }
        if (containerChecks != null && containerChecks[i] && KeyTemplate.isContainer(value)) {
          throw containerKeyException(role, method, value);
        }
        out.append(value instanceof String text ? text : String.valueOf(value));
      }

      String text = out.append(literals[slots.length]).toString();
      if (plan.checkBlank() && (plan.prefixLength() == 0 ? text.isBlank() : isBlankFrom(text, plan.prefixLength()))) {
        throw blankKeyException(role, method);
      }
      return text;
    }

    private static boolean isBlankFrom(String text, int start) {
      for (int i = start, length = text.length(); i < length; ) {
        int codePoint = text.codePointAt(i);
        if (!Character.isWhitespace(codePoint)) {
          return false;
        }
        i += Character.charCount(codePoint);
      }
      return true;
    }

    /**
     * The key.
     *
     * @throws IllegalStateException when the expression resolves to {@code null}
     */
    String resolve(@Nullable Object[] args, @Nullable ZetaEvaluationContext context) {
      String resolved = resolveOrNull(args, context);
      if (resolved != null) {
        return resolved;
      }
      throw nullKeyException(expression, method, role);
    }

    /** Creates a constant key directly from a validated literal such as an exact warm pattern. */
    static Key ofConstant(Method method, String role, String constant) {
      return new Key(method, role, constant, null, null, null, -1, CompiledExpression.ABSENT);
    }

    /** Creates a zero-SpEL key backed by a compiled {@link KeyTemplate}. */
    static Key ofTemplate(Method method, String role, KeyTemplate template) {
      return new Key(method, role, null, template, null, null, -1, CompiledExpression.ABSENT);
    }

    /**
     * Resolves one declaration's key or prefix shape, folding a context-free expression to its
     * constant, a bare argument reference to its slot, or a proven string-concat {@code OpPlus}
     * chain to a zero-SpEL formatter, optionally prepending a literal {@code keyPrefix}.
     */
    static Key of(
      Method method,
      CompiledExpression compiled,
      ParameterBindings bindings,
      String role,
      @Nullable String keyPrefix
    ) {
      String literalPrefix = keyPrefix == null || keyPrefix.isEmpty() ? null : keyPrefix;
      if (compiled.absent()) {
        throw new IllegalStateException(
          "no key expression is declared on " + method + "; write one, e.g. key = \"'users:' + #id\""
        );
      }
      if (compiled.isPureConstant()) {
        return constant(method, role, compiled, literalPrefix);
      }
      int directSlot = compiled.directArgumentSlot(method, bindings);
      if (directSlot >= 0) {
        return new Key(method, role, null, null, null, literalPrefix, directSlot, compiled);
      }
      CompiledExpression.ConcatTemplate concat = compiled.concatTemplate(method, bindings);
      if (concat != null) {
        return new Key(method, role, null, null, Concat.of(concat, literalPrefix), null, -1, compiled);
      }
      return new Key(method, role, null, null, null, literalPrefix, -1, compiled);
    }

    /** Folds a context-free expression to the one key it produces. */
    private static Key constant(Method method, String role, CompiledExpression compiled, @Nullable String keyPrefix) {
      Object value;
      try {
        value = compiled.getValue(null);
      } catch (RuntimeException e) {
        throw new IllegalStateException(
          role + " '" + compiled.raw() + "' on " + method + " cannot be evaluated at startup",
          e
        );
      }
      String folded = stringifyKey(value, method, role);
      if (folded == null) {
        throw nullKeyException(compiled, method, role);
      }
      String prefixed = keyPrefix == null ? folded : keyPrefix + folded;
      return new Key(method, role, prefixed, null, null, null, -1, CompiledExpression.ABSENT);
    }
  }

  /**
   * One TTL attribute: a folded millisecond value, or the compiled expression evaluated lazily
   * against the current phase's context.
   *
   * <p>The declaration vocabulary: blank or {@code 0} inherits the configured default, {@code -1}
   * or {@code "off"} disables a soft window, positive durations ({@code ms}/{@code s}/{@code m}/{@code h}/{@code d},
   * ISO-8601 {@code PT...}/{@code P...}, or integer milliseconds) apply as written, and
   * {@code "permanent"} or {@code Long.MAX_VALUE} never expires. A hard TTL has no off state, so
   * {@code -1} and {@code "off"} are refused there; {@code "permanent"} is hard-only and refused for
   * a soft TTL. Non-positive or overflowing duration literals fail with
   * {@link IllegalArgumentException}.
   */
  final class Ttl {

    /** The disable sentinel: a soft window is skipped where allowed, otherwise refused. */
    static final long DISABLE = -1L;

    private static final Pattern ISO_DURATION_PATTERN = Pattern.compile(
      "^[+-]?P(?:[+-]?[0-9]+D)?(?:T(?:[+-]?[0-9]+H)?(?:[+-]?[0-9]+M)?(?:[+-]?[0-9]+(?:[.,][0-9]+)?S)?)?$",
      Pattern.CASE_INSENSITIVE
    );

    private static final Pattern SIMPLE_DURATION_PATTERN = Pattern.compile(
      "^([+-]?)([0-9]+)(ms|s|m|h|d)$",
      Pattern.CASE_INSENSITIVE
    );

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

    /** Whether evaluating this TTL reads invocation arguments or {@code #root} (excluding {@code #result}). */
    boolean referencesInvocationContext() {
      return expression != null && expression.referencesInvocationContext();
    }

    /** Whether evaluating this TTL reads {@code #root}. */
    boolean referencesRoot() {
      return expression != null && expression.referencesRoot();
    }

    /**
     * Whether this TTL can only be evaluated with per-invocation state (a parameter, {@code #root},
     * {@code #result} or a Spring bean), so it is a write-time expression and illegal on a read
     * declaration.
     */
    boolean dependsOnInvocation() {
      return expression != null && (expression.needsContext() || expression.referencesBean());
    }

    /**
     * Evaluate this TTL against the context of the current phase. A constant returns its folded
     * value without a context; an absent dynamic result returns {@code 0} (inherit the configured
     * default). Dynamic expressions may return {@link Duration}, {@link Number}, or {@link String};
     * invalid, negative, or out-of-range results throw rather than silently degrading.
     */
    long evaluate(@Nullable ZetaEvaluationContext context) {
      CompiledExpression expr = expression;
      if (expr == null) {
        return millis;
      }
      Object value = expr.getValue(context);
      return value == null ? 0L : resolveValue(value, role, method, disableAllowed);
    }

    /**
     * Evaluates a static (invocation-independent) TTL once at startup under the same rules as
     * {@link #fold}: {@code null} is rejected rather than turned into {@code 0}, and evaluation
     * failures carry the role and method.
     */
    long evaluateStatic() {
      CompiledExpression expr = expression;
      return expr == null ? millis : fold(role, method, Objects.requireNonNull(expr.raw()), disableAllowed, expr);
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
      String literal = normalizeLiteral(raw);
      Long parsedLiteral = parseOptionalMillis(role, method, literal, disableAllowed);
      if (parsedLiteral != null) {
        return constant(parsedLiteral, role, method, disableAllowed);
      }
      CompiledExpression compiled = CompiledExpression.of(
        literal,
        parser,
        emptyContext,
        role,
        method,
        bindings,
        resultAllowed,
        false
      );
      if (!compiled.isPureConstant()) {
        return dynamic(role, method, disableAllowed, compiled);
      }
      return constant(fold(role, method, literal, disableAllowed, compiled), role, method, disableAllowed);
    }

    /**
     * Resolves an attribute whose {@code ${...}} placeholder already produced its text.
     *
     * <p>The resolved value is data, not expression source: blank, keywords ({@code permanent} /
     * {@code off}), integer millisecond literals, and human-readable or ISO-8601 duration literals
     * are accepted, and anything else fails startup with the role and method rather than being
     * compiled as code.
     */
    static Ttl ofLiteral(String role, @Nullable String raw, Method method, boolean disableAllowed) {
      String literal = normalizeLiteral(raw);
      Long parsed = parseOptionalMillis(role, method, literal, disableAllowed);
      if (parsed != null) {
        return constant(parsed, role, method, disableAllowed);
      }
      throw new IllegalStateException(
        role +
          " placeholder resolved to '" +
          literal +
          "' on " +
          method +
          ", which is not a valid TTL literal or duration"
      );
    }

    private static String normalizeLiteral(@Nullable String raw) {
      return raw == null ? "" : raw.strip();
    }

    private static @Nullable Long parseOptionalMillis(
      String role,
      Method method,
      String literal,
      boolean disableAllowed
    ) {
      if (literal.isEmpty()) {
        return 0L;
      }
      if ("permanent".equalsIgnoreCase(literal)) {
        if (!disableAllowed) {
          return Long.MAX_VALUE;
        }
        throw cannotPermanent(role, method, literal);
      }
      if ("off".equalsIgnoreCase(literal)) {
        if (disableAllowed) {
          return DISABLE;
        }
        throw cannotDisable(role, method, literal);
      }
      Long integer = tryParseIntegerMillis(role, method, literal, disableAllowed);
      if (integer != null) {
        return integer;
      }
      Long simple = tryParseSimpleDuration(literal, role);
      return simple != null ? simple : tryParseIsoDuration(literal, role);
    }

    /** Parses an optionally signed integer literal with an optional {@code L} suffix. */
    private static @Nullable Long tryParseIntegerMillis(
      String role,
      Method method,
      String literal,
      boolean disableAllowed
    ) {
      String numeric =
        literal.endsWith("L") || literal.endsWith("l") ? literal.substring(0, literal.length() - 1) : literal;
      if (!isDigits(numeric)) {
        return null;
      }
      try {
        return validateMillis(Long.parseLong(numeric), role, method, literal, disableAllowed);
      } catch (NumberFormatException overflow) {
        throw new IllegalStateException(
          role + " literal '" + literal + "' on " + method + " exceeds the long range",
          overflow
        );
      }
    }

    /** Parses a human-readable ({@code ms}/{@code s}/{@code m}/{@code h}/{@code d}) duration. */
    private static @Nullable Long tryParseSimpleDuration(String text, String role) {
      Matcher matcher = SIMPLE_DURATION_PATTERN.matcher(text);
      if (!matcher.matches()) {
        return null;
      }
      if ("-".equals(matcher.group(1))) {
        throw new IllegalArgumentException(role + " duration '" + text + "' must be positive (>= 1ms)");
      }
      long unitMs = switch (matcher.group(3).toLowerCase(Locale.ROOT)) {
        case "ms" -> 1L;
        case "s" -> 1_000L;
        case "m" -> 60_000L;
        case "h" -> 3_600_000L;
        default -> 86_400_000L;
      };
      long millis;
      try {
        long amount = Long.parseLong(matcher.group(2));
        if (amount == 0L) {
          throw new IllegalArgumentException(role + " duration '" + text + "' must be positive (>= 1ms)");
        }
        millis = Math.multiplyExact(amount, unitMs);
      } catch (NumberFormatException | ArithmeticException overflow) {
        throw new IllegalArgumentException(
          role + " duration '" + text + "' exceeds the long range of milliseconds",
          overflow
        );
      }
      TtlPolicy.requireEncodableTtl(millis, role);
      return millis;
    }

    private static @Nullable Long tryParseIsoDuration(String text, String role) {
      if (!hasDigit(text) || !ISO_DURATION_PATTERN.matcher(text).matches()) {
        return null;
      }
      Duration duration;
      try {
        duration = Duration.parse(text);
      } catch (DateTimeParseException invalid) {
        throw new IllegalArgumentException(
          role + " duration '" + text + "' is invalid or exceeds the long range of milliseconds",
          invalid
        );
      }
      return TtlPolicy.requireDurationMs(duration, role);
    }

    private static boolean hasDigit(String text) {
      for (int i = 0; i < text.length(); i++) {
        char ch = text.charAt(i);
        if (ch >= '0' && ch <= '9') {
          return true;
        }
      }
      return false;
    }

    /** Evaluates a context-free expression once at resolution so the stored attribute is a constant. */
    private static long fold(
      String role,
      Method method,
      String literal,
      boolean disableAllowed,
      CompiledExpression compiled
    ) {
      Object value;
      try {
        value = compiled.getValue(null);
      } catch (RuntimeException failure) {
        throw new IllegalStateException(
          role + " '" + literal + "' on " + method + " cannot be evaluated at startup",
          failure
        );
      }
      if (value == null) {
        throw invalidValue(role, method, "null", "must be a Duration, Number, or TTL String");
      }
      return resolveValue(value, role, method, disableAllowed);
    }

    private static long resolveValue(Object value, String role, Method method, boolean disableAllowed) {
      if (value instanceof Duration duration) {
        return TtlPolicy.requireDurationMs(duration, role);
      }
      if (value instanceof Number number) {
        return toMillis(number, role, method, disableAllowed);
      }
      if (value instanceof String text) {
        String normalized = normalizeLiteral(text);
        Long parsed = parseOptionalMillis(role, method, normalized, disableAllowed);
        if (parsed != null) {
          return parsed;
        }
        throw invalidValue(role, method, "'" + normalized + "'", "must be a valid TTL literal or duration");
      }
      throw invalidValue(role, method, value, "must be a Duration, Number, or TTL String");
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
      int start = text.charAt(0) == '+' || text.charAt(0) == '-' ? 1 : 0;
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
     * An integral result must be exactly representable as a {@code long}: a {@code BigInteger} or
     * {@code BigDecimal} outside the range fails instead of wrapping, because a wrapped negative
     * value would either disable a window or throw "must be &gt;= -1" for a value the caller never
     * wrote.
     */
    private static long toMillis(Number value, String role, Method method, boolean disableAllowed) {
      if (value instanceof Double || value instanceof Float) {
        throw invalidValue(role, method, value, "must be an integral number of milliseconds");
      }
      long evaluated;
      try {
        if (value instanceof BigInteger integer) {
          evaluated = integer.longValueExact();
        } else if (value instanceof BigDecimal decimal) {
          evaluated = decimal.longValueExact();
        } else {
          evaluated = value.longValue();
        }
      } catch (ArithmeticException invalid) {
        throw invalidValue(role, method, value, "must be an integral number of milliseconds within the long range");
      }
      return validateMillis(evaluated, role, method, value, disableAllowed);
    }

    /**
     * Validates a millisecond value shared by integer literals and evaluated SpEL numbers: the
     * disable sentinel is honored where allowed, negative values are refused, and the positive value
     * must fit the packed entry range.
     */
    private static long validateMillis(
      long millis,
      String role,
      Method method,
      Object display,
      boolean disableAllowed
    ) {
      if (millis == DISABLE) {
        if (!disableAllowed) {
          throw cannotDisable(role, method, display);
        }
        return DISABLE;
      }
      if (millis < 0L) {
        throw invalidValue(
          role,
          method,
          display,
          disableAllowed ? "is negative; must be -1 or >= 0" : "is negative; must be >= 0"
        );
      }
      try {
        TtlPolicy.requireEncodableTtl(millis, role);
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException(role + " '" + display + "' on " + method + " is out of range", e);
      }
      return millis;
    }

    /**
     * The one message for a role that has no disabled state: a hard TTL always expires, so the
     * sentinel is a typo for one of the two values the author could have meant.
     */
    private static IllegalStateException cannotDisable(String role, Method method, Object literal) {
      return new IllegalStateException(
        role +
          " '" +
          literal +
          "' on " +
          method +
          " cannot be disabled; a hard TTL always expires — use 0 to inherit the configured default, or a positive duration"
      );
    }

    /**
     * Rejects {@code "permanent"} on a soft TTL: a soft window cannot be marked permanent via keyword.
     */
    private static IllegalStateException cannotPermanent(String role, Method method, Object literal) {
      return new IllegalStateException(
        role +
          " '" +
          literal +
          "' on " +
          method +
          " cannot be permanent; use \"off\" or -1 to disable the soft window, or 0 to inherit the configured default"
      );
    }

    private static IllegalStateException invalidValue(String role, Method method, Object value, String requirement) {
      return new IllegalStateException(
        role + " evaluated to " + value + " for " + method + "; the value " + requirement
      );
    }
  }
}
