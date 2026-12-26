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
package io.github.hyshmily.zeta.annotation.support;

import io.github.hyshmily.zeta.util.Internal;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.context.expression.BeanFactoryResolver;
import org.springframework.core.convert.TypeDescriptor;
import org.springframework.expression.*;
import org.springframework.expression.spel.support.*;
import org.springframework.util.ClassUtils;

/**
 * The SpEL {@link EvaluationContext} used to evaluate all cache annotation expressions: keys,
 * {@code condition}/{@code unless} guards, and TTL overrides.
 *
 * <p><b>Variable resolution.</b> {@code #result} is checked first when bound, followed by parameter
 * slots from the plan's {@link ParameterBindings}. Argument references read directly from the
 * invocation argument array via the precomputed slot table in O(1) time without allocation. The
 * context is read-only; {@link #setVariable(String, Object)} rejects assignments.
 *
 * <p><b>Root object.</b> {@code #root} is a {@link Root} rather than the target bean, exposing
 * {@code methodName}, {@code args}, {@code target}, and {@code targetClass}.
 * {@link Root#getArgs()} returns a defensive copy so expressions cannot mutate invocation state.
 * The root and its {@link TypedValue} are built only when the plan's expressions reference it; a
 * parameter-only or {@code @bean} expression leaves {@link #getRootObject()} at
 * {@link TypedValue#NULL} and pays no root allocation.
 *
 * <p><b>One context per phase.</b> The pre-body phase uses a result-free context created via
 * {@link #create}; {@link #bindResult(Object)} binds the method result on the same instance instead
 * of deriving a second context. Each context is confined to the thread that creates it, so the
 * binding is a plain field write.
 *
 * <p><b>Shared reflection caches.</b> Rather than creating fresh reflective accessors and resolvers
 * per evaluation phase, each interceptor owns one {@link ExpressionSupport} instance whose
 * thread-safe caches live for the lifetime of the Spring context, allowing DevTools restarts to
 * release application classes cleanly.
 */
@Internal
public final class ZetaEvaluationContext implements EvaluationContext {

  private static final TypeDescriptor ROOT_TYPE = TypeDescriptor.valueOf(Root.class);
  private static final Object NO_RESULT = new Object();

  private final @Nullable Object[] args;
  private final TypedValue rootValue;
  private final ExpressionSupport support;
  private final @Nullable ParameterBindings bindings;

  /** The bound {@code #result} value, or {@link #NO_RESULT} during a pre-body phase. */
  private @Nullable Object result;

  /**
   * Creates an evaluation context for one invocation phase.
   *
   * @param args      the invocation arguments
   * @param rootValue the pre-wrapped {@code #root}, or {@link TypedValue#NULL} when unused
   * @param result    the bound {@code #result}, or {@link #NO_RESULT} when unbound
   * @param support   the reflection machinery shared by the interceptor
   * @param bindings  the plan's parameter slot table, or {@code null} for a result-only context
   */
  private ZetaEvaluationContext(
    @Nullable Object[] args,
    TypedValue rootValue,
    @Nullable Object result,
    ExpressionSupport support,
    @Nullable ParameterBindings bindings
  ) {
    this.args = args;
    this.rootValue = rootValue;
    this.result = result;
    this.support = support;
    this.bindings = bindings;
  }

  /**
   * Creates a result-free evaluation context for a pre-body phase.
   *
   * @param target       the unwrapped target instance, or {@code null} if unavailable
   * @param targetClass  the resolved target class
   * @param method       the group's most-specific method
   * @param args         the invocation arguments
   * @param bindings     the plan's parameter slot table
   * @param support      the reflection machinery shared by the interceptor
   * @param needsRoot    whether any expression of the phase reads {@code #root}
   * @return a fresh pre-body evaluation context
   */
  public static ZetaEvaluationContext create(
    @Nullable Object target,
    Class<?> targetClass,
    Method method,
    @Nullable Object[] args,
    ParameterBindings bindings,
    ExpressionSupport support,
    boolean needsRoot
  ) {
    TypedValue rootValue = needsRoot
      ? new TypedValue(new Root(target, targetClass, method, args), ROOT_TYPE)
      : TypedValue.NULL;
    return new ZetaEvaluationContext(args, rootValue, NO_RESULT, support, bindings);
  }

  /**
   * Creates a context for a phase whose only invocation input is {@code #result}. Used by the
   * background warm loader, whose {@code unless} is validated to read nothing else.
   *
   * @param result  the method return value, which may be {@code null}
   * @param support the reflection machinery shared by the interceptor
   * @return a result-only evaluation context
   */
  public static ZetaEvaluationContext forResult(@Nullable Object result, ExpressionSupport support) {
    return new ZetaEvaluationContext(ParameterBindings.EMPTY_ARGS, TypedValue.NULL, result, support, null);
  }

  /**
   * Binds {@code #result} on this context and returns it. The context is confined to one invocation
   * and one thread, so no derived instance is needed.
   *
   * @param result the method return value, which may be {@code null}
   * @return this context with {@code #result} bound
   */
  public ZetaEvaluationContext bindResult(@Nullable Object result) {
    this.result = result;
    return this;
  }

  /**
   * Returns the {@link TypedValue} carrying {@code #root}, or {@link TypedValue#NULL} when no
   * expression evaluated with this context reads the root.
   *
   * @return the typed root object
   */
  @Override
  public @NonNull TypedValue getRootObject() {
    return rootValue;
  }

  /**
   * Returns the shared read-only property accessors.
   *
   * @return the list of property accessors
   */
  @Override
  public @NonNull List<PropertyAccessor> getPropertyAccessors() {
    return support.propertyAccessors;
  }

  /**
   * Returns the shared constructor resolvers.
   *
   * @return the list of constructor resolvers
   */
  @Override
  public @NonNull List<ConstructorResolver> getConstructorResolvers() {
    return support.constructorResolvers;
  }

  /**
   * Returns the shared method resolvers.
   *
   * @return the list of method resolvers
   */
  @Override
  public @NonNull List<MethodResolver> getMethodResolvers() {
    return support.methodResolvers;
  }

  /**
   * Returns the bean resolver backing {@code @beanName} references, or {@code null} when the
   * expression layer has no bean factory.
   *
   * @return the bean resolver, or {@code null}
   */
  @Override
  public @Nullable BeanResolver getBeanResolver() {
    return support.beanResolver;
  }

  /**
   * Returns the shared type locator, which resolves {@code T(...)} names against the application
   * class loader.
   *
   * @return the type locator
   */
  @Override
  public @NonNull TypeLocator getTypeLocator() {
    return support.typeLocator;
  }

  /**
   * Returns the shared type converter.
   *
   * @return the type converter
   */
  @Override
  public @NonNull TypeConverter getTypeConverter() {
    return support.typeConverter;
  }

  /**
   * Returns the shared type comparator.
   *
   * @return the type comparator
   */
  @Override
  public @NonNull TypeComparator getTypeComparator() {
    return support.typeComparator;
  }

  /**
   * Returns the shared operator overloader.
   *
   * @return the operator overloader
   */
  @Override
  public @NonNull OperatorOverloader getOperatorOverloader() {
    return support.operatorOverloader;
  }

  /**
   * Rejects variable assignment because cache expressions are pure functions of the invocation.
   *
   * @param name  the variable name
   * @param value the attempted value
   * @throws UnsupportedOperationException always
   */
  @Override
  public void setVariable(@NonNull String name, @Nullable Object value) {
    throw new UnsupportedOperationException("cache expressions are read-only: cannot assign #" + name);
  }

  /**
   * Disables SpEL assignment and increment/decrement operators before they evaluate a right-hand
   * side, so an indexer write ({@code #args[0] = ...}) cannot mutate a caller argument in place.
   *
   * @return {@code false}: cache expressions are read-only
   */
  @Override
  public boolean isAssignmentEnabled() {
    return false;
  }

  /**
   * Resolves {@code #result} first, then a declared invocation parameter by name or positional
   * alias. {@code #result} answers {@code null} while unbound; it never falls through to the
   * parameter table, which reserves {@code result}/{@code root}/{@code this} and never enters them
   * (see {@link ParameterBindings}).
   *
   * @param name the variable name without the leading {@code '#'}
   * @return the resolved value, or {@code null} if unbound or if the bound value is {@code null}
   */
  @Override
  public @Nullable Object lookupVariable(@NonNull String name) {
    if ("result".equals(name)) {
      return result == NO_RESULT ? null : result;
    }
    return bindings != null ? bindings.resolve(name, args) : null;
  }

  /**
   * Shared reflection and type-handling machinery reused across every evaluation phase of one
   * interceptor.
   *
   * <p>The components held here maintain internal class and member caches. Scoping one instance per
   * interceptor ties their lifetime to the Spring context so DevTools restarts or multiple contexts
   * can unload application classes cleanly.
   */
  public static final class ExpressionSupport {

    private final TypeLocator typeLocator;
    private final TypeConverter typeConverter;
    private final TypeComparator typeComparator;
    private final EvaluationContext emptyContext;
    private final @Nullable BeanResolver beanResolver;
    private final List<MethodResolver> methodResolvers;
    private final OperatorOverloader operatorOverloader;
    private final List<PropertyAccessor> propertyAccessors;
    private final List<ConstructorResolver> constructorResolvers;

    /**
     * Builds the shared expression support set with standard Spring SpEL semantics.
     *
     * <p>{@code T(...)}, {@code new ...}, {@code @beanName} and method calls are available exactly
     * as they are in any other Spring expression: a cache attribute is a compile-time constant
     * written by the same developer who writes the method body, so restricting the expression
     * language protects nothing. The external-input boundary is the annotation attribute itself —
     * {@code ${...}} placeholders resolve to plain text (TTL literals, keywords such as
     * {@code permanent}/{@code off}, duration strings, or {@code pattern} text) and never
     * reach SpEL.
     *
     * @param beanFactory the bean factory backing {@code @beanName} references, or {@code null}
     * @param classLoader the class loader used by {@code T(...)} references
     */
    public ExpressionSupport(@Nullable BeanFactory beanFactory, ClassLoader classLoader) {
      this.propertyAccessors = List.of(new ClassNameAccessor(), new ReflectivePropertyAccessor(false));
      this.methodResolvers = List.of(new ReflectiveMethodResolver());
      this.constructorResolvers = List.of(new ReflectiveConstructorResolver());
      this.beanResolver = beanFactory == null ? null : new BeanFactoryResolver(beanFactory);
      this.typeLocator = new StandardTypeLocator(classLoader);
      this.typeConverter = new StandardTypeConverter();
      this.typeComparator = new StandardTypeComparator();
      this.operatorOverloader = new StandardOperatorOverloader();
      // A read-only instance of this same context: no root, no arguments and no bound result, so
      // every lookup answers null and every mutation is rejected. It is created once here and
      // published through a final field, so the shared instance is safely published.
      this.emptyContext = new ZetaEvaluationContext(
        ParameterBindings.EMPTY_ARGS,
        TypedValue.NULL,
        NO_RESULT,
        this,
        null
      );
    }

    /**
     * Returns the immutable read-only context used when an expression reads no invocation state.
     *
     * @return the shared context scoped to this support instance
     */
    public EvaluationContext emptyContext() {
      return emptyContext;
    }

    /**
     * Builds a standalone expression support set with no bean factory.
     *
     * @return a default {@link ExpressionSupport} instance
     */
    public static ExpressionSupport defaults() {
      return new ExpressionSupport(null, Objects.requireNonNull(ClassUtils.getDefaultClassLoader(), "class loader"));
    }
  }

  /**
   * Answers {@code name} and {@code simpleName} on a {@link Class} target before the reflective
   * accessor sees it.
   *
   * <p>Spring's reflective accessor treats a {@code Class} target as the type to introspect, so
   * {@code #root.targetClass.name} would resolve the represented class's own static {@code getName()}
   * instead of {@link Class#getName()}. This accessor keeps those two properties on the
   * {@link Class} object itself.
   *
   * <p><b>It is a specific accessor, not a reflective one.</b> Declaring {@link Class} as its target
   * type is what lets SpEL route every other target straight to the one general reflective accessor:
   * an accessor that named no target class is tried first for <em>everything</em>, so every ordinary
   * property read would land on this one's inherited reflection cache first and, on a miss, run the
   * identical scan again on the general accessor.
   */
  private static final class ClassNameAccessor implements PropertyAccessor {

    private static final Class<?>[] TARGET_TYPES = { Class.class };

    private ClassNameAccessor() {}

    @Override
    public Class<?>[] getSpecificTargetClasses() {
      return TARGET_TYPES;
    }

    @Override
    public boolean canRead(@NonNull EvaluationContext context, @Nullable Object target, @NonNull String name) {
      return target instanceof Class<?> && isClassNameProperty(name);
    }

    @Override
    public @NonNull TypedValue read(@NonNull EvaluationContext context, @Nullable Object target, @NonNull String name)
      throws AccessException {
      if (target instanceof Class<?> clazz) {
        if ("name".equals(name)) {
          return new TypedValue(clazz.getName());
        }
        if ("simpleName".equals(name)) {
          return new TypedValue(clazz.getSimpleName());
        }
      }
      throw new AccessException("Access to property '" + name + "' is not allowed on Class");
    }

    @Override
    public boolean canWrite(@NonNull EvaluationContext context, @Nullable Object target, @NonNull String name) {
      return false;
    }

    @Override
    public void write(
      @NonNull EvaluationContext context,
      @Nullable Object target,
      @NonNull String name,
      @Nullable Object newValue
    ) throws AccessException {
      throw new AccessException("Access to property '" + name + "' is not allowed on Class");
    }

    private static boolean isClassNameProperty(String name) {
      return "name".equals(name) || "simpleName".equals(name);
    }
  }

  /**
   * The {@code #root} object exposed to SpEL expressions.
   *
   * <p>Every property is served by a public JavaBean getter matching its name ({@code target},
   * {@code targetClass}, {@code methodName}, {@code args}) for reflective SpEL access. The
   * {@link Method} itself is deliberately not exposed: a metadata object inside an expression is
   * only useful for reaching reflection.
   */
  public static final class Root {

    private final Method method;
    private final @Nullable Object[] args;
    private final Class<?> targetClass;
    private final @Nullable Object target;

    /**
     * Creates a root metadata object for one method invocation.
     *
     * @param target      the unwrapped target instance, or {@code null}
     * @param targetClass the resolved target class
     * @param method      the invoked method
     * @param args        the invocation argument array
     */
    private Root(@Nullable Object target, Class<?> targetClass, Method method, @Nullable Object[] args) {
      this.target = target;
      this.targetClass = targetClass;
      this.method = method;
      this.args = args;
    }

    /**
     * Returns the unwrapped invocation target ({@code #root.target}).
     *
     * @return the target instance, or {@code null} when the invocation has no target
     */
    public @Nullable Object getTarget() {
      return target;
    }

    /**
     * Returns the resolved target class ({@code #root.targetClass}).
     *
     * @return the target class
     */
    public Class<?> getTargetClass() {
      return targetClass;
    }

    /**
     * Returns the invoked method's simple name ({@code #root.methodName}).
     *
     * @return the method name
     */
    @SuppressWarnings("unused")
    public String getMethodName() {
      return method.getName();
    }

    /**
     * Returns a defensive copy of the invocation arguments ({@code #root.args}); an empty argument
     * array is immutable and returned as-is.
     *
     * @return a copy of the invocation arguments
     */
    public @Nullable Object[] getArgs() {
      return args.length == 0 ? args : args.clone();
    }

    /**
     * Returns a diagnostic string identifying this root's method.
     *
     * @return a string representation of this root
     */
    @Override
    public String toString() {
      return "Root{" + method + "}";
    }
  }
}
