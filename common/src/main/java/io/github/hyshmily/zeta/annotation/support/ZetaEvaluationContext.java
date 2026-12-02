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
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Reader;
import java.io.Writer;
import java.lang.reflect.AccessibleObject;
import java.lang.reflect.Field;
import java.lang.reflect.Member;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.nio.channels.Channel;
import java.util.List;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.core.convert.TypeDescriptor;
import org.springframework.expression.*;
import org.springframework.expression.spel.support.*;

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

  private final TypedValue rootValue;
  private final Object[] args;
  private final @Nullable ParameterBindings bindings;
  private final ExpressionSupport support;

  /** The bound {@code #result} value, or {@link #NO_RESULT} during a pre-body phase. */
  private @Nullable Object result;

  /**
   * Creates an evaluation context for one invocation phase.
   *
   * @param rootValue    the pre-wrapped {@code #root}, or {@link TypedValue#NULL} when unused
   * @param args         the invocation arguments
   * @param bindings     the plan's parameter slot table, or {@code null} for a result-only context
   * @param support      the reflection machinery shared by the interceptor
   * @param result       the bound {@code #result}, or {@link #NO_RESULT} when unbound
   */
  private ZetaEvaluationContext(
    TypedValue rootValue,
    Object[] args,
    @Nullable ParameterBindings bindings,
    ExpressionSupport support,
    @Nullable Object result
  ) {
    this.rootValue = rootValue;
    this.args = args;
    this.bindings = bindings;
    this.support = support;
    this.result = result;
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
    Object[] args,
    ParameterBindings bindings,
    ExpressionSupport support,
    boolean needsRoot
  ) {
    TypedValue rootValue = needsRoot
      ? new TypedValue(new Root(target, targetClass, method, args), ROOT_TYPE)
      : TypedValue.NULL;
    return new ZetaEvaluationContext(rootValue, args, bindings, support, NO_RESULT);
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
    return new ZetaEvaluationContext(TypedValue.NULL, ParameterBindings.EMPTY_ARGS, null, support, result);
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
   * Returns no bean resolver: {@code @beanName} lookups are not a cache expression input.
   *
   * @return {@code null} always
   */
  @Override
  public @Nullable BeanResolver getBeanResolver() {
    return null;
  }

  /**
   * Returns the shared type locator, which rejects every type name.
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
   * Resolves {@code #result} (when bound) or a declared invocation parameter by name or positional
   * alias.
   *
   * @param name the variable name without the leading {@code '#'}
   * @return the resolved value, or {@code null} if unbound or if the bound value is {@code null}
   */
  @Override
  public @Nullable Object lookupVariable(@NonNull String name) {
    if (result != NO_RESULT && "result".equals(name)) {
      return result;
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

    private final List<PropertyAccessor> propertyAccessors;
    private final List<MethodResolver> methodResolvers;
    private final List<ConstructorResolver> constructorResolvers;
    private final TypeLocator typeLocator;
    private final TypeConverter typeConverter;
    private final TypeComparator typeComparator;
    private final OperatorOverloader operatorOverloader;
    private final EvaluationContext emptyContext;

    /**
     * Builds a shared, sandboxed expression support set.
     *
     * <p>Type references, constructors and static methods are unavailable: the type locator rejects
     * every name, the constructor resolver list is empty, and the method resolver drops static
     * methods. Member access on reflection, class-loading, process, thread, stream or container
     * internals is refused outright, so an expression can read the invocation and its arguments but
     * cannot reach the JVM or the Spring context through a getter.
     */
    public ExpressionSupport() {
      this.propertyAccessors = List.of(new SafePropertyAccessor());
      this.methodResolvers = List.of(new SafeMethodResolver());
      this.constructorResolvers = List.of();
      this.typeLocator = DISABLED_TYPE_LOCATOR;
      this.typeConverter = new StandardTypeConverter();
      this.typeComparator = new StandardTypeComparator();
      this.operatorOverloader = new StandardOperatorOverloader();
      // A read-only instance of this same context: no root, no arguments and no bound result, so
      // every lookup answers null and every mutation is rejected. It is created once here and
      // published through a final field, so the shared instance is safely published.
      this.emptyContext = new ZetaEvaluationContext(
        TypedValue.NULL,
        ParameterBindings.EMPTY_ARGS,
        null,
        this,
        NO_RESULT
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
     * Builds a shared expression support set.
     *
     * @return a default {@link ExpressionSupport} instance
     */
    public static ExpressionSupport defaults() {
      return new ExpressionSupport();
    }
  }

  /** Rejects every {@code T(...)} reference: no type is nameable from a cache expression. */
  private static final TypeLocator DISABLED_TYPE_LOCATOR = typeName -> {
    throw new EvaluationException("Type references are disabled in cache expressions: " + typeName);
  };

  /**
   * A property accessor that refuses member access on reflection, class-loading, process, thread,
   * stream and container-internal types, and exposes only {@code name}/{@code simpleName} on a
   * {@link Class}.
   *
   * <p>Data-binding semantics already exclude the {@code class} property; this accessor closes the
   * other direction — a getter whose return type is a {@link ClassLoader}, a {@link ProcessBuilder},
   * a Spring context or another escape hatch must not become a readable property.
   */
  private static final class SafePropertyAccessor extends ReflectivePropertyAccessor {

    private SafePropertyAccessor() {
      // Read-only: every write path on this layer is already rejected by the context.
      super(false);
    }

    @Override
    public boolean canRead(@NonNull EvaluationContext context, @Nullable Object target, @NonNull String name)
      throws AccessException {
      if (target instanceof Class<?>) {
        return "name".equals(name) || "simpleName".equals(name);
      }
      if (target != null && isRestrictedType(target.getClass())) {
        return false;
      }
      return super.canRead(context, target, name);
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
        throw new AccessException("Access to property '" + name + "' is not allowed on Class");
      }
      if (target != null && isRestrictedType(target.getClass())) {
        throw new AccessException(
          "Access to property '" + name + "' is not allowed on restricted type: " + target.getClass().getName()
        );
      }
      return super.read(context, target, name);
    }

    @Override
    protected boolean isCandidateForProperty(@NonNull Method method, @NonNull Class<?> targetClass) {
      // getClass() is the one data-binding exclusion this layer adds to the restricted-type rule:
      // the accessor would otherwise hand every expression the target's Class object.
      return (
        !isRestrictedType(targetClass) &&
        !"getClass".equals(method.getName()) &&
        super.isCandidateForProperty(method, targetClass)
      );
    }

    @Override
    protected @Nullable Field findField(@NonNull String name, @NonNull Class<?> clazz, boolean mustBeStatic) {
      if (mustBeStatic || isRestrictedType(clazz)) {
        return null;
      }
      return super.findField(name, clazz, false);
    }
  }

  /**
   * A method resolver that refuses static methods and every method on a restricted type, and answers
   * only the two name accessors when the receiver is a {@link Class}.
   */
  private static final class SafeMethodResolver extends ReflectiveMethodResolver {

    @Override
    public @Nullable MethodExecutor resolve(
      @NonNull EvaluationContext context,
      @NonNull Object targetObject,
      @NonNull String name,
      @NonNull List<TypeDescriptor> argumentTypes
    ) throws AccessException {
      if (targetObject instanceof Class<?> clazz) {
        if ("getName".equals(name) && argumentTypes.isEmpty()) {
          return (ctx, target, args) -> new TypedValue(clazz.getName());
        }
        if ("getSimpleName".equals(name) && argumentTypes.isEmpty()) {
          return (ctx, target, args) -> new TypedValue(clazz.getSimpleName());
        }
        return null;
      }
      return super.resolve(context, targetObject, name, argumentTypes);
    }

    @Override
    protected boolean isCandidateForInvocation(@NonNull Method method, @NonNull Class<?> targetClass) {
      if (Modifier.isStatic(method.getModifiers())) {
        return false;
      }
      Class<?> declaring = method.getDeclaringClass();
      if (declaring == Object.class) {
        String name = method.getName();
        return "equals".equals(name) || "hashCode".equals(name) || "toString".equals(name);
      }
      return !isRestrictedType(declaring) && !isRestrictedType(targetClass);
    }
  }

  /**
   * Whether a type is an escape hatch no cache expression may touch: reflection, class loading,
   * process/thread control, byte streams, dynamic proxies' handlers, the system class and module
   * layers, or any Spring container/expression internal.
   *
   * <p>A JDK proxy class is exempt from the name-prefix rule: its generated name may sit in a
   * package that would otherwise look internal, while its methods are the business interface's.
   */
  private static boolean isRestrictedType(Class<?> type) {
    if (
      type == Class.class ||
      ClassLoader.class.isAssignableFrom(type) ||
      Member.class.isAssignableFrom(type) ||
      AccessibleObject.class.isAssignableFrom(type) ||
      Runtime.class.isAssignableFrom(type) ||
      ProcessBuilder.class.isAssignableFrom(type) ||
      Process.class.isAssignableFrom(type) ||
      Thread.class.isAssignableFrom(type) ||
      ThreadGroup.class.isAssignableFrom(type) ||
      InputStream.class.isAssignableFrom(type) ||
      OutputStream.class.isAssignableFrom(type) ||
      Reader.class.isAssignableFrom(type) ||
      Writer.class.isAssignableFrom(type) ||
      Channel.class.isAssignableFrom(type) ||
      java.lang.reflect.InvocationHandler.class.isAssignableFrom(type) ||
      type == System.class ||
      type == Module.class ||
      type == ModuleLayer.class
    ) {
      return true;
    }
    if (Proxy.isProxyClass(type)) {
      return false;
    }
    String name = type.getName();
    return (
      name.startsWith("java.lang.reflect.") ||
      name.startsWith("java.lang.invoke.") ||
      name.startsWith("javax.script.") ||
      name.startsWith("javax.naming.") ||
      name.startsWith("javax.management.") ||
      name.startsWith("org.springframework.beans.") ||
      name.startsWith("org.springframework.context.") ||
      name.startsWith("org.springframework.core.env.") ||
      name.startsWith("org.springframework.expression.") ||
      name.startsWith("org.springframework.cglib.") ||
      name.startsWith("sun.") ||
      name.startsWith("com.sun.") ||
      name.startsWith("jdk.internal.")
    );
  }

  /**
   * The {@code #root} object exposed to SpEL expressions.
   *
   * <p>Every property is served by a public JavaBean getter matching its name ({@code target},
   * {@code targetClass}, {@code methodName}, {@code args}) for reflective SpEL access. The
   * {@link Method} itself is deliberately not exposed: it is an {@link AccessibleObject}, and a
   * metadata object inside an expression is only useful for reaching reflection.
   */
  public static final class Root {

    private final @Nullable Object target;

    private final Class<?> targetClass;

    private final Method method;

    private final Object[] args;

    /**
     * Creates a root metadata object for one method invocation.
     *
     * @param target      the unwrapped target instance, or {@code null}
     * @param targetClass the resolved target class
     * @param method      the invoked method
     * @param args        the invocation argument array
     */
    private Root(@Nullable Object target, Class<?> targetClass, Method method, Object[] args) {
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
    public Object[] getArgs() {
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
