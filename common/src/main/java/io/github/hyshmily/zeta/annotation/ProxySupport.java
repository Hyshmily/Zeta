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

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.SpringProxy;
import org.springframework.aop.TargetClassAware;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.AopInfrastructureBean;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.core.DecoratingProxy;

/**
 * Why a receiver is classified the way it is: whether an object is a Spring or JDK proxy, which
 * business interface names a proxy's advice chain, and which object a reflective refresh must
 * invoke.
 *
 * <p>A repository proxy's target implements the parent interface, not the child that carries the
 * verb, so the plan's target class and the object a refresh invokes are two different questions.
 * Both are answered here so the resolver, the interceptor and the warm loader cannot drift.
 */
final class ProxySupport {

  private ProxySupport() {}

  /**
   * One proxied receiver resolved to its invocation target, with the advice layers it hides.
   *
   * @param target the deepest target that still exposes the method
   * @param layers the proxy layers above {@code target}, outermost first
   */
  record Chain(Object target, List<Advised> layers) {}

  /**
   * Resolves the invocation target of {@code candidate} together with every advice layer the walk
   * passes through.
   */
  static Chain chain(Object candidate, Method method) {
    List<Advised> layers = new ArrayList<>(2);
    return new Chain(walk(candidate, method, layers), List.copyOf(layers));
  }

  /**
   * Unwraps nested Spring proxies down to the deepest target that still exposes every proxied
   * business view assignable to {@code method}'s declaring class.
   *
   * <p>Unrelated mixin introductions do not block unwrapping because they are not assignable to the
   * method's declaring type.
   */
  static @Nullable Object unwrap(@Nullable Object candidate, Method method) {
    return candidate == null ? null : walk(candidate, method, null);
  }

  /**
   * Resolves the deepest target reachable through singleton target sources.
   *
   * @param candidate the object to unwrap
   * @return the innermost singleton target (possibly {@code candidate} itself), or {@code null} when
   *         a layer exposes a dynamic target source or a proxy cycle
   */
  static @Nullable Object deepestSingletonTarget(Object candidate) {
    Object current = candidate;
    Set<Object> seen = null;
    while (current instanceof Advised advised) {
      Object target = AopProxyUtils.getSingletonTarget(advised);
      if (target == null || target == current) {
        return null;
      }
      if (target instanceof Advised) {
        if (seen == null) {
          seen = Collections.newSetFromMap(new IdentityHashMap<>());
          seen.add(candidate);
        }
        if (!seen.add(target)) {
          return null;
        }
      }
      current = target;
    }
    return current;
  }

  private static Object walk(Object candidate, Method method, @Nullable List<Advised> layers) {
    Object current = candidate;
    Set<Object> seen = null;
    while (current instanceof Advised advised) {
      if (layers != null) {
        layers.add(advised);
      }

      Object next = AopProxyUtils.getSingletonTarget(advised);
      if (
        next == current ||
        !method.getDeclaringClass().isInstance(next) ||
        !implementsViews(advised, next, method.getDeclaringClass())
      ) {
        return current;
      }
      if (next instanceof Advised) {
        if (seen == null) {
          seen = Collections.newSetFromMap(new IdentityHashMap<>());
          seen.add(candidate);
        }
        if (!seen.add(next)) {
          return current;
        }
      }
      current = next;
    }
    return current;
  }

  /**
   * Resolves the authoritative class used to key plan tables and {@code #root.targetClass}.
   *
   * <p>For non-proxy targets and proxies whose ultimate target still implements the most-specific
   * business view, the ultimate target class is returned; otherwise the most-specific exposed
   * interface is returned, which handles a Spring Data repository proxy whose target is a generic
   * base implementation.
   */
  static Class<?> targetClass(@Nullable Object target, Class<?> declaring) {
    if (target == null) {
      return declaring;
    }

    Class<?> targetType = target.getClass();
    Class<?> ultimate = AopProxyUtils.ultimateTargetClass(target);
    Class<?> view = Proxy.isProxyClass(targetType)
      ? mostSpecificInterface(targetType.getInterfaces(), declaring)
      : null;
    if (view == null) {
      return declaring.isAssignableFrom(ultimate) ? ultimate : declaring;
    }
    return !Proxy.isProxyClass(ultimate) && view.isAssignableFrom(ultimate) ? ultimate : view;
  }

  /** Finds the most-specific non-infrastructure interface that extends or equals {@code declaring}. */
  static @Nullable Class<?> mostSpecificInterface(Class<?>[] interfaces, Class<?> declaring) {
    Class<?> view = null;
    for (Class<?> candidate : interfaces) {
      if (
        !isInfrastructure(candidate) &&
        declaring.isAssignableFrom(candidate) &&
        (view == null || view.isAssignableFrom(candidate))
      ) {
        view = candidate;
      }
    }
    return view;
  }

  /**
   * Returns the maximal non-infrastructure interfaces exposed by a proxy class — those no other
   * exposed business interface extends.
   */
  static Class<?>[] maximalBusinessInterfaces(Class<?> proxyClass) {
    Class<?>[] all = proxyClass.getInterfaces();
    List<Class<?>> candidates = new ArrayList<>(all.length);
    for (Class<?> candidate : all) {
      if (!isInfrastructure(candidate)) {
        candidates.add(candidate);
      }
    }
    if (candidates.size() <= 1) {
      return candidates.toArray(new Class<?>[0]);
    }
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
    return maximal.toArray(new Class<?>[0]);
  }

  /**
   * Whether {@code ifc} is a Spring AOP infrastructure interface excluded from business view
   * resolution.
   *
   * <p>Spring declares its markers as super-interfaces of one another — {@code TransactionalProxy}
   * extends {@link SpringProxy}, {@link Advised} extends {@link TargetClassAware} — and a proxy
   * exposes those subtypes next to the business interfaces. A check by assignability keeps a
   * subtype out of the business set, where it would compete with the real view for the proxy's scan
   * root.
   */
  static boolean isInfrastructure(Class<?> ifc) {
    return (
      SpringProxy.class.isAssignableFrom(ifc) ||
      Advised.class.isAssignableFrom(ifc) ||
      DecoratingProxy.class.isAssignableFrom(ifc) ||
      AopInfrastructureBean.class.isAssignableFrom(ifc) ||
      ifc == TargetClassAware.class
    );
  }

  /**
   * Whether {@code candidate} is a proxy rather than a body: a CGLIB or JDK AOP proxy, or a bare
   * JDK dynamic proxy. Invoking one re-enters an advice chain instead of running a method.
   */
  static boolean isProxy(Object candidate) {
    return (
      candidate instanceof Advised || candidate instanceof SpringProxy || Proxy.isProxyClass(candidate.getClass())
    );
  }

  /**
   * Whether {@code type} is a plain bean class: neither a Spring AOP proxy (CGLIB or JDK), a
   * target-aware proxy, nor a bare JDK dynamic proxy.
   */
  static boolean isPlain(Class<?> type) {
    return (
      !SpringProxy.class.isAssignableFrom(type) &&
      !TargetClassAware.class.isAssignableFrom(type) &&
      !Proxy.class.isAssignableFrom(type)
    );
  }

  /**
   * Whether {@code next} implements every non-infrastructure proxied interface assignable to
   * {@code declaringClass}.
   */
  private static boolean implementsViews(Advised advised, Object next, Class<?> declaringClass) {
    for (Class<?> ifc : advised.getProxiedInterfaces()) {
      if (isInfrastructure(ifc)) {
        continue;
      }
      if (declaringClass.isAssignableFrom(ifc) && !ifc.isInstance(next)) {
        return false;
      }
    }
    return true;
  }
}
