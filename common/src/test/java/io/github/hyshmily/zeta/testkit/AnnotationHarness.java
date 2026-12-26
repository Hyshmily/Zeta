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
package io.github.hyshmily.zeta.testkit;

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.annotation.PlanResolver;
import io.github.hyshmily.zeta.annotation.ZetaCacheAdvisor;
import io.github.hyshmily.zeta.annotation.ZetaCacheInterceptor;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import java.util.Objects;
import org.aopalliance.intercept.MethodInterceptor;
import org.jspecify.annotations.Nullable;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.beans.factory.BeanFactory;

/**
 * Creates Spring AOP proxies wired with {@link ZetaCacheInterceptor} and {@link ZetaCacheAdvisor}
 * over a {@link ZetaFixture} or explicit facade/engine collaborators.
 */
public final class AnnotationHarness implements AutoCloseable {

  private final boolean ownsFixture;
  private final PlanResolver resolver;
  private final @Nullable ZetaFixture fixture;
  private final ZetaCacheInterceptor interceptor;

  private AnnotationHarness(
    @Nullable ZetaFixture fixture,
    boolean ownsFixture,
    Zeta zeta,
    HotKeyCache cache,
    PlanResolver resolver
  ) {
    this.fixture = fixture;
    this.ownsFixture = ownsFixture;
    this.resolver = Objects.requireNonNull(resolver, "resolver must not be null");
    this.interceptor = new ZetaCacheInterceptor(
      Objects.requireNonNull(zeta, "zeta must not be null"),
      Objects.requireNonNull(cache, "cache must not be null"),
      resolver
    );
  }

  /** Creates a harness owning a fresh default {@link ZetaFixture}. */
  public static AnnotationHarness create() {
    ZetaFixture created = ZetaFixture.create();
    return new AnnotationHarness(created, true, created.zeta(), created.cache(), new PlanResolver(null));
  }

  /** Creates a harness bound to {@code fixture} without taking ownership of its lifecycle. */
  public static AnnotationHarness create(ZetaFixture fixture) {
    Objects.requireNonNull(fixture, "fixture must not be null");
    return new AnnotationHarness(fixture, false, fixture.zeta(), fixture.cache(), new PlanResolver(null));
  }

  /** Creates a harness bound to {@code fixture} with placeholder resolution via {@code beanFactory}. */
  public static AnnotationHarness create(ZetaFixture fixture, @Nullable BeanFactory beanFactory) {
    Objects.requireNonNull(fixture, "fixture must not be null");
    return new AnnotationHarness(fixture, false, fixture.zeta(), fixture.cache(), new PlanResolver(beanFactory));
  }

  /** Creates a harness over explicit {@code zeta}, {@code cache}, and {@code resolver} instances. */
  public static AnnotationHarness create(Zeta zeta, HotKeyCache cache, PlanResolver resolver) {
    return new AnnotationHarness(null, false, zeta, cache, resolver);
  }

  /** Creates a Spring proxy around {@code target} with the cache advisor ahead of {@code extraAdvices}. */
  @SuppressWarnings("unchecked")
  public <T> T proxy(T target, MethodInterceptor... extraAdvices) {
    ProxyFactory factory = new ProxyFactory(target);
    factory.addAdvisor(advisor());
    for (MethodInterceptor advice : extraAdvices) {
      factory.addAdvisor(new DefaultPointcutAdvisor(advice));
    }
    return (T) factory.getProxy();
  }

  /** Creates a JDK dynamic proxy exposing {@code interfaces} around {@code target}. */
  public <T> T jdkProxy(T target, Class<?>... interfaces) {
    return jdkProxyWith(target, interfaces);
  }

  /** Creates a JDK dynamic proxy exposing {@code interfaces} with extra advice behind the cache advisor. */
  @SuppressWarnings("unchecked")
  public <T> T jdkProxyWith(T target, Class<?>[] interfaces, MethodInterceptor... extraAdvices) {
    ProxyFactory factory = new ProxyFactory();
    factory.setTarget(target);
    factory.setInterfaces(interfaces);
    factory.addAdvisor(advisor());
    for (MethodInterceptor advice : extraAdvices) {
      factory.addAdvisor(new DefaultPointcutAdvisor(advice));
    }
    return (T) factory.getProxy();
  }

  /** Builds a fresh {@link ZetaCacheAdvisor} bound to this harness's resolver and interceptor. */
  public ZetaCacheAdvisor advisor() {
    ZetaCacheAdvisor advisor = new ZetaCacheAdvisor(resolver);
    advisor.setAdvice(interceptor);
    return advisor;
  }

  /** Returns the interceptor wired into created proxies. */
  public ZetaCacheInterceptor interceptor() {
    return interceptor;
  }

  /** Returns the plan resolver shared by advisors and the interceptor. */
  public PlanResolver resolver() {
    return resolver;
  }

  /** Returns the backing {@link ZetaFixture}, or {@code null} when constructed from explicit collaborators. */
  public @Nullable ZetaFixture fixture() {
    return fixture;
  }

  /** Closes the backing {@link ZetaFixture} only when this harness created it. */
  @Override
  public void close() {
    if (ownsFixture && fixture != null) {
      fixture.close();
    }
  }
}
