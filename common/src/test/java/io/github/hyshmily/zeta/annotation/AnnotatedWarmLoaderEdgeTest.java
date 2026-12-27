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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

/** Edge-case tests for {@link AnnotatedWarmLoader} TTL declarations, bean lookup failures, and advisor warnings. */
@ZetaUnitTest
class AnnotatedWarmLoaderEdgeTest {

  static class PermanentNoSoftService {

    @ZetaCached(key = "'perm:' + #p0", pattern = "perm:*", hardTtl = "permanent", softTtl = "off")
    public String load(String id) {
      return "p-" + id;
    }
  }

  interface ParentPort {
    String ping();
  }

  interface ChildPort extends ParentPort {
    @ZetaCached(key = "'child:' + #p0", pattern = "child:*")
    String load(String id);
  }

  static class ChildPortImpl implements ChildPort {

    @Override
    public String ping() {
      return "pong";
    }

    @Override
    public String load(String id) {
      return "c-" + id;
    }
  }

  static class AdvisedService {

    @ZetaCached(key = "'adv:' + #p0", pattern = "adv:*")
    public String load(String id) {
      return "a-" + id;
    }
  }

  private static KeyPolicyStore newStore() {
    return new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
  }

  @Test
  void declaresPermanentHardTtlAndDisabledSoftTtl() throws Exception {
    PlanResolver resolver = new PlanResolver(null);
    Method read = PermanentNoSoftService.class.getMethod("load", String.class);
    assertThat(resolver.matches(read, PermanentNoSoftService.class)).isTrue();

    KeyPolicyStore store = newStore();
    StaticListableBeanFactory factory = new StaticListableBeanFactory();
    factory.addBean("perm", new PermanentNoSoftService());
    new AnnotatedWarmLoader(factory, resolver, DefaultKeyPolicyRegistry.create(store)).bindAll();
    store.validateAndFreeze();

    assertThat(store.resolvePattern("perm:*").ttl().hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(store.resolvePattern("perm:*").ttl().softTtlMs()).isZero();
  }

  @Test
  void reportsMissingAndAmbiguousBeansAndResolvesSingletonSubinterface() throws Exception {
    PlanResolver missingResolver = new PlanResolver(null);
    assertThat(
      missingResolver.matches(AdvisedService.class.getMethod("load", String.class), AdvisedService.class)
    ).isTrue();
    KeyPolicyStore missingStore = newStore();
    AnnotatedWarmLoader missingLoader = new AnnotatedWarmLoader(
      new StaticListableBeanFactory(),
      missingResolver,
      DefaultKeyPolicyRegistry.create(missingStore)
    );
    assertThatThrownBy(missingLoader::bindAll)
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("has no bean of type");

    StaticListableBeanFactory dupFactory = new StaticListableBeanFactory();
    dupFactory.addBean("first", new AdvisedService());
    dupFactory.addBean("second", new AdvisedService());
    assertThatThrownBy(() ->
      new AnnotatedWarmLoader(dupFactory, missingResolver, DefaultKeyPolicyRegistry.create(newStore())).bindAll()
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("matches several beans");

    PlanResolver ifaceResolver = new PlanResolver(null);
    assertThat(ifaceResolver.matches(ChildPort.class.getMethod("load", String.class), ChildPort.class)).isTrue();
    DefaultListableBeanFactory singletonFactory = new DefaultListableBeanFactory();
    singletonFactory.registerBeanDefinition(
      "parentTyped",
      new RootBeanDefinition(ParentPort.class, ChildPortImpl::new)
    );
    singletonFactory.getBean("parentTyped");
    KeyPolicyStore ifaceStore = newStore();
    new AnnotatedWarmLoader(singletonFactory, ifaceResolver, DefaultKeyPolicyRegistry.create(ifaceStore)).bindAll();
    ifaceStore.validateAndFreeze();
    assertThat(ifaceStore.resolvePattern("child:*").loader().load("child:7")).isEqualTo("c-7");
  }

  @Test
  void warnsWhenCustomAdvisorMatchesSelfWarmedMethodOnProxiedBean() throws Exception {
    PlanResolver resolver = new PlanResolver(null);
    assertThat(resolver.matches(AdvisedService.class.getMethod("load", String.class), AdvisedService.class)).isTrue();

    ProxyFactory proxyFactory = new ProxyFactory(new AdvisedService());
    proxyFactory.setProxyTargetClass(true);
    MethodInterceptor customAdvice = invocation -> invocation.proceed();
    proxyFactory.addAdvisor(new DefaultPointcutAdvisor(customAdvice));
    Object proxied = proxyFactory.getProxy();

    Logger logger = (Logger) LoggerFactory.getLogger(AnnotatedWarmLoader.class);
    List<String> warnings = new CopyOnWriteArrayList<>();
    AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {
      @Override
      protected void append(ILoggingEvent event) {
        if (event.getLevel().isGreaterOrEqual(Level.WARN)) {
          warnings.add(event.getFormattedMessage());
        }
      }
    };
    appender.start();
    logger.addAppender(appender);
    try {
      StaticListableBeanFactory factory = new StaticListableBeanFactory();
      factory.addBean("advised", proxied);
      KeyPolicyStore store = newStore();
      new AnnotatedWarmLoader(factory, resolver, DefaultKeyPolicyRegistry.create(store)).bindAll();
      assertThat(warnings).anyMatch(msg -> msg.contains("cannot run for it"));
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }
}
