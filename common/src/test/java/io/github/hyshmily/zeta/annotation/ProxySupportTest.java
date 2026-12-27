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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.aop.SpringProxy;
import org.springframework.aop.TargetClassAware;
import org.springframework.aop.TargetSource;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.AopInfrastructureBean;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.DefaultIntroductionAdvisor;
import org.springframework.aop.support.DelegatingIntroductionInterceptor;
import org.springframework.core.DecoratingProxy;

/**
 * Contracts for {@link ProxySupport}: multi-level JDK and CGLIB unwrapping, view classification,
 * {@link ProxySupport#deepestSingletonTarget(Object)}, and cycle termination without invoking
 * proxy {@code equals}/{@code hashCode}.
 */
@ZetaUnitTest
class ProxySupportTest {

  interface BaseApi {
    String load(String id);
  }

  interface ChildApi extends BaseApi {}

  interface MixinApi {
    String tag();
  }

  static class PlainService implements ChildApi {

    @Override
    public String load(String id) {
      return "plain-" + id;
    }
  }

  static class BaseOnlyService implements BaseApi {

    @Override
    public String load(String id) {
      return "base-" + id;
    }
  }

  static class MixinImpl implements MixinApi {

    @Override
    public String tag() {
      return "mixin";
    }
  }

  @Test
  void unwrapAndChainWalkMultiLevelJdkAndCglibProxies() throws NoSuchMethodException {
    PlainService target = new PlainService();
    Method load = BaseApi.class.getMethod("load", String.class);

    ProxyFactory cglibFactory = new ProxyFactory(target);
    cglibFactory.setProxyTargetClass(true);
    PlainService cglib = (PlainService) cglibFactory.getProxy();

    ProxyFactory jdkFactory = new ProxyFactory(cglib);
    jdkFactory.setInterfaces(ChildApi.class);
    jdkFactory.addAdvisor(
      new DefaultIntroductionAdvisor(new DelegatingIntroductionInterceptor(new MixinImpl()), MixinApi.class)
    );
    ChildApi outer = (ChildApi) jdkFactory.getProxy();

    assertThat(ProxySupport.unwrap(null, load)).isNull();
    assertThat(ProxySupport.unwrap(target, load)).isSameAs(target);
    assertThat(ProxySupport.unwrap(outer, load)).isSameAs(target);

    ProxySupport.Chain chain = ProxySupport.chain(outer, load);
    assertThat(chain.target()).isSameAs(target);
    assertThat(chain.layers()).containsExactly((Advised) outer, (Advised) cglib);
  }

  @Test
  void unwrapStopsWhenInnerTargetOmitsRequiredView() throws NoSuchMethodException {
    BaseOnlyService base = new BaseOnlyService();
    Method childLoad = BaseApi.class.getMethod("load", String.class);

    ProxyFactory innerFactory = new ProxyFactory(base);
    innerFactory.setInterfaces(ChildApi.class);
    ChildApi inner = (ChildApi) innerFactory.getProxy();

    ProxyFactory outerFactory = new ProxyFactory(inner);
    outerFactory.setInterfaces(ChildApi.class);
    ChildApi outer = (ChildApi) outerFactory.getProxy();

    assertThat(ProxySupport.unwrap(outer, childLoad)).isSameAs(inner);
    assertThat(ProxySupport.chain(outer, childLoad).layers()).containsExactly((Advised) outer, (Advised) inner);
  }

  @Test
  void unwrapStopsAtDynamicTargetSource() throws NoSuchMethodException {
    PlainService target = new PlainService();
    Method load = BaseApi.class.getMethod("load", String.class);
    ProxyFactory factory = new ProxyFactory();
    factory.setInterfaces(ChildApi.class);
    factory.setTargetSource(dynamicSource(PlainService.class, target));
    ChildApi proxy = (ChildApi) factory.getProxy();

    assertThat(ProxySupport.unwrap(proxy, load)).isSameAs(proxy);
    assertThat(ProxySupport.chain(proxy, load).layers()).containsExactly((Advised) proxy);
  }

  @Test
  void deepestSingletonTargetUnwrapsNestedJdkAndCglibAndRejectsDynamicSources() {
    PlainService target = new PlainService();
    ProxyFactory cglibFactory = new ProxyFactory(target);
    cglibFactory.setProxyTargetClass(true);
    Object cglib = cglibFactory.getProxy();

    ProxyFactory jdkFactory = new ProxyFactory(cglib);
    jdkFactory.setInterfaces(ChildApi.class);
    Object outer = jdkFactory.getProxy();

    assertThat(ProxySupport.deepestSingletonTarget(target)).isSameAs(target);
    assertThat(ProxySupport.deepestSingletonTarget(outer)).isSameAs(target);

    ProxyFactory dynamicFactory = new ProxyFactory();
    dynamicFactory.setInterfaces(ChildApi.class);
    dynamicFactory.setTargetSource(dynamicSource(PlainService.class, target));
    assertThat(ProxySupport.deepestSingletonTarget(dynamicFactory.getProxy())).isNull();
  }

  @Test
  void cyclicProxiesTerminateWithoutCallingEqualsOrHashCode() throws NoSuchMethodException {
    Method load = BaseApi.class.getMethod("load", String.class);
    AtomicInteger equalityCalls = new AtomicInteger();

    AtomicReference<Object> selfRef = new AtomicReference<>();
    Object self = advisedProxy(selfRef, equalityCalls, ChildApi.class);
    selfRef.set(self);

    assertThat(ProxySupport.deepestSingletonTarget(self)).isNull();
    assertThat(ProxySupport.unwrap(self, load)).isSameAs(self);
    assertThat(ProxySupport.chain(self, load).layers()).satisfiesExactly(layer -> assertThat(layer).isSameAs(self));

    AtomicReference<Object> aRef = new AtomicReference<>();
    AtomicReference<Object> bRef = new AtomicReference<>();
    Object a = advisedProxy(aRef, equalityCalls, ChildApi.class);
    Object b = advisedProxy(bRef, equalityCalls, ChildApi.class);
    aRef.set(b);
    bRef.set(a);

    assertThat(ProxySupport.deepestSingletonTarget(a)).isNull();
    assertThat(ProxySupport.unwrap(a, load)).isSameAs(b);
    assertThat(ProxySupport.chain(a, load).layers()).satisfiesExactly(
      layer -> assertThat(layer).isSameAs(a),
      layer -> assertThat(layer).isSameAs(b)
    );

    AtomicReference<Object> cRef = new AtomicReference<>();
    AtomicReference<Object> dRef = new AtomicReference<>();
    AtomicReference<Object> eRef = new AtomicReference<>();
    Object c = advisedProxy(cRef, equalityCalls, ChildApi.class);
    Object d = advisedProxy(dRef, equalityCalls, ChildApi.class);
    Object e = advisedProxy(eRef, equalityCalls, ChildApi.class);
    cRef.set(d);
    dRef.set(e);
    eRef.set(d);

    assertThat(ProxySupport.deepestSingletonTarget(c)).isNull();
    assertThat(ProxySupport.unwrap(c, load)).isSameAs(e);
    assertThat(ProxySupport.chain(c, load).layers()).satisfiesExactly(
      layer -> assertThat(layer).isSameAs(c),
      layer -> assertThat(layer).isSameAs(d),
      layer -> assertThat(layer).isSameAs(e)
    );
    assertThat(equalityCalls).hasValue(0);
  }

  @Test
  void classificationAndInterfaceViewHelpersHandlePlainJdkAndInfrastructureTypes() {
    PlainService plain = new PlainService();
    ProxyFactory cglibFactory = new ProxyFactory(plain);
    cglibFactory.setProxyTargetClass(true);
    Object cglib = cglibFactory.getProxy();

    ProxyFactory jdkFactory = new ProxyFactory(plain);
    jdkFactory.setInterfaces(ChildApi.class, BaseApi.class);
    Object jdk = jdkFactory.getProxy();

    Object bareJdk = Proxy.newProxyInstance(
      ChildApi.class.getClassLoader(),
      new Class<?>[] { ChildApi.class, BaseApi.class },
      (proxy, method, args) ->
        switch (method.getName()) {
          case "equals" -> proxy == args[0];
          case "hashCode" -> System.identityHashCode(proxy);
          case "toString" -> "BareJdk@" + Integer.toHexString(System.identityHashCode(proxy));
          default -> null;
        }
    );

    assertThat(ProxySupport.isPlain(PlainService.class)).isTrue();
    assertThat(ProxySupport.isPlain(cglib.getClass())).isFalse();
    assertThat(ProxySupport.isPlain(jdk.getClass())).isFalse();
    assertThat(ProxySupport.isPlain(bareJdk.getClass())).isFalse();

    assertThat(ProxySupport.isProxy(plain)).isFalse();
    assertThat(ProxySupport.isProxy(cglib)).isTrue();
    assertThat(ProxySupport.isProxy(jdk)).isTrue();
    assertThat(ProxySupport.isProxy(bareJdk)).isTrue();

    assertThat(ProxySupport.isInfrastructure(SpringProxy.class)).isTrue();
    assertThat(ProxySupport.isInfrastructure(Advised.class)).isTrue();
    assertThat(ProxySupport.isInfrastructure(DecoratingProxy.class)).isTrue();
    assertThat(ProxySupport.isInfrastructure(AopInfrastructureBean.class)).isTrue();
    assertThat(ProxySupport.isInfrastructure(TargetClassAware.class)).isTrue();
    assertThat(ProxySupport.isInfrastructure(ChildApi.class)).isFalse();

    assertThat(ProxySupport.maximalBusinessInterfaces(jdk.getClass())).containsExactly(ChildApi.class);
    assertThat(ProxySupport.mostSpecificInterface(jdk.getClass().getInterfaces(), BaseApi.class)).isEqualTo(
      ChildApi.class
    );
    assertThat(ProxySupport.targetClass(null, BaseApi.class)).isEqualTo(BaseApi.class);
    assertThat(ProxySupport.targetClass(bareJdk, BaseApi.class)).isEqualTo(ChildApi.class);
    assertThat(ProxySupport.targetClass(plain, BaseApi.class)).isEqualTo(PlainService.class);
  }

  private static TargetSource dynamicSource(Class<?> type, Object target) {
    return new TargetSource() {
      @Override
      public Class<?> getTargetClass() {
        return type;
      }

      @Override
      public boolean isStatic() {
        return false;
      }

      @Override
      public Object getTarget() {
        return target;
      }

      @Override
      public void releaseTarget(Object released) {}
    };
  }

  private static Object advisedProxy(AtomicReference<Object> targetRef, AtomicInteger equalityCalls, Class<?> view) {
    return Proxy.newProxyInstance(
      view.getClassLoader(),
      new Class<?>[] { view, Advised.class },
      (proxy, method, args) -> {
        String name = method.getName();
        if ("getTargetSource".equals(name)) {
          return new org.springframework.aop.target.SingletonTargetSource(targetRef.get());
        }
        if ("getProxiedInterfaces".equals(name)) {
          return new Class<?>[] { view };
        }
        if ("getTargetClass".equals(name)) {
          return view;
        }
        if ("equals".equals(name) || "hashCode".equals(name)) {
          equalityCalls.incrementAndGet();
          throw new AssertionError("ProxySupport must not invoke " + name + " on a proxy");
        }
        if ("toString".equals(name)) {
          return "AdvisedProxy(" + view.getSimpleName() + ")";
        }
        return null;
      }
    );
  }
}
