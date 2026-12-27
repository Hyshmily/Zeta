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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.List;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.aop.Advisor;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.core.OrderComparator;
import org.springframework.core.Ordered;

/**
 * Advice-order and pointcut contracts.
 *
 * <p>Two properties are load-bearing and both are asserted here:
 *
 * <ul>
 *   <li><b>Method security stays outer.</b> A rejection must surface to the
 *       caller and must not be masked by a cache read — otherwise an
 *       unauthenticated caller would trigger the business load.</li>
 *   <li><b>The transaction advice stays inner.</b> The cache side effect of a
 *       write or an after-the-fact invalidation must happen after the
 *       transaction completed, so a rollback can never leave a stale/partial
 *       entry behind. The body itself still runs inside the transaction
 *       because the read's loader proceeds into it.</li>
 * </ul>
 */
@ZetaUnitTest
@DisplayName("ZetaCacheAdvisor")
class ZetaCacheAdvisorTest {

  private Zeta zeta;
  private HotKeyCache cache;
  private PlanResolver resolver;
  private ZetaCacheInterceptor interceptor;
  private ZetaCacheAdvisor advisor;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    cache = mock(HotKeyCache.class);
    resolver = new PlanResolver(null);
    interceptor = new ZetaCacheInterceptor(zeta, cache, resolver);
    advisor = new ZetaCacheAdvisor(resolver);
    advisor.setAdvice(interceptor);
  }

  /**
   * Build the proxy the way Spring's auto-proxy creator does: collect the
   * advisors, sort them by order, and register the sorted list. Manual
   * {@code addAdvice} would preserve insertion order and make the ordering
   * assertions meaningless.
   */
  @SuppressWarnings("unchecked")
  private <T> T proxy(T target, MethodInterceptor... otherAdvices) {
    List<Advisor> advisors = new ArrayList<>();
    advisors.add(advisor);
    for (MethodInterceptor other : otherAdvices) {
      DefaultPointcutAdvisor wrapper = new DefaultPointcutAdvisor(other);
      if (other instanceof Ordered ordered) {
        wrapper.setOrder(ordered.getOrder());
      }
      advisors.add(wrapper);
    }
    advisors.sort(OrderComparator.INSTANCE);
    ProxyFactory factory = new ProxyFactory(target);
    factory.addAdvisors(advisors);
    return (T) factory.getProxy();
  }

  private void readRunsBody() {
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      CacheLoader<Object> loader = invocation.getArgument(1);
      return loader.load(invocation.getArgument(0));
    });
  }

  @Test
  @DisplayName("the advice sits between method security (order 100) and the transaction interceptor")
  void adviceOrderWindow() {
    assertThat(ZetaCacheAdvisor.ADVICE_ORDER).as("inside method security").isGreaterThan(100);
    assertThat(ZetaCacheAdvisor.ADVICE_ORDER)
      .as("outside the default transaction interceptor")
      .isLessThan(Ordered.LOWEST_PRECEDENCE);
  }

  static final class DeniedException extends RuntimeException {

    DeniedException() {
      super("denied");
    }
  }

  /** Models {@code @PreAuthorize}: order 100 is Spring Security's method-security order. */
  static final class SecurityAdvice implements MethodInterceptor, Ordered {

    @Override
    public Object invoke(MethodInvocation invocation) {
      throw new DeniedException();
    }

    @Override
    public int getOrder() {
      return 100;
    }
  }

  static class SecuredService {

    @ZetaCached(key = "'orders:' + #p0")
    public String load(String id) {
      return "real-" + id;
    }
  }

  @Test
  @DisplayName("a method-security rejection is never turned into a cache read")
  void securityRejectionRunsFirst() {
    readRunsBody();
    SecuredService service = proxy(new SecuredService(), new SecurityAdvice());

    assertThatThrownBy(() -> service.load("42")).isInstanceOf(DeniedException.class);
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  /** Models {@code TransactionInterceptor}: default order, so it runs inside the cache advice. */
  static final class TransactionAdvice implements MethodInterceptor, Ordered {

    private final int[] depth;

    private final int[] bodyDepth;

    private TransactionAdvice(int[] depth, int[] bodyDepth) {
      this.depth = depth;
      this.bodyDepth = bodyDepth;
    }

    @Override
    public Object invoke(MethodInvocation invocation) throws Throwable {
      depth[0]++;
      try {
        bodyDepth[0] = depth[0];
        return invocation.proceed();
      } finally {
        depth[0]--;
      }
    }

    @Override
    public int getOrder() {
      return Ordered.LOWEST_PRECEDENCE;
    }
  }

  static class TransactionalReader {

    @ZetaCached(key = "'users:' + #p0")
    public String load(String id) {
      return "v-" + id;
    }
  }

  static class TransactionalWriter {

    @ZetaPut(key = "'users:' + #p0")
    public String save(String id) {
      return "saved-" + id;
    }
  }

  static class TransactionalInvalidator {

    @ZetaInvalidate(key = "'users:' + #p0", beforeInvocation = true)
    public String rename(String id) {
      return "renamed-" + id;
    }
  }

  @Test
  @DisplayName("cache side effects bracket the transaction: the body runs inside it, write/invalidate outside")
  void cacheSideEffectsBracketTheTransaction() throws Throwable {
    int[] depth = { 0 };
    int[] bodyDepth = { -1 };
    TransactionAdvice tx = new TransactionAdvice(depth, bodyDepth);

    // Read: the engine call and the loader run before the transaction advice is
    // entered; the body runs inside it (depth 1), which is the contract that
    // lets a cached method still see its transaction.
    int[] engineDepth = { -1 };
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      engineDepth[0] = depth[0];
      CacheLoader<Object> loader = invocation.getArgument(1);
      return loader.load(invocation.getArgument(0));
    });
    proxy(new TransactionalReader(), tx).load("42");
    assertThat(engineDepth[0]).isZero();
    assertThat(bodyDepth[0]).isEqualTo(1);

    // Write: the body runs inside the transaction, the cache write after it.
    int[] putDepth = { -1 };
    doAnswer(invocation -> {
      putDepth[0] = depth[0];
      return null;
    })
      .when(zeta)
      .put(anyString(), any(), any(PutPolicy.class));
    proxy(new TransactionalWriter(), tx).save("42");
    assertThat(bodyDepth[0]).isEqualTo(1);
    assertThat(putDepth[0]).isZero();

    // Invalidation before the body is the same fact: it runs before the
    // transaction starts, so it cannot be deferred to after-commit.
    int[] invalidateDepth = { -1 };
    doAnswer(invocation -> {
      invalidateDepth[0] = depth[0];
      return null;
    })
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));
    proxy(new TransactionalInvalidator(), tx).rename("42");
    assertThat(invalidateDepth[0]).isZero();
    assertThat(bodyDepth[0]).isEqualTo(1);
  }

  static class VerbService {

    @ZetaCached(key = "'users:' + #p0")
    public String read(String id) {
      return id;
    }

    @ZetaPut(key = "'users:' + #p0")
    public String write(String id) {
      return id;
    }

    @ZetaInvalidate(key = "'users:' + #p0")
    public String remove(String id) {
      return id;
    }

    public String plain(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + #p0")
    public static String staticRead(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + #p0")
    private String privateRead(String id) {
      return id;
    }

    public String callPrivate(String id) {
      return privateRead(id);
    }
  }

  @Test
  @DisplayName("the class filter skips infrastructure but admits business classes and JDK proxies")
  void classFilterSkipsInfrastructure() {
    var filter = advisor.getPointcut().getClassFilter();
    Class<?> proxyClass = java.lang.reflect.Proxy.newProxyInstance(
      Runnable.class.getClassLoader(),
      new Class<?>[] { Runnable.class },
      (proxy, method, args) ->
        switch (method.getName()) {
          case "equals" -> proxy == args[0];
          case "hashCode" -> System.identityHashCode(proxy);
          case "toString" -> "FilterProbe@" + Integer.toHexString(System.identityHashCode(proxy));
          default -> null;
        }
    ).getClass();

    assertThat(filter.matches(String.class)).isFalse();
    assertThat(filter.matches(VerbService.class)).isTrue();
    assertThat(filter.matches(proxyClass)).isTrue();
    assertThat(filter.matches(org.springframework.data.zeta.RepositoryImplementation.class))
      .as("a repository's default implementation is where its business interface's advice applies")
      .isTrue();
  }

  @Test
  @DisplayName("the pointcut matches only non-static, non-private verb methods")
  void pointcutMatchesVerbMethodsOnly() throws NoSuchMethodException {
    Class<VerbService> type = VerbService.class;
    assertThat(matches(type.getMethod("read", String.class))).isTrue();
    assertThat(matches(type.getMethod("write", String.class))).isTrue();
    assertThat(matches(type.getMethod("remove", String.class))).isTrue();
    assertThat(matches(type.getMethod("plain", String.class))).isFalse();
    assertThat(matches(type.getMethod("staticRead", String.class))).isFalse();
    assertThat(proxy(new VerbService()).callPrivate("42")).isEqualTo("42");
    verify(cache, never()).getIfFresh(anyString(), anyBoolean());
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  static class InvalidVerbService {

    @ZetaCached(key = "'users:' + 'unclosed")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a matching pointcut resolves the plan: a bad verb fails while the proxy is built")
  void pointcutValidatesAtMatchTime() throws NoSuchMethodException {
    java.lang.reflect.Method method = InvalidVerbService.class.getMethod("load", String.class);

    assertThatThrownBy(() -> matches(method))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot be parsed");
    assertThatThrownBy(() -> matches(method))
      .as("a failed scan is not recorded as a validated class")
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot be parsed");
  }

  static class PartiallyInvalidService {

    @ZetaCached(key = "'users:' + #p0")
    public String good(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + #p0")
    @ZetaPut(key = "'users:' + #p0")
    public String bad(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("the first matching method validates every candidate method of the class")
  void firstMatchValidatesTheWholeClass() throws Exception {
    java.lang.reflect.Method good = PartiallyInvalidService.class.getMethod("good", String.class);

    assertThatThrownBy(() -> matches(good))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("mutually exclusive");
    assertThatThrownBy(() -> matches(good))
      .as("a failed scan records no plan, so the retry re-validates the whole class")
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("mutually exclusive");
  }

  interface DualKeyReader {
    String load(String id);
  }

  static class DualKeyReaderImpl implements DualKeyReader {

    @Override
    @ZetaCached(key = "'users:' + #p0")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("an interface method and its implementation share one cached plan")
  void interfaceAndImplementationShareThePlan() throws Exception {
    java.lang.reflect.Method implementation = DualKeyReaderImpl.class.getMethod("load", String.class);
    java.lang.reflect.Method declared = DualKeyReader.class.getMethod("load", String.class);

    assertThat(matches(implementation)).isTrue();
    CachePlan implPlan = resolver.lookupPlanForMethod(implementation, DualKeyReaderImpl.class);
    CachePlan declaredPlan = resolver.lookupPlanForMethod(declared, DualKeyReaderImpl.class);

    assertThat(implPlan).isNotNull();
    assertThat(declaredPlan)
      .as("the interface verb reuses the implementation's plan instead of compiling it twice")
      .isSameAs(implPlan);
  }

  private boolean matches(java.lang.reflect.Method method) {
    return advisor.getPointcut().getMethodMatcher().matches(method, method.getDeclaringClass());
  }
}
