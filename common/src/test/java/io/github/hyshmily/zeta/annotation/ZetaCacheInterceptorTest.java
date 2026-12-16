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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.*;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.ProxyMethodInvocation;
import org.springframework.aop.TargetSource;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.AopConfigException;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.aop.support.DefaultIntroductionAdvisor;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.aop.support.DelegatingIntroductionInterceptor;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.expression.spel.SpelEvaluationException;

@DisplayName("ZetaCacheInterceptor")
class ZetaCacheInterceptorTest {

  /** The flat key an attribute such as {@code "'users:' + #id"} produces. */
  private static String key(String family, Object value) {
    return family + ":" + value;
  }

  private Zeta zeta;
  private HotKeyCache cache;
  private PlanResolver resolver;
  private ZetaCacheInterceptor interceptor;

  /** What the last simulated engine read received. */
  private String lastKey;
  private CacheLoader<String, Object> lastLoader;
  private GetPolicy lastOptions;

  /** Simulated L1 state: {@code hit} serves {@code hitValue} without running the loader. */
  private boolean hit;
  private Object hitValue;

  /** What the simulated engine observed from the loader on a miss. */
  private Boolean lastShouldCache;

  /** What the simulated engine saw the loader throw, or {@code null} when it returned. */
  private Throwable lastLoadFailure;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    cache = mock(HotKeyCache.class);
    resolver = new PlanResolver(null);
    interceptor = new ZetaCacheInterceptor(zeta, cache, resolver);
    when(zeta.get(anyString(), any(CacheLoader.class), any(GetPolicy.class))).thenAnswer(invocation -> {
      lastKey = invocation.getArgument(0);
      lastLoader = invocation.getArgument(1);
      lastOptions = invocation.getArgument(2);
      if (hit) {
        return hitValue;
      }
      try {
        Object loaded = lastLoader.load(lastKey);
        lastShouldCache = lastLoader.isCacheable(lastKey, loaded);
        return loaded;
      } catch (RuntimeException failure) {
        lastLoadFailure = failure;
        throw failure;
      }
    });
  }

  @SuppressWarnings("unchecked")
  private <T> T proxy(T target, MethodInterceptor... otherAdvices) {
    ProxyFactory factory = new ProxyFactory(target);
    factory.addAdvisor(cacheAdvisor());
    for (MethodInterceptor other : otherAdvices) {
      factory.addAdvisor(new DefaultPointcutAdvisor(other));
    }
    return (T) factory.getProxy();
  }

  private ZetaCacheAdvisor cacheAdvisor() {
    ZetaCacheAdvisor advisor = new ZetaCacheAdvisor(resolver);
    advisor.setAdvice(interceptor);
    return advisor;
  }

  /** A JDK dynamic proxy: the invocation reports the interface method, not the implementation. */
  @SuppressWarnings("unchecked")
  private <T> T jdkProxy(T target, Class<?>... interfaces) {
    return jdkProxyWith(target, interfaces);
  }

  /** A JDK dynamic proxy carrying extra advice behind the cache advice, in declaration order. */
  @SuppressWarnings("unchecked")
  private <T> T jdkProxyWith(T target, Class<?>[] interfaces, MethodInterceptor... advices) {
    ProxyFactory factory = new ProxyFactory();
    factory.setTarget(target);
    factory.setInterfaces(interfaces);
    factory.addAdvisor(cacheAdvisor());
    for (MethodInterceptor advice : advices) {
      factory.addAdvisor(new DefaultPointcutAdvisor(advice));
    }
    return (T) factory.getProxy();
  }

  private void missRunsBody() {
    hit = false;
    hitValue = null;
  }

  private void hitServes(Object value) {
    hit = true;
    hitValue = value;
  }

  /**
   * Proxy creation wraps pointcut validation failures in {@link AopConfigException}; assert through the
   * wrapper to the interceptor's own diagnosis.
   */
  private static void assertRejectedAtStartup(ThrowingCallable call, String... messageFragments) {
    Throwable thrown = catchThrowable(call);
    assertThat(thrown).isInstanceOf(AopConfigException.class);
    Throwable diagnosis = thrown;
    while (diagnosis != null && !(diagnosis instanceof IllegalStateException)) {
      diagnosis = diagnosis.getCause();
    }
    assertThat(diagnosis).as("startup validation diagnosis").isInstanceOf(IllegalStateException.class);
    for (String fragment : messageFragments) {
      assertThat(diagnosis.getMessage()).contains(fragment);
    }
  }

  // ---------------------------------------------------------------------
  // @ZetaCached: the read
  // ---------------------------------------------------------------------

  static class UserReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  @Test
  @DisplayName("a miss runs the body once and serves it under the expression's flat key")
  void missRunsBodyUnderTheFlatKey() {
    UserReader target = new UserReader();
    missRunsBody();

    assertThat(proxy(target).load("42")).isEqualTo("real-42");
    assertThat(target.calls).hasValue(1);
    assertThat(lastKey).isEqualTo(key("users", "42"));
    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.SOFT_REFRESH);
    assertThat(lastOptions.report()).isTrue();
    assertThat(lastOptions.callerRunsLoader()).isTrue();
    assertThat(lastOptions.hardTtlMs().getAsLong()).isZero();
    assertThat(lastOptions.softTtlMs().getAsLong()).isZero();
  }

  @Test
  @DisplayName("a hit is served without running the body")
  void hitNeverRunsBody() {
    UserReader target = new UserReader();
    hitServes("cached-42");

    assertThat(proxy(target).load("42")).isEqualTo("cached-42");
    assertThat(target.calls).hasValue(0);
    assertThat(lastKey).isEqualTo(key("users", "42"));
  }

  @Test
  @DisplayName("a fresh hit is served before a loader, its snapshot or its TTL suppliers exist")
  void freshHitSkipsTheLoader() {
    UserReader target = new UserReader();
    when(cache.getIfFresh(key("users", "42"), true)).thenReturn("probe-42");

    assertThat(proxy(target).load("42")).isEqualTo("probe-42");
    assertThat(target.calls).hasValue(0);
    verify(zeta, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class));
  }

  @Test
  @DisplayName("a fresh hit carries the declared report flag into the probe")
  void freshHitCarriesTheDeclaredReportFlag() {
    QuietReader service = proxy(new QuietReader());
    when(cache.getIfFresh(key("audit", "42"), false)).thenReturn("v-42");

    assertThat(service.load("42")).isEqualTo("v-42");
    // The probe is the only path a fresh hit takes, so propagating `report = false` keeps
    // non-reporting reads out of the detection signal on the fastest path.
    verify(cache).getIfFresh(key("audit", "42"), false);
  }

  @Test
  @DisplayName("a fresh hit of an Optional method is rewrapped exactly once")
  void freshHitOfAnOptionalMethodWrapsOnce() {
    NestedOptionalReader service = proxy(new NestedOptionalReader());
    when(cache.getIfFresh(key("users", "42"), true)).thenReturn(Optional.of("v-42"));

    assertThat(service.load("42")).isEqualTo(Optional.of(Optional.of("v-42")));
    verify(zeta, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class));
  }

  static class QuietReader {

    @ZetaCached(key = "'audit:' + (#p0)", report = false)
    public String load(String id) {
      return "loaded-" + id;
    }
  }

  static class TtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p0 == 'vip' ? 1000 : 5", softTtl = "7")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("TTL attributes stay lazy: a digit literal is a constant, an expression is evaluated on demand")
  void ttlOverridesAreLazy() {
    TtlService service = proxy(new TtlService());

    missRunsBody();
    service.load("vip");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(1000L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(7L);

    missRunsBody();
    service.load("normal");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(5L);
  }

  static class StaticTtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "60000", softTtl = "5000")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("two constant TTLs prebuild one options instance: a read allocates no TTL supplier and no record")
  void constantTtlsShareOnePrebuiltOptions() {
    StaticTtlService service = proxy(new StaticTtlService());

    missRunsBody();
    service.load("a");
    GetPolicy first = lastOptions;
    missRunsBody();
    service.load("b");

    assertThat(lastOptions).isSameAs(first);
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(60_000L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(5_000L);
  }

  @Test
  @DisplayName("a mixed literal/expression pair reuses the prebuilt constant supplier across calls")
  void mixedTtlsReuseTheConstantSupplier() {
    TtlService service = proxy(new TtlService());

    missRunsBody();
    service.load("a");
    GetPolicy first = lastOptions;
    missRunsBody();
    service.load("b");

    assertThat(lastOptions).isNotSameAs(first);
    assertThat(lastOptions.softTtlMs()).isSameAs(first.softTtlMs());
    assertThat(lastOptions.hardTtlMs()).isNotSameAs(first.hardTtlMs());
  }

  static class LiteralKeyReader {

    @ZetaCached(key = "'users:' + ('fixed')")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a literal key resolves to the same constant key")
  void literalKeyIsConstant() {
    missRunsBody();
    proxy(new LiteralKeyReader()).load("42");

    assertThat(lastKey).isEqualTo(key("users", "fixed"));
  }

  static class ArithmeticKeyReader {

    @ZetaCached(key = "'users:' + (1 + 2)")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a context-free key expression is folded to a constant key")
  void contextFreeKeyIsConstant() {
    missRunsBody();
    proxy(new ArithmeticKeyReader()).load("42");

    assertThat(lastKey).isEqualTo(key("users", 3));
  }

  static class ArrayArgumentReader {

    /** A container is never a key, so the element that names the entry is written out. */
    @ZetaCached(key = "'users:' + #p0[0]")
    public String load(String[] ids) {
      return ids[0];
    }
  }

  static class MethodNameKey {

    @ZetaCached(key = "'quotes:' + (#root.methodName + ':' + #p0)")
    public String load(String symbol) {
      return "q";
    }
  }

  @Test
  @DisplayName("#root.methodName is available to the key expression")
  void rootMethodNameInKey() {
    missRunsBody();
    proxy(new MethodNameKey()).load("ACME");

    assertThat(lastKey).isEqualTo(key("quotes", "load:ACME"));
  }

  static class RootAccessorsKey {

    @ZetaCached(key = "'quotes:' + (#root.methodName + ':' + #root.args[0] + ':' + #root.targetClass.simpleName)")
    public String load(String symbol) {
      return "q";
    }
  }

  @Test
  @DisplayName("#root.args and #root.targetClass are bound")
  void rootAccessorsInKey() {
    missRunsBody();
    proxy(new RootAccessorsKey()).load("ACME");

    assertThat(lastKey).isEqualTo(key("quotes", "load:ACME:RootAccessorsKey"));
  }

  static class KeyHelper {

    public String of(String id) {
      return "k-" + id;
    }
  }

  static class BeanReferenceKey {

    @ZetaCached(key = "'users:' + (@keys.of(#p0))")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("@beanName expressions resolve through the bean factory")
  void beanReferenceInKeyResolves() {
    StaticListableBeanFactory beanFactory = new StaticListableBeanFactory();
    beanFactory.addBean("keys", new KeyHelper());
    resolver = new PlanResolver(beanFactory);
    interceptor = new ZetaCacheInterceptor(zeta, cache, resolver);
    missRunsBody();

    proxy(new BeanReferenceKey()).load("42");

    assertThat(lastKey).isEqualTo(key("users", "k-42"));
  }

  static class UnlessService {

    @ZetaCached(key = "'users:' + (#p0)", unless = "#result == 'skip'")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("unless vetoes storing a result that was still served")
  void unlessVetoesStore() {
    UnlessService service = proxy(new UnlessService());
    missRunsBody();

    assertThat(service.load("skip")).isEqualTo("skip");
    assertThat(lastShouldCache).isFalse();

    missRunsBody();
    assertThat(service.load("keep")).isEqualTo("keep");
    assertThat(lastShouldCache).isTrue();
  }

  @Test
  @DisplayName("a whitespace-only unless is absent, not a parse failure")
  void blankUnlessIsAbsent() {
    BlankUnlessService service = proxy(new BlankUnlessService());
    missRunsBody();

    assertThat(service.load("v")).isEqualTo("v");
    assertThat(lastShouldCache).isTrue();
  }

  static class BlankUnlessService {

    @ZetaCached(key = "'users:' + (#p0)", unless = "   ")
    public String load(String id) {
      return id;
    }
  }

  static class FailingUnlessService {

    @ZetaCached(key = "'users:' + (#p0)", unless = "#p0.charAt(99) == 'x'")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a runtime unless failure is thrown to the caller")
  void runtimeUnlessFailureIsThrown() {
    FailingUnlessService service = proxy(new FailingUnlessService());
    missRunsBody();

    assertThatThrownBy(() -> service.load("v")).isInstanceOf(RuntimeException.class);
  }

  static class BrokenKeyService {

    @ZetaCached(key = "'users:' + ('unclosed)")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a broken key expression fails at proxy creation instead of the first call")
  void brokenKeyFailsAtStartup() {
    assertRejectedAtStartup(() -> proxy(new BrokenKeyService()), "cannot be parsed");
    verify(zeta, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class));
  }

  static class BrokenTtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "'unclosed")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a broken TTL expression fails at proxy creation")
  void brokenTtlFailsAtStartup() {
    assertRejectedAtStartup(() -> proxy(new BrokenTtlService()), "cannot be parsed");
  }

  interface FinalMethodView {
    @ZetaCached(key = "'users:' + (#p0)")
    String load(String id);
  }

  static class FinalMethodImpl implements FinalMethodView {

    @Override
    public final String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a final implementation method is allowed when an interface view can be proxied")
  void finalMethodWithInterfaceViewIsAllowed() {
    ZetaCacheAdvisor advisor = cacheAdvisor();
    assertThat(AopUtils.canApply(advisor.getPointcut(), FinalMethodImpl.class, false)).isTrue();

    missRunsBody();
    FinalMethodView service = jdkProxy(new FinalMethodImpl(), FinalMethodView.class);

    assertThat(service.load("42")).isEqualTo("v-42");
    assertThat(lastKey).isEqualTo(key("users", "42"));
  }

  static class MisspelledUnlessService {

    @ZetaCached(key = "'users:' + (#p0)", unless = "#reslt != null")
    public String load(String id) {
      return id;
    }
  }

  static class MisspelledTtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#customTtl")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a misspelled SpEL variable fails at proxy creation instead of evaluating to null")
  void unknownVariableFailsAtStartup() {
    assertRejectedAtStartup(() -> proxy(new MisspelledUnlessService()), "unknown variable '#reslt'");
    assertRejectedAtStartup(() -> proxy(new MisspelledTtlService()), "unknown variable '#customTtl'");
  }

  static class FailingTtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p0.charAt(99)")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a runtime TTL failure is thrown to the caller")
  void runtimeTtlFailureIsThrown() {
    FailingTtlService service = proxy(new FailingTtlService());
    missRunsBody();
    service.load("42");

    assertThatThrownBy(() -> lastOptions.hardTtlMs().getAsLong()).isInstanceOf(RuntimeException.class);
  }

  static class ThrowingReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      throw new IllegalStateException("source down: " + id);
    }
  }

  @Test
  @DisplayName("a body exception reaches the caller unchanged and is a thrown load failure for the engine")
  void bodyFailurePropagates() {
    ThrowingReader service = proxy(new ThrowingReader());
    missRunsBody();

    assertThatThrownBy(() -> service.load("42"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("source down: 42");
    assertThat(lastLoadFailure)
      .as("the breaker and the degraded-read path only see a failure the loader threw")
      .isInstanceOf(IllegalStateException.class);
    assertThat(lastShouldCache).as("no value ever reached the admission filter").isNull();
  }

  static class CheckedThrowingReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) throws IOException {
      throw new IOException("disk down: " + id);
    }
  }

  @Test
  @DisplayName("a checked body exception travels as an unchecked load failure and is restored for the caller")
  void checkedBodyFailureIsWrappedForTheEngineAndRestored() {
    CheckedThrowingReader service = proxy(new CheckedThrowingReader());
    missRunsBody();

    assertThatThrownBy(() -> service.load("42"))
      .isInstanceOf(IOException.class)
      .hasMessage("disk down: 42");
    assertThat(lastLoadFailure)
      .as("the engine's failure path is unchecked-only, so the checked cause is carried")
      .isInstanceOf(RuntimeException.class)
      .hasCauseInstanceOf(IOException.class);
  }

  static class NullReturningReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return null;
    }
  }

  @Test
  @DisplayName("null is never cached: every read runs the body again")
  void nullIsNeverStored() {
    NullReturningReader target = new NullReturningReader();
    NullReturningReader service = proxy(target);
    missRunsBody();

    assertThat(service.load("42")).isNull();
    assertThat(service.load("42")).isNull();
    assertThat(target.calls).hasValue(2);
  }

  static class UsersService {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      return "u";
    }
  }

  static class OrdersService {

    @ZetaCached(key = "'orders:' + (#p0)")
    public String load(String id) {
      return "o";
    }
  }

  @Test
  @DisplayName("two key families never collide on the same logical id")
  void keyFamiliesIsolateTheSameLogicalId() {
    missRunsBody();
    proxy(new UsersService()).load("1");
    String usersKey = lastKey;

    missRunsBody();
    proxy(new OrdersService()).load("1");

    assertThat(usersKey).isEqualTo(key("users", "1"));
    assertThat(lastKey).isEqualTo(key("orders", "1"));
  }

  static class BackgroundRefreshService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a background refresh invokes the body reflectively on another thread")
  void backgroundRefreshRunsBodyOffTheInvocationThread() throws Exception {
    BackgroundRefreshService target = new BackgroundRefreshService();
    BackgroundRefreshService service = proxy(target);
    missRunsBody();
    service.load("42");
    assertThat(target.calls).hasValue(1);

    CacheLoader<String, Object> refresh = lastLoader;
    Thread refresher = new Thread(() -> refresh.reload(key("users", "42")));
    refresher.start();
    refresher.join(5_000);

    assertThat(refresher.isAlive()).isFalse();
    assertThat(target.calls).hasValue(2);
  }

  static class ScopedRefreshReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "scoped-" + id;
    }
  }

  static class NonStaticTargetSource implements TargetSource {

    private final ScopedRefreshReader target = new ScopedRefreshReader();

    final AtomicInteger released = new AtomicInteger();

    @Override
    public Class<?> getTargetClass() {
      return ScopedRefreshReader.class;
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
    public void releaseTarget(Object target) {
      released.incrementAndGet();
    }
  }

  @Test
  @DisplayName("a refresh of a non-static target source invokes the actual target without re-entering the advice")
  void nonStaticTargetSourceRefreshDoesNotReenterTheAdvice() {
    NonStaticTargetSource source = new NonStaticTargetSource();
    ProxyFactory factory = new ProxyFactory();
    factory.setTargetSource(source);
    factory.setProxyTargetClass(true);
    factory.addAdvisor(cacheAdvisor());
    ScopedRefreshReader service = (ScopedRefreshReader) factory.getProxy();

    hitServes("stale-42");
    assertThat(service.load("42")).isEqualTo("stale-42");

    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(key("users", "42"))).isEqualTo("scoped-42");
    assertThat(source.target.calls).hasValue(1);
    assertThat(source.released).hasValue(1);
  }

  static class NestedOptionalReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public Optional<Optional<String>> load(String id) {
      return Optional.of(Optional.of("v-" + id));
    }
  }

  @Test
  @DisplayName("a nested Optional is unwrapped once and rewrapped once on both paths")
  void nestedOptionalKeepsItsOuterWrapper() {
    NestedOptionalReader service = proxy(new NestedOptionalReader());

    missRunsBody();
    assertThat(service.load("42")).isEqualTo(Optional.of(Optional.of("v-42")));

    hitServes(Optional.of("v-42"));
    assertThat(service.load("42")).isEqualTo(Optional.of(Optional.of("v-42")));
  }

  static class ContextBuildingReader {

    @ZetaCached(key = "'users:' + (#p0 + ':k')")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("the foreground read releases the one-shot advice chain, and reload still runs reflectively")
  void readReleasesTheAdviceChain() throws Exception {
    ContextBuildingReader service = proxy(new ContextBuildingReader());
    missRunsBody();
    service.load("42");

    CacheLoader<String, Object> refresh = lastLoader;
    Field chain = refresh.getClass().getDeclaredField("chain");
    chain.setAccessible(true);

    assertThat(chain.get(refresh)).as("the foreground read released the advice chain").isNull();
    assertThat(refresh.reload(key("users", "42"))).as("a refresh never needs the chain").isEqualTo("v-42");
    assertThat(chain.get(refresh)).as("a refresh retains no reflective state on the loader").isNull();
  }

  static class InlineRefreshReader {

    @ZetaCached(key = "'users:' + (#p0)", unless = "#result == 'refreshed'")
    public String load(String id) {
      return "refreshed";
    }
  }

  @Test
  @DisplayName("an inline refresh evaluates unless against the refreshed value, never a foreground context")
  void inlineRefreshEvaluatesUnlessAgainstTheRefreshedValue() {
    InlineRefreshReader service = proxy(new InlineRefreshReader());
    AtomicReference<Boolean> admitted = new AtomicReference<>();
    when(zeta.get(anyString(), any(CacheLoader.class), any(GetPolicy.class))).thenAnswer(invocation -> {
      CacheLoader<String, Object> loader = invocation.getArgument(1);
      Object refreshed = loader.reload(invocation.getArgument(0));
      admitted.set(loader.isCacheable(invocation.getArgument(0), refreshed));
      return "stale";
    });

    assertThat(service.load("42")).isEqualTo("stale");
    assertThat(admitted.get()).as("unless sees the refreshed value, not a stale binding").isFalse();
  }

  static class OffThreadTtlReader {

    @ZetaCached(key = "'users:' + (#root.methodName + ':' + #p0)", hardTtl = "#p0.length()")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a dynamic TTL supplier evaluated on another thread builds its own context")
  void dynamicTtlEvaluatesOffTheInvocationThread() throws Exception {
    OffThreadTtlReader service = proxy(new OffThreadTtlReader());
    missRunsBody();
    service.load("42");

    // The key already built and cached the invocation thread's context; the
    // engine may still evaluate the supplier later, on a refresh thread.
    LongSupplier hardTtl = lastOptions.hardTtlMs();
    AtomicLong evaluated = new AtomicLong(-1L);
    Thread refresher = new Thread(() -> evaluated.set(hardTtl.getAsLong()));
    refresher.start();
    refresher.join(5_000);

    assertThat(refresher.isAlive()).isFalse();
    assertThat(evaluated).hasValue(2L);
  }

  static class ThrowingRefreshReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      throw new IllegalStateException("source down: " + id);
    }
  }

  @Test
  @DisplayName("a background-refresh body failure is thrown to the engine, never returned as a storable value")
  void refreshFailureIsThrownToTheEngine() {
    hitServes("stale-42");
    ThrowingRefreshReader service = proxy(new ThrowingRefreshReader());
    assertThat(service.load("42")).isEqualTo("stale-42");

    CacheLoader<String, Object> refresh = lastLoader;
    assertThatThrownBy(() -> refresh.reload(key("users", "42")))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("source down: 42");
  }

  static class ChainObservedReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  @Test
  @DisplayName("the background-refresh loader entry point never resumes the one-shot advice chain")
  void reloadNeverResumesTheInvocationChain() {
    ChainObservedReader target = new ChainObservedReader();
    AtomicInteger chain = new AtomicInteger();
    MethodInterceptor counting = invocation -> {
      chain.incrementAndGet();
      return invocation.proceed();
    };
    ChainObservedReader service = proxy(target, counting);

    // A cache hit never runs the body and never enters the inner advice.
    hitServes("cached-42");
    assertThat(service.load("42")).isEqualTo("cached-42");
    assertThat(chain).hasValue(0);

    // The engine's refresh entry point (reload), even invoked inline on the
    // invocation thread, must go reflectively: the inner advice is not re-entered.
    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(key("users", "42"))).isEqualTo("real-42");
    assertThat(target.calls).hasValue(1);
    assertThat(chain).hasValue(0);
  }

  interface InterfaceReader {
    @ZetaCached(key = "'users:' + (#p0)")
    String load(String id);
  }

  static class InterfaceReaderImpl implements InterfaceReader {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    public String load(String id) {
      calls.incrementAndGet();
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("an annotation declared on the interface is honoured through a JDK proxy")
  void interfaceAnnotationIsHonoured() {
    InterfaceReaderImpl target = new InterfaceReaderImpl();
    missRunsBody();

    InterfaceReader service = jdkProxy(target, InterfaceReader.class);

    assertThat(service.getClass()).isNotSameAs(InterfaceReaderImpl.class);
    assertThat(service.load("42")).isEqualTo("impl-42");
    assertThat(target.calls).hasValue(1);
    assertThat(lastKey).isEqualTo(key("users", "42"));
  }

  interface CachedVerb {
    @ZetaCached(key = "'users:' + (#p0)")
    String load(String id);
  }

  interface PutVerb {
    @ZetaPut(key = "'users:' + (#p0)")
    String load(String id);
  }

  static class TwoInterfaceConflict implements CachedVerb, PutVerb {

    @Override
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("verbs contributed by different interfaces conflict even when the implementation has none")
  void interfaceVerbConflictIsRejected() throws NoSuchMethodException {
    Method method = TwoInterfaceConflict.class.getMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(method, TwoInterfaceConflict.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("mutually exclusive");
  }

  interface FirstCached {
    @ZetaCached(key = "'first:' + (#p0)")
    String load(String id);
  }

  interface SecondCached {
    @ZetaCached(key = "'second:' + (#p0)")
    String load(String id);
  }

  static class SameVerbConflict implements FirstCached, SecondCached {

    @Override
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("the same verb with different attributes on two interfaces is rejected, not silently picked")
  void interfaceSameVerbConflictIsRejected() throws NoSuchMethodException {
    Method method = SameVerbConflict.class.getMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(method, SameVerbConflict.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("conflicting @ZetaCached");
  }

  interface ThirdCached {
    @ZetaCached(key = "'first:' + (#p0)")
    String load(String id);
  }

  static class SameVerbAgreement implements FirstCached, ThirdCached {

    @Override
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("the same verb with equal attributes on two interfaces is one declaration")
  void interfaceSameVerbAgreementIsAccepted() throws NoSuchMethodException {
    Method method = SameVerbAgreement.class.getMethod("load", String.class);

    assertThat(resolver.matches(method, SameVerbAgreement.class)).isTrue();
  }

  interface FirstInvalidations {
    @ZetaInvalidate(key = "'first:' + (#p0)")
    @ZetaInvalidate(key = "'second:' + (#p0)")
    String update(String id);
  }

  interface SecondInvalidations {
    @ZetaInvalidate(key = "'second:' + (#p0)")
    @ZetaInvalidate(key = "'first:' + (#p0)")
    String update(String id);
  }

  static class FlippedInvalidations implements FirstInvalidations, SecondInvalidations {

    @Override
    public String update(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("two interfaces listing the same invalidations in a different order conflict")
  void invalidationDeclarationOrderIsRejected() throws NoSuchMethodException {
    Method method = FlippedInvalidations.class.getMethod("update", String.class);

    assertThatThrownBy(() -> resolver.matches(method, FlippedInvalidations.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("conflicting @ZetaInvalidate");
  }

  interface GenericReader<T> {
    @ZetaCached(key = "'users:' + (#p0)")
    T get(T id);
  }

  static class GenericReaderImpl implements GenericReader<String> {

    @Override
    @ZetaPut(key = "'users:' + (#p0)")
    public String get(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a verb on a generic interface conflicts with a bridge-erased implementation verb")
  void genericBridgeVerbConflictIsRejected() throws NoSuchMethodException {
    Method bridge = GenericReaderImpl.class.getMethod("get", Object.class);

    assertThatThrownBy(() -> resolver.matches(bridge, GenericReaderImpl.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("mutually exclusive")
      .hasMessageContaining("conflicting verbs:")
      .hasMessageContaining("@ZetaCached")
      .hasMessageContaining("@ZetaPut");
  }

  interface ProxyOnlyReader {
    @ZetaCached(key = "'users:' + (#id)")
    String fetch(String id);
  }

  @Test
  @DisplayName("a JDK proxy without a user-class implementation still binds parameter names")
  void jdkProxyParameterNamesFallBackToTheInterfaceMethod() {
    ProxyFactory factory = new ProxyFactory();
    factory.setInterfaces(ProxyOnlyReader.class);
    factory.addAdvisor(cacheAdvisor());
    factory.addAdvisor(
      new DefaultPointcutAdvisor((MethodInterceptor) invocation -> "proxied-" + invocation.getArguments()[0])
    );
    ProxyOnlyReader service = (ProxyOnlyReader) factory.getProxy();

    missRunsBody();
    assertThat(service.fetch("42")).isEqualTo("proxied-42");
    assertThat(lastKey).isEqualTo(key("users", "42"));
  }

  interface DefaultCachedReader {
    @ZetaCached(key = "'interface-cache:' + (#p0)")
    String load(String id);
  }

  static class ImplCachedReader implements DefaultCachedReader {

    @Override
    @ZetaCached(key = "'impl-cache:' + ('fixed')")
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("the implementation's annotation wins over the interface's for the same verb")
  void implementationAnnotationWinsOverInterface() {
    missRunsBody();

    DefaultCachedReader service = jdkProxy(new ImplCachedReader(), DefaultCachedReader.class);

    assertThat(service.load("42")).isEqualTo("impl-42");
    assertThat(lastKey).isEqualTo(key("impl-cache", "fixed"));
  }

  static class BaseCachedReader {

    @ZetaCached(key = "'base:' + (#p0)")
    public String load(String id) {
      return "base-" + id;
    }
  }

  static class OverridingCachedReader extends BaseCachedReader {

    @Override
    public String load(String id) {
      return "override-" + id;
    }
  }

  @Test
  @DisplayName("an annotation on an overridden superclass method still applies to the override")
  void superclassAnnotationAppliesToOverriddenMethod() {
    missRunsBody();

    assertThat(proxy(new OverridingCachedReader()).load("42")).isEqualTo("override-42");
    assertThat(lastKey).isEqualTo(key("base", "42"));
  }

  interface BaseApi {
    @ZetaCached(key = "'interface:' + (#p0)")
    String load(String id);
  }

  static class BaseApiImpl implements BaseApi {

    @Override
    @ZetaCached(key = "'base:' + (#p0)")
    public String load(String id) {
      return "base-" + id;
    }
  }

  static class AuditedApi extends BaseApiImpl {

    @Override
    public String load(String id) {
      return "audited-" + super.load(id);
    }
  }

  @Test
  @DisplayName("a grandchild override with no annotation resolves the base class over the interface")
  void baseClassAnnotationDominatesTheInterfaceThroughAGrandchild() {
    missRunsBody();

    BaseApi service = jdkProxy(new AuditedApi(), BaseApi.class);
    assertThat(service.load("42")).isEqualTo("audited-base-42");
    assertThat(lastKey).isEqualTo(key("base", "42"));
  }

  static class ParentCached {

    @ZetaCached(key = "'parent:' + (#p0)")
    public String load(String id) {
      return "parent-" + id;
    }
  }

  static class ChildCached extends ParentCached {

    @Override
    @ZetaCached(key = "'child:' + (#p0)")
    public String load(String id) {
      return "child-" + id;
    }
  }

  static class GrandChildCached extends ChildCached {

    @Override
    public String load(String id) {
      return "grandchild-" + super.load(id);
    }
  }

  @Test
  @DisplayName("the nearest annotated class in a three-level hierarchy wins without a conflict")
  void nearestAnnotatedClassWinsInDeepClassHierarchy() {
    missRunsBody();

    assertThat(proxy(new GrandChildCached()).load("42")).isEqualTo("grandchild-child-42");
    assertThat(lastKey).isEqualTo(key("child", "42"));
  }

  interface SuperApi {
    @ZetaCached(key = "'super:' + (#p0)")
    String load(String id);
  }

  interface SubApi extends SuperApi {
    @Override
    @ZetaCached(key = "'sub:' + (#p0)")
    String load(String id);
  }

  static class SubApiImpl implements SubApi {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("a sub-interface annotation overrides its super-interface without a conflict")
  void subInterfaceAnnotationDominatesTheSuperInterface() {
    missRunsBody();

    SubApi service = jdkProxy(new SubApiImpl(), SubApi.class);
    assertThat(service.load("42")).isEqualTo("impl-42");
    assertThat(lastKey).isEqualTo(key("sub", "42"));
  }

  interface DiamondSuper {
    @ZetaCached(key = "'v1:' + #id")
    String load(String id);
  }

  interface DiamondSub extends DiamondSuper {
    @Override
    @ZetaCached(key = "'v2:' + #id")
    String load(String id);
  }

  interface DiamondOther {
    @ZetaCached(key = "'v1:' + #id")
    String load(String id);
  }

  static class DiamondImpl implements DiamondSub, DiamondOther {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("a maximal annotated view still conflicts with an unrelated interface after a dominating view")
  void maximalViewsConflictIndependentOfTraversalOrder() throws NoSuchMethodException {
    Method load = DiamondImpl.class.getMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(load, DiamondImpl.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("conflicting @ZetaCached")
      .hasMessageContaining("v1")
      .hasMessageContaining("v2");
  }

  static class AnnotatedUnrelatedDiamondImpl implements DiamondSub, DiamondOther {

    @Deprecated
    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("an unrelated implementation annotation does not hide an interface verb conflict")
  void unrelatedImplementationAnnotationDoesNotHideAConflict() throws NoSuchMethodException {
    Method load = AnnotatedUnrelatedDiamondImpl.class.getMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(load, AnnotatedUnrelatedDiamondImpl.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("conflicting @ZetaCached");
  }

  interface RenamedParameterReader {
    /** The interface declares {@code id}; the implementation declares {@code value}. */
    @ZetaCached(key = "'users:' + (#id + ':' + #root.methodName + ':' + #root.targetClass.simpleName)")
    String load(String id);
  }

  static class RenamedParameterReaderImpl implements RenamedParameterReader {

    @Override
    public String load(String value) {
      return "impl-" + value;
    }
  }

  @Test
  @DisplayName("SpEL parameter names come from the method that declares the annotation")
  void parameterNamesComeFromTheAnnotatedMethod() {
    missRunsBody();

    RenamedParameterReader service = jdkProxy(new RenamedParameterReaderImpl(), RenamedParameterReader.class);

    assertThat(service.load("42")).isEqualTo("impl-42");
    assertThat(lastKey).isEqualTo(key("users", "42:load:RenamedParameterReaderImpl"));
  }

  static class InheritedCachedReader {

    @ZetaCached(key = "'parent:' + (#p0)")
    public String load(String id) {
      return "parent-" + id;
    }
  }

  interface AddedCachedView {
    @ZetaCached(key = "'added:' + (#p0)")
    String load(String id);
  }

  static class InheritedAndAddedReader extends InheritedCachedReader implements AddedCachedView {}

  @Test
  @DisplayName("an inherited superclass verb conflicts with a newly implemented interface verb")
  void inheritedVerbConflictsWithANewInterfaceVerb() throws NoSuchMethodException {
    Method load = InheritedAndAddedReader.class.getMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(load, InheritedAndAddedReader.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("conflicting @ZetaCached");
  }

  interface DeprecatedRenamedParameterReader {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  static class DeprecatedRenamedParameterReaderImpl implements DeprecatedRenamedParameterReader {

    @Deprecated
    @Override
    public String load(String value) {
      return "impl-" + value;
    }
  }

  @Test
  @DisplayName("an unrelated implementation annotation does not steal parameter names from the interface")
  void unrelatedImplementationAnnotationDoesNotStealParameterNames() {
    missRunsBody();

    DeprecatedRenamedParameterReader service = jdkProxy(
      new DeprecatedRenamedParameterReaderImpl(),
      DeprecatedRenamedParameterReader.class
    );

    assertThat(service.load("42")).isEqualTo("impl-42");
    assertThat(lastKey).isEqualTo(key("users", "42"));
  }

  /** A proxy with no advice: models a FactoryBean product or a scoped target that is itself a proxy. */
  private static <T> T plainProxy(Object target, Class<T> iface) {
    ProxyFactory factory = new ProxyFactory();
    factory.setTarget(target);
    factory.setInterfaces(iface);
    return iface.cast(factory.getProxy());
  }

  interface NestedProxyReader {
    String load(String id);
  }

  static class NestedProxyReaderImpl implements NestedProxyReader {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  @Test
  @DisplayName("a target that is itself a proxy is unwrapped once for the context and the background refresh")
  void nestedProxyTargetIsUnwrapped() throws Throwable {
    NestedProxyReaderImpl target = new NestedProxyReaderImpl();
    NestedProxyReader nested = plainProxy(target, NestedProxyReader.class);

    Method method = NestedProxyReaderImpl.class.getMethod("load", String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getThis()).thenReturn(nested);
    when(invocation.getArguments()).thenReturn(new Object[] { "42" });
    when(invocation.proceed()).thenAnswer(ignored -> target.load("42"));

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo("real-42");
    assertThat(target.calls).hasValue(1);

    // A refresh must invoke the underlying target, not the inner proxy, so the
    // inner proxy's advice chain (if any) is not re-entered.
    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(key("users", "42"))).isEqualTo("real-42");
    assertThat(target.calls).hasValue(2);
  }

  static class NoArgReader {

    @ZetaCached(key = "'users:all'")
    public String load() {
      return "v";
    }
  }

  @Test
  @DisplayName("a custom invocation reporting null arguments is treated as no arguments")
  void nullArgumentsAreNormalized() throws Throwable {
    NoArgReader target = new NoArgReader();
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(NoArgReader.class.getMethod("load"));
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(null);
    when(invocation.proceed()).thenReturn("v");

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo("v");
  }

  interface Audited {
    String audit();
  }

  static class AuditMixin implements Audited {

    @Override
    public String audit() {
      return "audit";
    }
  }

  interface IntroducedReader {
    String load(String id);
  }

  static class IntroducedReaderImpl implements IntroducedReader {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  @Test
  @DisplayName("an introduced (mixin) interface does not block the target unwrap or the refresh")
  void introducedInterfaceDoesNotBlockTheUnwrap() {
    IntroducedReaderImpl target = new IntroducedReaderImpl();

    // The inner proxy carries both the Zeta advice and a mixin the target does not implement.
    ProxyFactory inner = new ProxyFactory(target);
    inner.setInterfaces(IntroducedReader.class);
    inner.addAdvisor(
      new DefaultIntroductionAdvisor(new DelegatingIntroductionInterceptor(new AuditMixin()), Audited.class)
    );
    inner.addAdvisor(cacheAdvisor());
    IntroducedReader nested = (IntroducedReader) inner.getProxy();

    ProxyFactory outer = new ProxyFactory(nested);
    outer.setInterfaces(IntroducedReader.class);
    outer.addAdvisor(cacheAdvisor());
    IntroducedReader service = (IntroducedReader) outer.getProxy();

    missRunsBody();
    assertThat(service.load("42")).isEqualTo("real-42");
    assertThat(target.calls).hasValue(1);

    // A refresh must reach the real target, not the inner proxy: re-entering the advice chain
    // would serve the stale hit instead of running the body.
    hitServes("stale-42");
    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(key("users", "42"))).isEqualTo("real-42");
    assertThat(target.calls).hasValue(2);
  }

  static class AnnotatedObjectMethod {

    @ZetaCached(key = "'users:toString'")
    @Override
    public String toString() {
      return "annotated";
    }
  }

  @Test
  @DisplayName("an Object method never matches, including an annotated override on the bean")
  void objectMethodsNeverMatch() throws NoSuchMethodException {
    assertThat(resolver.matches(Object.class.getMethod("toString"), AnnotatedObjectMethod.class)).isFalse();
    assertThat(
      resolver.matches(AnnotatedObjectMethod.class.getMethod("toString"), AnnotatedObjectMethod.class)
    ).isFalse();
  }

  static class NestedArrayReader {

    @ZetaCached(key = "'users:' + ('k')")
    public String load(byte[][] ids) {
      return ids[0][0] + ":" + ids[1][0];
    }
  }

  @Test
  @DisplayName("a nested array argument is snapshotted deeply for a later refresh")
  void nestedArrayArgumentsAreSnapshottedDeeply() {
    NestedArrayReader service = proxy(new NestedArrayReader());
    byte[][] ids = { { 1 }, { 2 } };

    missRunsBody();
    assertThat(service.load(ids)).isEqualTo("1:2");

    CacheLoader<String, Object> refresh = lastLoader;
    ids[0][0] = 9;
    assertThat(refresh.reload(key("users", "k"))).as("the refresh sees the pre-call nested value").isEqualTo("1:2");
  }

  static class ObjectArrayReader {

    @ZetaCached(key = "'users:' + ('k')")
    public String load(Object[] payload) {
      return String.valueOf(((byte[]) payload[0])[0]);
    }
  }

  @Test
  @DisplayName("an Object[] argument is snapshotted through the arrays its elements hold")
  void objectArrayArgumentsAreSnapshottedDeeply() {
    ObjectArrayReader service = proxy(new ObjectArrayReader());
    Object[] payload = { new byte[] { 1 } };

    missRunsBody();
    assertThat(service.load(payload)).isEqualTo("1");

    CacheLoader<String, Object> refresh = lastLoader;
    ((byte[]) payload[0])[0] = 9;
    assertThat(refresh.reload(key("users", "k"))).as("the refresh sees the pre-call element value").isEqualTo("1");
  }

  static class VarargsArrayReader {

    @ZetaCached(key = "'users:' + ('k')")
    public String load(Object... payload) {
      return String.valueOf(((byte[]) payload[1])[0]);
    }
  }

  @Test
  @DisplayName("an Object... tail is snapshotted through the arrays its elements hold")
  void varargsArrayArgumentsAreSnapshottedDeeply() {
    VarargsArrayReader service = proxy(new VarargsArrayReader());
    byte[] bytes = { 1 };

    missRunsBody();
    assertThat(service.load("k", bytes)).isEqualTo("1");

    CacheLoader<String, Object> refresh = lastLoader;
    bytes[0] = 9;
    assertThat(refresh.reload(key("users", "k"))).as("the refresh sees the pre-call varargs value").isEqualTo("1");
  }

  static class CyclicArrayReader {

    @ZetaCached(key = "'users:' + ('k')")
    public String load(Object[][] matrix) {
      return String.valueOf(matrix[0] == matrix);
    }
  }

  @Test
  @DisplayName("a cyclic array argument is snapshotted once per array and keeps the cycle")
  void cyclicArrayArgumentsAreSnapshottedWithoutOverflow() {
    CyclicArrayReader service = proxy(new CyclicArrayReader());
    Object[][] matrix = new Object[1][];
    matrix[0] = matrix;

    missRunsBody();
    assertThat(service.load(matrix)).isEqualTo("true");

    CacheLoader<String, Object> refresh = lastLoader;
    matrix[0] = null;
    assertThat(refresh.reload(key("users", "k"))).as("the snapshot keeps the cycle").isEqualTo("true");
  }

  static class ArgumentViewReader {

    private Object conditionView;

    @ZetaCached(key = "'users:' + (#root.target.keyView(#p0))", condition = "#root.target.conditionView(#p0)")
    public String load(String[] ids) {
      return "body";
    }

    public boolean conditionView(String[] ids) {
      conditionView = ids;
      return true;
    }

    public String keyView(String[] ids) {
      return conditionView == ids ? "same" : "different";
    }
  }

  @Test
  @DisplayName("a read condition and key read one argument snapshot")
  void readConditionAndKeyShareOneArgumentView() {
    ArgumentViewReader service = proxy(new ArgumentViewReader());

    missRunsBody();
    assertThat(service.load(new String[] { "a" })).isEqualTo("body");
    assertThat(lastKey).isEqualTo(key("users", "same"));
  }

  interface RepositoryView {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  /** The Spring Data shape: the interface proxy's singleton target does not implement the interface. */
  static class RepositoryTarget {

    final AtomicInteger calls = new AtomicInteger();

    String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  @Test
  @DisplayName("an interface proxy whose target does not implement the interface still caches and reloads")
  void interfaceProxyTargetDoesNotBypassThePlan() throws Throwable {
    RepositoryTarget repositoryTarget = new RepositoryTarget();
    TargetSource targetSource = mock(TargetSource.class);
    when(targetSource.isStatic()).thenReturn(true);
    when(targetSource.getTarget()).thenReturn(repositoryTarget);
    RepositoryView nested = (RepositoryView) Proxy.newProxyInstance(
      RepositoryView.class.getClassLoader(),
      new Class<?>[] { RepositoryView.class, Advised.class },
      (proxy, method, args) -> {
        if ("getTargetSource".equals(method.getName())) {
          return targetSource;
        }
        if ("getTargetClass".equals(method.getName())) {
          return null;
        }
        return repositoryTarget.load((String) args[0]);
      }
    );

    Method method = RepositoryView.class.getMethod("load", String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getThis()).thenReturn(nested);
    when(invocation.getArguments()).thenReturn(new Object[] { "42" });
    when(invocation.proceed()).thenAnswer(ignored -> nested.load("42"));

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo("real-42");
    assertThat(lastKey).isEqualTo(key("users", "42"));

    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(key("users", "42"))).isEqualTo("real-42");
    assertThat(repositoryTarget.calls).hasValue(2);
  }

  static class LoaderThreadService {

    @ZetaCached(key = "'users:' + (#id)")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a retained loader releases the invocation thread before the read returns")
  void retainedLoaderReleasesTheInvocationThread() throws Throwable {
    LoaderThreadService target = new LoaderThreadService();
    Method reported = LoaderThreadService.class.getMethod("load", String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(reported);
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(new Object[] { "42" });
    when(invocation.proceed()).thenReturn("body-42");

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo("body-42");

    Field thread = lastLoader.getClass().getDeclaredField("invocationThread");
    thread.setAccessible(true);
    assertThat(thread.get(lastLoader)).isNull();
  }

  interface GenericRepository<T, ID> {
    T find(ID id);
  }

  interface StringRepository extends GenericRepository<String, String> {
    @Override
    @ZetaCached(key = "'users:' + (#id)")
    String find(String id);
  }

  /** The Spring Data shape after generic erasure: only {@code find(Object)} exists on the target. */
  static class ErasedStringRepository<T, ID> implements GenericRepository<T, ID> {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    @SuppressWarnings("unchecked")
    public T find(ID id) {
      calls.incrementAndGet();
      return (T) ("erased-" + id);
    }
  }

  @Test
  @DisplayName("a generic sub-interface refresh re-enters the proxy that owns the query")
  void genericSubInterfaceRefreshReentersTheQueryProxy() {
    ErasedStringRepository<String, String> target = new ErasedStringRepository<>();
    AtomicInteger queryCalls = new AtomicInteger();
    MethodInterceptor queryExecutor = invocation -> {
      queryCalls.incrementAndGet();
      return target.find((String) invocation.getArguments()[0]);
    };
    StringRepository service = (StringRepository) jdkProxyWith(
      target,
      new Class<?>[] { StringRepository.class },
      queryExecutor
    );

    hitServes("cached");
    assertThat(service.find("42")).isEqualTo("cached");
    assertThat(lastKey).isEqualTo(key("users", "42"));

    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(lastKey))
      .as("the child-interface refresh runs the query through the proxy, not the erased base method")
      .isEqualTo("erased-42");
    assertThat(queryCalls).as("the refresh re-entered the proxy chain").hasValue(1);
    assertThat(target.calls).hasValue(1);

    hitServes("cached");
    GenericRepository<String, String> parent = service;
    assertThat(parent.find("7")).isEqualTo("cached");
    assertThat(lastKey).isEqualTo(key("users", "7"));

    refresh = lastLoader;
    assertThat(refresh.reload(lastKey))
      .as("a parent-interface call dispatches through the child's bridge, so it refreshes through the proxy")
      .isEqualTo("erased-7");
    assertThat(queryCalls).as("the parent view reaches the query executor too").hasValue(2);
    assertThat(target.calls).hasValue(2);
  }

  interface ErasedCrudRepository<T, ID> {
    Optional<T> findById(ID id);
  }

  interface ErasedUserRepository extends ErasedCrudRepository<String, String> {
    @Override
    @ZetaCached(key = "'users:' + (#id)")
    Optional<String> findById(String id);
  }

  /** The Spring Data shape: the target implements the parent interface only. */
  static class ErasedSimpleRepository implements ErasedCrudRepository<String, Object> {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    public Optional<String> findById(Object id) {
      calls.incrementAndGet();
      return Optional.of("db-" + id);
    }
  }

  @Test
  @DisplayName("a refresh reaches a target that implements only the repository's erased parent interface")
  void refreshResolvesTheErasedSuperInterfaceMethod() throws Throwable {
    ErasedSimpleRepository target = new ErasedSimpleRepository();
    Method method = ErasedUserRepository.class.getMethod("findById", String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(new Object[] { "42" });
    when(invocation.proceed()).thenReturn(Optional.of("db-42"));

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo(Optional.of("db-42"));
    assertThat(lastKey).isEqualTo(key("users", "42"));

    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(lastKey)).isEqualTo("db-42");
    assertThat(target.calls).hasValue(1);
  }

  interface ParentQueryView<T, ID> {
    T find(ID id);
  }

  interface ChildQueryView extends ParentQueryView<String, String> {
    @Override
    @ZetaCached(key = "'users:' + (#id)")
    String find(String id);
  }

  /** The repository shape: the proxy's target implements only the erased parent view. */
  static class ParentOnlyQueryTarget implements ParentQueryView<String, Object> {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    public String find(Object id) {
      calls.incrementAndGet();
      return "base-" + id;
    }
  }

  @Test
  @DisplayName("a parent-view call refreshes through the proxy that owns the query")
  void parentViewRefreshReentersTheQueryProxy() {
    ParentOnlyQueryTarget target = new ParentOnlyQueryTarget();
    AtomicInteger queryCalls = new AtomicInteger();
    MethodInterceptor queryExecutor = invocation -> {
      if ("find".equals(invocation.getMethod().getName())) {
        queryCalls.incrementAndGet();
        return "query-" + invocation.getArguments()[0];
      }
      return invocation.proceed();
    };
    ChildQueryView service = (ChildQueryView) jdkProxyWith(
      (Object) target,
      new Class<?>[] { ChildQueryView.class },
      queryExecutor
    );

    ParentQueryView<String, String> parent = service;
    missRunsBody();
    assertThat(parent.find("7")).isEqualTo("query-7");
    assertThat(lastKey).isEqualTo(key("users", "7"));

    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(lastKey))
      .as("the erased parent call must not become the refresh receiver")
      .isEqualTo("query-7");
    assertThat(queryCalls).as("the refresh re-entered the query executor").hasValue(2);
    assertThat(target.calls).as("the base implementation was never invoked").hasValue(0);
  }

  @Test
  @DisplayName("a child-view call publishes the plan table under the proxy class")
  void childViewCallPublishesTheProxyTable() {
    ParentOnlyQueryTarget target = new ParentOnlyQueryTarget();
    ChildQueryView service = (ChildQueryView) jdkProxyWith(
      (Object) target,
      new Class<?>[] { ChildQueryView.class },
      (MethodInterceptor) invocation -> "query-" + invocation.getArguments()[0]
    );

    missRunsBody();
    assertThat(service.find("7")).isEqualTo("query-7");

    PlanResolver.PlanTable table = resolver.cachedTable(service.getClass());
    assertThat(table).as("the next call answers from two map reads").isNotNull();
    assertThat(table.userClass()).isEqualTo(ChildQueryView.class);
  }

  static class MutatingArrayService {

    @ZetaCached(key = "'users:' + (#p0[0])", unless = "#p0[0] < 0")
    public String load(int[] ids) {
      ids[0] = -ids[0];
      return "body";
    }
  }

  @Test
  @DisplayName("a body that rewrites its array argument cannot change what the loader evaluates")
  void arrayArgumentSnapshotDrivesTheLoaderGuard() {
    MutatingArrayService service = proxy(new MutatingArrayService());

    missRunsBody();
    assertThat(service.load(new int[] { 7 })).isEqualTo("body");
    assertThat(lastKey).isEqualTo(key("users", 7));
    assertThat(lastShouldCache).isTrue();
  }

  static class MutatingRefreshService {

    @ZetaCached(key = "'users:' + ('k')")
    public String load(int[] ids) {
      int first = ids[0];
      ids[0] = 99;
      return String.valueOf(first);
    }
  }

  @Test
  @DisplayName("a refresh body that rewrites its array cannot poison the retained snapshot")
  void aRefreshBodyCannotPoisonTheRetainedSnapshot() {
    MutatingRefreshService service = proxy(new MutatingRefreshService());

    missRunsBody();
    assertThat(service.load(new int[] { 1 })).isEqualTo("1");
    CacheLoader<String, Object> refresh = lastLoader;

    assertThat(refresh.reload(key("users", "k"))).isEqualTo("1");
    assertThat(refresh.reload(key("users", "k"))).as("the second refresh still sees the pre-call value").isEqualTo("1");
  }

  static class DisabledSoftMutatingService {

    @ZetaCached(key = "'users:' + (#p0[0])", unless = "#p0[0] < 0", softTtl = "-1")
    public String load(int[] ids) {
      ids[0] = -ids[0];
      return "body";
    }
  }

  @Test
  @DisplayName("a disabled soft window still snapshots before the body on a miss")
  void disabledSoftWindowSnapshotsBeforeTheBody() {
    DisabledSoftMutatingService service = proxy(new DisabledSoftMutatingService());

    missRunsBody();
    assertThat(service.load(new int[] { 7 })).isEqualTo("body");
    assertThat(lastKey).isEqualTo(key("users", 7));
    assertThat(lastShouldCache).isTrue();
  }

  interface ParentRepository<T, ID> {
    T find(ID id);
  }

  interface TargetClassRepository extends ParentRepository<String, String> {
    @Override
    @ZetaCached(key = "'users:' + (#root.targetClass.simpleName + ':' + #id)")
    String find(String id);
  }

  static class ParentOnlyRepository implements ParentRepository<String, Object> {

    @Override
    public String find(Object id) {
      return "db-" + id;
    }
  }

  @Test
  @DisplayName("a proxy-interface plan reports the annotated child view as #root.targetClass")
  void proxyInterfacePlanUpdatesTargetClass() throws Throwable {
    ParentOnlyRepository target = new ParentOnlyRepository();
    Object proxy = jdkProxy(target, TargetClassRepository.class);
    Method parent = ParentRepository.class.getMethod("find", Object.class);
    ProxyMethodInvocation invocation = mock(ProxyMethodInvocation.class);
    when(invocation.getMethod()).thenReturn(parent);
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getProxy()).thenReturn(proxy);
    when(invocation.getArguments()).thenReturn(new Object[] { "42" });
    when(invocation.proceed()).thenReturn("db-42");

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo("db-42");
    assertThat(lastKey).isEqualTo(key("users", "TargetClassRepository:42"));
  }

  interface RawProxyView {
    @ZetaCached(key = "'users:' + (#root.targetClass.simpleName + ':' + #p0)")
    String load(String id);
  }

  @Test
  @DisplayName("a non-Advised JDK proxy target reports its interface view as #root.targetClass")
  void rawJdkProxyTargetClassIsTheInterfaceView() {
    RawProxyView raw = (RawProxyView) Proxy.newProxyInstance(
      RawProxyView.class.getClassLoader(),
      new Class<?>[] { RawProxyView.class },
      (proxy, method, args) -> "raw-" + args[0]
    );

    missRunsBody();
    assertThat(proxy(raw).load("42")).isEqualTo("raw-42");
    assertThat(lastKey).isEqualTo(key("users", "RawProxyView:42"));
  }

  interface ReentrantRefreshView {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  /** The receiver cannot invoke the view, so the refresh falls back to the advice proxy itself. */
  static class ReentrantRefreshTarget {}

  @Test
  @DisplayName("a refresh that invokes the advice proxy bypasses the cache advice instead of serving stale")
  void refreshThroughTheAdviceProxyDoesNotReenterTheCacheRead() {
    // A target keeps the pointcut's target class non-null; the terminal interceptor is the body,
    // so a reflective invocation on the proxy reaches it through the advice chain exactly like
    // the repository fallback does.
    ProxyFactory factory = new ProxyFactory();
    factory.setTarget(new ReentrantRefreshTarget());
    factory.setInterfaces(ReentrantRefreshView.class);
    factory.addAdvisor(cacheAdvisor());
    factory.addAdvisor(
      new DefaultPointcutAdvisor((MethodInterceptor) invocation -> "real-" + invocation.getArguments()[0])
    );
    ReentrantRefreshView service = (ReentrantRefreshView) factory.getProxy();

    missRunsBody();
    assertThat(service.load("42")).isEqualTo("real-42");

    // The engine serves this stale value while the refresh runs. A re-entered cache read would
    // return it as the refreshed value and renew the stale entry.
    hitServes("stale-42");
    CacheLoader<String, Object> refresh = lastLoader;
    assertThat(refresh.reload(key("users", "42"))).isEqualTo("real-42");
  }

  interface StaticHelperParent {
    String load(CharSequence id);

    static String load(String id) {
      return "static-" + id;
    }
  }

  interface StaticHelperChild extends StaticHelperParent {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  static class StaticHelperTarget implements StaticHelperParent {

    @Override
    public String load(CharSequence id) {
      return "parent-" + id;
    }
  }

  @Test
  @DisplayName("a static helper on a supertype is not the erased refresh method")
  void staticHelperOnASupertypeIsSkipped() throws Throwable {
    assertThat(refreshOf(new StaticHelperTarget(), StaticHelperChild.class)).isEqualTo("parent-42");
  }

  interface StaticCollisionParent {
    String load(CharSequence id);
  }

  interface StaticCollisionChild extends StaticCollisionParent {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  static class StaticCollisionTarget implements StaticCollisionParent {

    public static String load(String id) {
      return "static-" + id;
    }

    @Override
    public String load(CharSequence id) {
      return "parent-" + id;
    }
  }

  @Test
  @DisplayName("a same-signature static method on the target is not the refresh body")
  void staticMethodOnTheTargetIsSkipped() throws Throwable {
    assertThat(refreshOf(new StaticCollisionTarget(), StaticCollisionChild.class)).isEqualTo("parent-42");
  }

  interface PrivateHelperParent {
    String load(CharSequence id);

    private String load(String id) {
      return "private-" + id;
    }
  }

  interface PrivateHelperChild extends PrivateHelperParent {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  static class PrivateHelperTarget implements PrivateHelperParent {

    @Override
    public String load(CharSequence id) {
      return "parent-" + id;
    }
  }

  @Test
  @DisplayName("a private helper on a supertype is not the erased refresh method")
  void privateHelperOnASupertypeIsSkipped() throws Throwable {
    assertThat(refreshOf(new PrivateHelperTarget(), PrivateHelperChild.class)).isEqualTo("parent-42");
  }

  interface OverloadedParent {
    String load(Object id);

    String load(CharSequence id);
  }

  interface OverloadedChild extends OverloadedParent {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  static class OverloadedTarget implements OverloadedParent {

    @Override
    public String load(Object id) {
      return "object-" + id;
    }

    @Override
    public String load(CharSequence id) {
      return "charsequence-" + id;
    }
  }

  @Test
  @DisplayName("the erased refresh method is the most specific accepting overload")
  void erasedOverloadPicksTheMostSpecificSignature() throws Throwable {
    assertThat(refreshOf(new OverloadedTarget(), OverloadedChild.class)).isEqualTo("charsequence-42");
  }

  interface GenericBridgeRoot<T> {
    String load(T id);
  }

  interface NumberBridgeRoot<U extends Number> extends GenericBridgeRoot<U> {
    @Override
    @ZetaCached(key = "'users:' + (#id)")
    String load(U id);
  }

  static class IntegerBridgeRoot implements NumberBridgeRoot<Integer> {

    @Override
    public String load(Integer id) {
      return "integer-" + id;
    }
  }

  interface DiamondRoot<T> {
    @SuppressWarnings("unchecked")
    default T find(T id) {
      return (T) Long.valueOf(1L);
    }
  }

  interface DiamondNumeric<T extends Number> extends DiamondRoot<T> {
    @SuppressWarnings("unchecked")
    @Override
    default T find(T id) {
      return (T) Long.valueOf(2L);
    }
  }

  interface DiamondLongRepo extends DiamondRoot<Long>, DiamondNumeric<Long> {
    @ZetaCached(key = "'users:' + (#id)")
    @Override
    Long find(Long id);
  }

  static class DiamondNumericTarget implements DiamondNumeric<Long> {}

  @Test
  @DisplayName("the erased walk compares every reachable supertype instead of returning the first")
  void erasedWalkPicksTheMostSpecificDiamondDeclaration() throws Throwable {
    DiamondNumericTarget target = new DiamondNumericTarget();
    Method reported = DiamondLongRepo.class.getMethod("find", Long.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(reported);
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(new Object[] { 42L });
    when(invocation.proceed()).thenReturn("body");

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo("body");

    assertThat(lastLoader.reload(key("users", "42"))).isEqualTo(2L);
  }

  @Test
  @DisplayName("a generic bridge resolves to a method the target can invoke reflectively")
  void widestBridgeIsInvocable() throws Throwable {
    IntegerBridgeRoot target = new IntegerBridgeRoot();
    Method reported = NumberBridgeRoot.class.getMethod("load", Number.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(reported);
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(new Object[] { 42 });
    when(invocation.proceed()).thenReturn("body");

    PlanResolver resolver = new PlanResolver(null);
    CachePlan plan = resolver.lookupPlanForMethod(reported, target.getClass());
    assertThat(plan).isNotNull();
    CachePlan.Read read = (CachePlan.Read) plan;
    assertThat(resolver.targetMethod(read.specific(), target).method().getName()).isEqualTo("load");
  }

  /** Run one cached call and return what its background refresh produces. */
  private Object refreshOf(Object target, Class<?> view) throws Throwable {
    Method method = view.getMethod("load", String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(new Object[] { "42" });
    when(invocation.proceed()).thenReturn("body-42");

    missRunsBody();
    assertThat(interceptor.invoke(invocation)).isEqualTo("body-42");
    return lastLoader.reload(lastKey);
  }

  interface LeftView {
    @ZetaCached(key = "'shared:' + (#id)")
    String load(String id);
  }

  interface RightView {
    String load(String id);
  }

  interface DiamondView extends LeftView, RightView {}

  @Test
  @DisplayName("sibling interfaces with the same method signature share one plan")
  void siblingInterfaceMethodsShareOnePlan() throws NoSuchMethodException {
    Method right = RightView.class.getMethod("load", String.class);

    assertThat(resolver.matches(right, DiamondView.class)).isTrue();
  }

  interface ConflictingLeftView {
    @ZetaCached(key = "'shared:' + (#id)")
    String load(String id);
  }

  interface ConflictingRightView {
    @ZetaPut(key = "'shared:' + (#id)")
    String load(String id);
  }

  interface ConflictingDiamondView extends ConflictingLeftView, ConflictingRightView {}

  @Test
  @DisplayName("sibling interfaces with conflicting verbs fail resolution instead of splitting")
  void siblingInterfaceVerbsConflict() throws NoSuchMethodException {
    Method left = ConflictingLeftView.class.getMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(left, ConflictingDiamondView.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("mutually exclusive");
  }

  interface CommonView {
    String load(String id);
  }

  interface AnnotatedCommonView extends CommonView {
    @Override
    @ZetaCached(key = "'annotated:' + (#id)")
    String load(String id);
  }

  interface PlainCommonView extends CommonView {
    @Override
    String load(String id);
  }

  static class CommonViewImpl implements AnnotatedCommonView, PlainCommonView {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("a verb on one of two maximal interfaces sharing a parent resolves without ambiguity")
  void oneAnnotatedSiblingUnderACommonParentResolves() throws NoSuchMethodException {
    CommonView service = jdkProxy(new CommonViewImpl(), AnnotatedCommonView.class, PlainCommonView.class);
    Method common = CommonView.class.getMethod("load", String.class);

    assertThat(resolver.matches(common, service.getClass())).isTrue();

    hitServes("cached");
    assertThat(service.load("42")).isEqualTo("cached");
    assertThat(lastKey).isEqualTo(key("annotated", "42"));
  }

  interface OtherAnnotatedCommonView extends CommonView {
    @Override
    @ZetaCached(key = "'other:' + (#id)")
    String load(String id);
  }

  static class ConflictingCommonViewImpl implements AnnotatedCommonView, OtherAnnotatedCommonView {

    @Override
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("two maximal interfaces sharing a parent still conflict when their verbs disagree")
  void twoAnnotatedSiblingsUnderACommonParentConflict() throws NoSuchMethodException {
    CommonView service = jdkProxy(
      new ConflictingCommonViewImpl(),
      AnnotatedCommonView.class,
      OtherAnnotatedCommonView.class
    );
    Method common = CommonView.class.getMethod("load", String.class);

    assertThatThrownBy(() -> resolver.matches(common, service.getClass()))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("conflicting @ZetaCached")
      .hasMessageContaining("annotated")
      .hasMessageContaining("other");
  }

  interface SameAnnotatedCommonView extends CommonView {
    @Override
    @ZetaCached(key = "'annotated:' + (#id)")
    String load(String id);
  }

  static class SameCommonViewImpl implements AnnotatedCommonView, SameAnnotatedCommonView {

    @Override
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("two maximal interfaces sharing a parent and declaring equal verbs resolve to one plan")
  void equalVerbsOnSiblingsUnderACommonParentAgree() throws NoSuchMethodException {
    CommonView service = jdkProxy(new SameCommonViewImpl(), AnnotatedCommonView.class, SameAnnotatedCommonView.class);
    Method common = CommonView.class.getMethod("load", String.class);

    assertThat(resolver.matches(common, service.getClass())).isTrue();
  }

  @Test
  @DisplayName("a JDK proxy's parent-interface method matches and serves the child interface's plan")
  void jdkProxyParentInterfaceMethodMatchesTheChildPlan() throws NoSuchMethodException {
    ErasedStringRepository<String, String> target = new ErasedStringRepository<>();
    StringRepository service = (StringRepository) jdkProxy(target, StringRepository.class);
    Method parent = GenericRepository.class.getMethod("find", Object.class);

    assertThat(resolver.matches(parent, service.getClass())).isTrue();

    hitServes("cached");
    GenericRepository<String, String> parentView = service;
    assertThat(parentView.find("7")).isEqualTo("cached");
    assertThat(lastKey).isEqualTo(key("users", "7"));
  }

  interface ParentView {
    @ZetaCached(key = "'parent:' + (#p0)")
    String load(String id);
  }

  interface ChildView extends ParentView {
    @Override
    @ZetaCached(key = "'child:' + (#p0)")
    String load(String id);
  }

  static class ChildViewImpl implements ChildView {

    @Override
    public String load(String id) {
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("a proxy exposing both a child and its parent interface keeps the child plan")
  void proxyKeepsTheMoreSpecificInterfacePlan() {
    ChildView service = (ChildView) jdkProxy(new ChildViewImpl(), ChildView.class, ParentView.class);

    hitServes("cached");
    assertThat(service.load("7")).isEqualTo("cached");
    assertThat(lastKey).isEqualTo(key("child", "7"));
  }

  @Test
  @DisplayName("an unwrap stops before a target that does not expose the child interface")
  void advisedTargetKeepsTheChildInterfacePlan() throws Throwable {
    ErasedStringRepository<String, String> target = new ErasedStringRepository<>();
    StringRepository nested = plainProxy(target, StringRepository.class);
    Method parent = GenericRepository.class.getMethod("find", Object.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(parent);
    when(invocation.getThis()).thenReturn(nested);
    when(invocation.getArguments()).thenReturn(new Object[] { "7" });
    when(invocation.proceed()).thenAnswer(ignored -> target.find("7"));

    hitServes("cached");
    assertThat(interceptor.invoke(invocation)).isEqualTo("cached");
    assertThat(lastKey).isEqualTo(key("users", "7"));
  }

  @Test
  @DisplayName("a hit snapshots array arguments before the caller can mutate them")
  void hitSnapshotsArrayArguments() {
    ArrayArgumentReader service = proxy(new ArrayArgumentReader());
    String[] ids = { "a", "b" };

    hitServes("cached");
    assertThat(service.load(ids)).isEqualTo("cached");

    ids[0] = "changed";
    assertThat(lastLoader.reload(lastKey)).isEqualTo("a");
  }

  static class ConflictService {

    @ZetaCached(key = "'users:' + (#p0)")
    @ZetaPut(key = "'users:' + (#p0)")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("one method may carry one verb only")
  void verbsAreMutuallyExclusive() {
    assertRejectedAtStartup(() -> proxy(new ConflictService()), "mutually exclusive");
  }

  static class VoidReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public void load(String id) {
      // nothing to cache
    }
  }

  @Test
  @DisplayName("@ZetaCached rejects a void method")
  void voidReadIsRejected() {
    assertRejectedAtStartup(() -> proxy(new VoidReader()), "returns void");
  }

  static class BoxedVoidReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public Void load(String id) {
      return null;
    }
  }

  @Test
  @DisplayName("@ZetaCached rejects a java.lang.Void method: it can only return null")
  void boxedVoidReadIsRejected() {
    assertRejectedAtStartup(() -> proxy(new BoxedVoidReader()), "Void");
  }

  static class NamedKeyReader {

    @ZetaCached(key = "'users:' + (#id)")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a bare parameter-name key resolves to the argument directly")
  void namedSingleArgumentKey() {
    missRunsBody();
    proxy(new NamedKeyReader()).load("42");

    assertThat(lastKey).isEqualTo(key("users", "42"));
  }

  static class ResultNamedParameterReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String result) {
      return "v-" + result;
    }
  }

  @Test
  @DisplayName("a parameter named result is legal when the key does not bind #result")
  void parameterNamedResultIsLegal() {
    missRunsBody();
    proxy(new ResultNamedParameterReader()).load("42");

    assertThat(lastKey).isEqualTo(key("users", "42"));
  }

  static class ResultParameterKeyWriter {

    @ZetaPut(key = "'users:' + (#result)")
    public String save(String result) {
      return "saved-" + result;
    }
  }

  @Test
  @DisplayName("a #result key resolves to the body result even when a parameter is named result")
  void resultKeyNeverBindsTheParameterOfTheSameName() {
    proxy(new ResultParameterKeyWriter()).save("42");

    verify(zeta).put(eq(key("users", "saved-42")), eq("saved-42"), any(PutPolicy.class));
  }

  static class PrefixedParameterNames {

    @ZetaCached(key = "'users:' + (#accountId)")
    public String byAccount(String accountId, int page, String p01) {
      return "a-" + accountId;
    }

    @ZetaCached(key = "'users:' + (#page)")
    public String byPage(String accountId, int page, String p01) {
      return "p-" + page;
    }

    @ZetaCached(key = "'users:' + (#p01)")
    public String byNonCanonical(String accountId, int page, String p01) {
      return "n-" + p01;
    }

    @ZetaCached(key = "'users:' + (#a1)")
    public String byPosition(String accountId, int page, String p01) {
      return "i-" + page;
    }
  }

  @Test
  @DisplayName("a parameter name starting with a/p is a name, never a positional reference")
  void prefixedParameterNamesTakeTheNamePath() {
    PrefixedParameterNames service = proxy(new PrefixedParameterNames());

    missRunsBody();
    service.byAccount("acme", 9, "p1");
    assertThat(lastKey).isEqualTo(key("users", "acme"));

    missRunsBody();
    service.byPage("acme", 9, "p1");
    assertThat(lastKey).isEqualTo(key("users", 9));

    missRunsBody();
    service.byNonCanonical("acme", 9, "p1");
    assertThat(lastKey).isEqualTo(key("users", "p1"));

    missRunsBody();
    service.byPosition("acme", 9, "p1");
    assertThat(lastKey).isEqualTo(key("users", 9));
  }

  static class OutOfRangeKeyReader {

    @ZetaCached(key = "'users:' + (#p1)")
    public String load(String id) {
      return id;
    }
  }

  static class OutOfRangeAliasNameReader {

    @ZetaCached(key = "'users:' + (#p1)")
    public String load(String p1) {
      return p1;
    }
  }

  static class ZeroArgumentNamedKeyReader {

    @ZetaCached(key = "'users:' + (#foo)")
    public String load() {
      return "v";
    }
  }

  @Test
  @DisplayName("an out-of-range #pN fails at proxy creation")
  void outOfRangeArgumentReferenceFailsAtStartup() {
    assertRejectedAtStartup(() -> proxy(new OutOfRangeKeyReader()), "addresses parameter 1");
  }

  @Test
  @DisplayName("a parameter named like an out-of-range positional alias cannot answer for it")
  void outOfRangeAliasParameterNameIsRejected() {
    assertRejectedAtStartup(() -> proxy(new OutOfRangeAliasNameReader()), "addresses parameter 1");
  }

  @Test
  @DisplayName("a zero-argument method reports an unknown variable, not missing parameter metadata")
  void zeroArgumentUnknownVariableIsNotBlamedOnParameterMetadata() {
    assertRejectedAtStartup(() -> proxy(new ZeroArgumentNamedKeyReader()), "unknown variable '#foo'");
  }

  static class PaddedOutOfRangeKeyReader {

    @ZetaCached(key = "'users:' + (  #p1  )")
    public String load(String id) {
      return id;
    }
  }

  static class PaddedOutOfRangeTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "  #p1  ")
    public String load(String id) {
      return id;
    }
  }

  static class PaddedOutOfRangeUnlessReader {

    @ZetaCached(key = "'users:' + (#p0)", unless = "  #p1  ")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("surrounding whitespace does not hide an out-of-range reference in key, TTL or unless")
  void paddedOutOfRangeReferencesFailAtStartup() {
    assertRejectedAtStartup(() -> proxy(new PaddedOutOfRangeKeyReader()), "cache key", "addresses parameter 1");
    assertRejectedAtStartup(() -> proxy(new PaddedOutOfRangeTtlReader()), "hardTtl", "addresses parameter 1");
    assertRejectedAtStartup(() -> proxy(new PaddedOutOfRangeUnlessReader()), "unless", "addresses parameter 1");
  }

  static class WhitespaceTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = " 60000 ", softTtl = "\t5000\n")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("TTL literals are stripped and folded to constants")
  void ttlLiteralsAreStripped() {
    WhitespaceTtlReader service = proxy(new WhitespaceTtlReader());
    missRunsBody();
    service.load("42");
    GetPolicy first = lastOptions;

    missRunsBody();
    service.load("43");

    assertThat(first.hardTtlMs().getAsLong()).isEqualTo(60_000L);
    assertThat(first.softTtlMs().getAsLong()).isEqualTo(5_000L);
    assertThat(lastOptions).as("both constants prebuild one options instance").isSameAs(first);
  }

  static class SignedTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = " 0 ", softTtl = " +5000 ")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a signed TTL literal is folded: zero means inherit and a leading plus is accepted")
  void signedTtlLiteralsAreFolded() {
    SignedTtlReader service = proxy(new SignedTtlReader());
    missRunsBody();
    service.load("42");
    GetPolicy first = lastOptions;

    missRunsBody();
    service.load("43");

    assertThat(first.hardTtlMs().getAsLong()).isZero();
    assertThat(first.softTtlMs().getAsLong()).isEqualTo(5_000L);
    assertThat(lastOptions).as("both signed literals stay constants").isSameAs(first);
  }

  static class DisabledSoftTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "-1")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("softTtl = -1 is the explicit disable sentinel and reaches the policy unchanged")
  void minusOneSoftTtlMeansDisabled() {
    DisabledSoftTtlReader service = proxy(new DisabledSoftTtlReader());
    missRunsBody();
    service.load("42");

    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(-1L);
  }

  @Test
  @DisplayName("a disabled soft window serves the stale entry instead of arming a background refresh")
  void disabledSoftWindowNeverRefreshes() {
    DisabledSoftTtlReader service = proxy(new DisabledSoftTtlReader());
    missRunsBody();
    service.load("42");

    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.RETURN);
  }

  @Test
  @DisplayName("a live soft window still refreshes behind the caller")
  void liveSoftWindowRefreshes() {
    proxy(new SoftWindowReader()).load("42");

    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.SOFT_REFRESH);
  }

  static class SoftWindowReader {

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "5000")
    public String load(String id) {
      return "v";
    }
  }

  static class DynamicHardTtlDisabledSoftReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p1", softTtl = "-1")
    public String load(String id, int ttl) {
      return "v";
    }
  }

  @Test
  @DisplayName("a policy built per call still reports the disabled soft window")
  void lazilyBuiltPolicyKeepsTheDisabledSoftWindow() {
    DynamicHardTtlDisabledSoftReader service = proxy(new DynamicHardTtlDisabledSoftReader());
    missRunsBody();
    service.load("42", 5_000);

    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(-1L);
    assertThat(lastOptions.stalePolicy())
      .as("a context-bound TTL must not lose the disable sentinel on the way to the engine")
      .isEqualTo(StalePolicy.RETURN);
  }

  static class DisabledSoftTtlLongLiteralReader {

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "-1L")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("softTtl = -1L folds as a constant and keeps the disable sentinel (not 0 = inherit)")
  void minusOneLongLiteralSoftTtlStaysDisabled() {
    DisabledSoftTtlLongLiteralReader service = proxy(new DisabledSoftTtlLongLiteralReader());
    missRunsBody();
    service.load("42");
    GetPolicy first = lastOptions;

    missRunsBody();
    service.load("43");

    assertThat(first.softTtlMs().getAsLong()).isEqualTo(-1L);
    assertThat(lastOptions).as("a suffixed sentinel is still a constant").isSameAs(first);
  }

  static class NegativeHardTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "-5")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a negative hard TTL other than -1 is a startup error, not a silent inherit")
  void negativeHardTtlFailsStartup() {
    assertRejectedAtStartup(() -> proxy(new NegativeHardTtlReader()), "hardTtl", "negative");
  }

  static class NegativeSoftTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "-2")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a negative soft TTL other than -1 is a startup error")
  void otherNegativeSoftTtlFailsStartup() {
    assertRejectedAtStartup(() -> proxy(new NegativeSoftTtlReader()), "softTtl", "negative");
  }

  static class SuffixedTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "60000L", softTtl = "5000L")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a numeric SpEL literal is folded like a digits-only TTL")
  void suffixedTtlLiteralsAreFolded() {
    SuffixedTtlReader service = proxy(new SuffixedTtlReader());
    missRunsBody();
    service.load("42");
    GetPolicy first = lastOptions;

    missRunsBody();
    service.load("43");

    assertThat(first.hardTtlMs().getAsLong()).isEqualTo(60_000L);
    assertThat(first.softTtlMs().getAsLong()).isEqualTo(5_000L);
    assertThat(lastOptions).as("both suffixed literals prebuild one options instance").isSameAs(first);
  }

  static class UnaryPlusTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "+60000L", softTtl = "+5000L")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("unary-plus TTL literals fold to constants instead of evaluating SpEL per call")
  void unaryPlusTtlLiteralsAreFolded() {
    UnaryPlusTtlReader service = proxy(new UnaryPlusTtlReader());
    missRunsBody();
    service.load("42");
    GetPolicy first = lastOptions;

    missRunsBody();
    service.load("43");

    assertThat(first.hardTtlMs().getAsLong()).isEqualTo(60_000L);
    assertThat(first.softTtlMs().getAsLong()).isEqualTo(5_000L);
    assertThat(lastOptions).as("unary-plus literals are constants").isSameAs(first);
  }

  static class ConstructorTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "new java.math.BigDecimal('100.00')")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a constructor TTL evaluates as a runtime expression")
  void constructorTtlEvaluates() {
    proxy(new ConstructorTtlReader()).load("42");

    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(100L);
  }

  static class UnresolvedTtlPlaceholderReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "${users.hardTtl}")
    public String load(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("an unresolved TTL placeholder names the attribute instead of reaching the SpEL parser")
  void unresolvedTtlPlaceholderFailsStartup() {
    assertRejectedAtStartup(
      () -> proxy(new UnresolvedTtlPlaceholderReader()),
      "hardTtl",
      "placeholder was not resolved"
    );
  }

  static class PlaceholderReader {

    @ZetaCached(key = "'users:' + #p0", hardTtl = "${users.hardTtl}", softTtl = "${users.softTtl}")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("${...} placeholders resolve in both TTL attributes at plan resolution")
  void placeholdersResolveInBothTtls() {
    DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
    beanFactory.addEmbeddedValueResolver(value ->
      value.replace("${users.hardTtl}", "60000").replace("${users.softTtl}", "5000")
    );
    resolver = new PlanResolver(beanFactory);
    interceptor = new ZetaCacheInterceptor(zeta, cache, resolver);
    missRunsBody();

    proxy(new PlaceholderReader()).load("42");

    assertThat(lastKey).isEqualTo(key("users", "42"));
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(60_000L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(5_000L);
  }

  static class DurationLiteralsReader {

    @ZetaCached(key = "'ms:' + #p0", hardTtl = "500ms", softTtl = "30s")
    public String msAndSec(String id) {
      return id;
    }

    @ZetaCached(key = "'min:' + #p0", hardTtl = "5m", softTtl = "off")
    public String minAndOff(String id) {
      return id;
    }

    @ZetaCached(key = "'hr:' + #p0", hardTtl = "1h", softTtl = "PT5M")
    public String hourAndIso(String id) {
      return id;
    }

    @ZetaCached(key = "'perm:' + #p0", hardTtl = "permanent", softTtl = "7d")
    public String permanentAndDays(String id) {
      return id;
    }

    @ZetaCached(key = "'dyn:' + #p0", hardTtl = "#p1", softTtl = "#p2")
    public String dynamicDuration(String id, Duration hard, Duration soft) {
      return id;
    }
  }

  static class DurationLiteralsWriter {

    @ZetaPut(key = "'put-ms:' + #p0", hardTtl = "500ms", softTtl = "30s")
    public String msAndSec(String id) {
      return id;
    }

    @ZetaPut(key = "'put-min:' + #p0", hardTtl = "5m", softTtl = "off")
    public String minAndOff(String id) {
      return id;
    }

    @ZetaPut(key = "'put-hr:' + #p0", hardTtl = "1h", softTtl = "PT5M")
    public String hourAndIso(String id) {
      return id;
    }

    @ZetaPut(key = "'put-perm:' + #p0", hardTtl = "permanent", softTtl = "7d")
    public String permanentAndDays(String id) {
      return id;
    }

    @ZetaPut(key = "'put-dyn:' + #p0", hardTtl = "#p1", softTtl = "#p2")
    public String dynamicDuration(String id, Duration hard, Duration soft) {
      return id;
    }
  }

  static class DefaultPlaceholderDurationReader {

    @ZetaCached(key = "'ph:' + #p0", hardTtl = "${app.ttl:5m}", softTtl = "${app.soft:off}")
    public String read(String id) {
      return id;
    }

    @ZetaPut(key = "'ph-put:' + #p0", hardTtl = "${app.ttl:5m}", softTtl = "${app.soft:30s}")
    public String write(String id) {
      return id;
    }
  }

  static class HardOffReader {

    @ZetaCached(key = "'u:' + #p0", hardTtl = "off")
    public String load(String id) {
      return id;
    }
  }

  static class SoftPermanentReader {

    @ZetaCached(key = "'u:' + #p0", softTtl = "permanent")
    public String load(String id) {
      return id;
    }
  }

  static class ZeroDurationWriter {

    @ZetaPut(key = "'u:' + #p0", hardTtl = "0s")
    public String save(String id) {
      return id;
    }
  }

  static class NegativeDurationReader {

    @ZetaCached(key = "'u:' + #p0", softTtl = "-5s")
    public String load(String id) {
      return id;
    }
  }

  static class IsoZeroDurationReader {

    @ZetaCached(key = "'u:' + #p0", hardTtl = "PT0S")
    public String load(String id) {
      return id;
    }
  }

  static class InvalidDurationLiteralWriter {

    @ZetaPut(key = "'u:' + #p0", hardTtl = "5w")
    public String save(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("@ZetaCached and @ZetaPut accept duration literals, keywords, and dynamic Duration SpEL")
  void durationLiteralsKeywordsAndDynamicDurationWorkOnReadAndWrite() {
    DurationLiteralsReader reader = proxy(new DurationLiteralsReader());

    missRunsBody();
    reader.msAndSec("1");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(500L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(30_000L);

    missRunsBody();
    reader.minAndOff("1");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(300_000L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(-1L);
    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.RETURN);

    missRunsBody();
    reader.hourAndIso("1");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(3_600_000L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(300_000L);

    missRunsBody();
    reader.permanentAndDays("1");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(Long.MAX_VALUE);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(7L * 86_400_000L);

    missRunsBody();
    reader.dynamicDuration("1", Duration.ofMinutes(2), Duration.ofSeconds(15));
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(120_000L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(15_000L);

    missRunsBody();
    reader.dynamicDuration("1", Duration.ZERO, Duration.ofSeconds(1));
    assertThatThrownBy(() -> lastOptions.hardTtlMs().getAsLong()).isInstanceOf(IllegalArgumentException.class);

    DurationLiteralsWriter writer = proxy(new DurationLiteralsWriter());
    ArgumentCaptor<PutPolicy> putOpts = ArgumentCaptor.forClass(PutPolicy.class);

    writer.msAndSec("1");
    writer.minAndOff("1");
    writer.hourAndIso("1");
    writer.permanentAndDays("1");
    writer.dynamicDuration("1", Duration.ofMinutes(3), Duration.ofSeconds(20));

    verify(zeta, times(5)).put(anyString(), any(), putOpts.capture());
    List<PutPolicy> captured = putOpts.getAllValues();
    assertThat(captured.get(0)).isEqualTo(new PutPolicy(500L, 30_000L, false));
    assertThat(captured.get(1)).isEqualTo(new PutPolicy(300_000L, -1L, false));
    assertThat(captured.get(2)).isEqualTo(new PutPolicy(3_600_000L, 300_000L, false));
    assertThat(captured.get(3)).isEqualTo(new PutPolicy(Long.MAX_VALUE, 7L * 86_400_000L, false));
    assertThat(captured.get(4)).isEqualTo(new PutPolicy(180_000L, 20_000L, false));
  }

  @Test
  @DisplayName("${app.ttl:5m} placeholders resolve defaults and property overrides to duration millis")
  void durationPlaceholderWithDefaultResolves() {
    StandardEnvironment env = new StandardEnvironment();
    DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
    beanFactory.addEmbeddedValueResolver(env::resolveRequiredPlaceholders);
    resolver = new PlanResolver(beanFactory);
    interceptor = new ZetaCacheInterceptor(zeta, cache, resolver);

    DefaultPlaceholderDurationReader defaulted = proxy(new DefaultPlaceholderDurationReader());
    missRunsBody();
    defaulted.read("1");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(300_000L);
    assertThat(lastOptions.softTtlMs().getAsLong()).isEqualTo(-1L);

    ArgumentCaptor<PutPolicy> putOpts = ArgumentCaptor.forClass(PutPolicy.class);
    defaulted.write("1");
    verify(zeta).put(eq("ph-put:1"), eq("1"), putOpts.capture());
    assertThat(putOpts.getValue()).isEqualTo(new PutPolicy(300_000L, 30_000L, false));

    env.getPropertySources().addFirst(new MapPropertySource("override", Map.of("app.ttl", "45s")));
    resolver = new PlanResolver(beanFactory);
    interceptor = new ZetaCacheInterceptor(zeta, cache, resolver);
    missRunsBody();
    proxy(new DefaultPlaceholderDurationReader()).read("2");
    assertThat(lastOptions.hardTtlMs().getAsLong()).isEqualTo(45_000L);
  }

  @Test
  @DisplayName("invalid, non-positive, soft-permanent, and hard-off TTL declarations fail startup")
  void invalidAndMisplacedDurationKeywordsFailStartup() {
    assertRejectedAtStartup(() -> proxy(new HardOffReader()), "hardTtl", "cannot be disabled");
    assertRejectedAtStartup(() -> proxy(new SoftPermanentReader()), "softTtl", "cannot be permanent");
    assertRejectedAtStartup(() -> proxy(new InvalidDurationLiteralWriter()), "hardTtl");
    assertThatThrownBy(() -> proxy(new ZeroDurationWriter())).hasRootCauseInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> proxy(new NegativeDurationReader())).hasRootCauseInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> proxy(new IsoZeroDurationReader())).hasRootCauseInstanceOf(IllegalArgumentException.class);
  }

  static class ResultKeyReader {

    @ZetaCached(key = "'users:' + (#result.id)")
    public Saved load(String id) {
      return new Saved(id, "ACTIVE", 1L);
    }
  }

  @Test
  @DisplayName("a read key cannot use #result")
  void readKeyCannotUseResult() {
    assertRejectedAtStartup(() -> proxy(new ResultKeyReader()), "#result", "does not bind a method result");
  }

  static class ResultTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#result.ttl")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a read TTL cannot use #result")
  void readTtlCannotUseResult() {
    assertRejectedAtStartup(() -> proxy(new ResultTtlReader()), "hardTtl", "#result");
  }

  static class ResultSoftTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "#result.ttl")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a read soft TTL cannot use #result")
  void readSoftTtlCannotUseResult() {
    assertRejectedAtStartup(() -> proxy(new ResultSoftTtlReader()), "softTtl", "#result");
  }

  static class ResultBeforeInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result.id)", beforeInvocation = true)
    public Saved rename(String id) {
      return new Saved(id, "ACTIVE", 1L);
    }
  }

  @Test
  @DisplayName("a beforeInvocation invalidation key cannot use #result")
  void beforeInvocationKeyCannotUseResult() {
    assertRejectedAtStartup(() -> proxy(new ResultBeforeInvalidator()), "#result", "does not bind a method result");
  }

  static class VoidResultInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result)")
    public void rename(String id) {
      // no result to bind
    }
  }

  @Test
  @DisplayName("a void invalidation cannot use #result, even after the body")
  void voidInvalidationKeyCannotUseResult() {
    assertRejectedAtStartup(() -> proxy(new VoidResultInvalidator()), "#result", "does not bind a method result");
  }

  static class LiteralResultKeyReader {

    @ZetaCached(key = "'users:' + ('#result')")
    public String load(String id) {
      return id;
    }
  }

  static class DoubleQuotedLiteralResultKeyReader {

    @ZetaCached(key = "'users:' + (\"#result\")")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("#result inside a string literal is not a variable reference")
  void resultInsideAStringLiteralIsAllowed() {
    missRunsBody();
    proxy(new LiteralResultKeyReader()).load("42");

    assertThat(lastKey).isEqualTo(key("users", "#result"));
  }

  @Test
  @DisplayName("#result inside a double-quoted string literal is not a variable reference")
  void resultInsideADoubleQuotedStringLiteralIsAllowed() {
    missRunsBody();
    proxy(new DoubleQuotedLiteralResultKeyReader()).load("42");

    assertThat(lastKey).isEqualTo(key("users", "#result"));
  }

  // ---------------------------------------------------------------------
  // @ZetaPut: the write
  // ---------------------------------------------------------------------

  static class UserWriter {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaPut(key = "'users:' + (#p0)")
    public String save(String id) {
      calls.incrementAndGet();
      return "saved-" + id;
    }
  }

  @Test
  @DisplayName("a write runs the body and writes its non-null result through")
  void writeThroughNonNullResult() {
    UserWriter target = new UserWriter();
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);

    assertThat(proxy(target).save("42")).isEqualTo("saved-42");
    assertThat(target.calls).hasValue(1);
    verify(zeta).put(eq(key("users", "42")), eq("saved-42"), options.capture());
    assertThat(options.getValue().sync()).as("the write default is local-only, like PutPolicy").isFalse();
    assertThat(options.getValue().hardTtlMs()).isZero();
  }

  static class ConditionOnlyWriter {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaPut(key = "'users:' + #p0", condition = "#p0 != null")
    public String save(String id) {
      calls.incrementAndGet();
      return "saved-" + id;
    }
  }

  @Test
  @DisplayName("a write condition that reads a parameter builds the pre-body context")
  void writeConditionReadsParameter() {
    ConditionOnlyWriter target = new ConditionOnlyWriter();

    assertThat(proxy(target).save("42")).isEqualTo("saved-42");
    assertThat(target.calls).hasValue(1);
    verify(zeta).put(eq(key("users", "42")), eq("saved-42"), any(PutPolicy.class));
  }

  interface ArrayGuardWriter {
    @ZetaPut(key = "'counts:' + ('k:' + #id)", unless = "#counts[0] == 5")
    String save(String id, int[] counts);
  }

  static class MutatingArrayGuardWriter implements ArrayGuardWriter {

    @Override
    public String save(String id, int[] counts) {
      counts[0] = 0;
      return "saved-" + id;
    }
  }

  @Test
  @DisplayName("a post-body unless reads the array the caller passed, not the one the body rewrote")
  void postBodyUnlessSeesTheCallerArray() {
    ArrayGuardWriter service = proxy(new MutatingArrayGuardWriter());

    assertThat(service.save("1", new int[] { 5 })).isEqualTo("saved-1");

    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
  }

  @Test
  @DisplayName("the same post-body unless still admits a write the caller's array allows")
  void postBodyUnlessAdmitsTheCallerArray() {
    ArrayGuardWriter service = proxy(new MutatingArrayGuardWriter());

    assertThat(service.save("2", new int[] { 0 })).isEqualTo("saved-2");

    verify(zeta).put(eq(key("counts", "k:2")), eq("saved-2"), any(PutPolicy.class));
  }

  static class TtlWriter {

    @ZetaPut(key = "'users:' + (#p0)", hardTtl = "60000", softTtl = "5000", sync = false)
    public String save(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("write TTL overrides and sync=false reach the facade")
  void writeOverridesReachFacade() {
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);
    proxy(new TtlWriter()).save("42");

    verify(zeta).put(eq(key("users", "42")), eq("v"), options.capture());
    assertThat(options.getValue().sync()).isFalse();
    assertThat(options.getValue().hardTtlMs()).isEqualTo(60_000L);
    assertThat(options.getValue().softTtlMs()).isEqualTo(5_000L);
  }

  @Test
  @DisplayName("a write with two constant TTLs reuses one prebuilt PutPolicy across calls")
  void constantWriteTtlsReuseOnePrebuiltOptions() {
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);
    TtlWriter service = proxy(new TtlWriter());

    service.save("1");
    service.save("2");

    verify(zeta, times(2)).put(anyString(), any(), options.capture());
    assertThat(options.getAllValues().get(0)).isSameAs(options.getAllValues().get(1));
    assertThat(options.getValue().hardTtlMs()).isEqualTo(60_000L);
    assertThat(options.getValue().softTtlMs()).isEqualTo(5_000L);
  }

  static class TypeReferenceTtlWriter {

    @ZetaPut(key = "'users:' + #p0", hardTtl = "T(java.util.concurrent.TimeUnit).MINUTES.toMillis(5)", sync = false)
    public String save(String id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a type-reference TTL evaluates as a runtime expression")
  void typeReferenceWriteTtlEvaluates() {
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);

    proxy(new TypeReferenceTtlWriter()).save("42");

    verify(zeta).put(eq(key("users", "42")), eq("v"), options.capture());
    assertThat(options.getValue().hardTtlMs()).isEqualTo(300_000L);
  }

  static class DynamicTtlWriter {

    final List<String> events = new ArrayList<>();

    @ZetaPut(key = "'users:' + (#p0)", hardTtl = "#root.target.nextTtl(#p0)", sync = false)
    public String save(String id) {
      events.add("body");
      return "v";
    }

    public long nextTtl(String id) {
      events.add("ttl");
      return "vip".equals(id) ? 1000L : 5L;
    }
  }

  @Test
  @DisplayName("a write TTL expression is evaluated after the body, when the write happens")
  void writeTtlExpressionIsEvaluatedAtWriteTime() {
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);
    DynamicTtlWriter target = new DynamicTtlWriter();

    assertThat(proxy(target).save("vip")).isEqualTo("v");

    verify(zeta).put(eq(key("users", "vip")), eq("v"), options.capture());
    assertThat(target.events).containsExactly("body", "ttl");
    assertThat(options.getValue().sync()).isFalse();
    assertThat(options.getValue().hardTtlMs()).isEqualTo(1000L);
  }

  static class NullWriter {

    final AtomicInteger ttlEvaluations = new AtomicInteger();

    @ZetaPut(key = "'users:' + (#p0)", hardTtl = "#root.target.nextTtl()", sync = false)
    public String save(String id) {
      return null;
    }

    public long nextTtl() {
      ttlEvaluations.incrementAndGet();
      return 1000L;
    }
  }

  @Test
  @DisplayName("a null write result writes nothing and evaluates no TTL")
  void nullWriteWritesNothing() {
    NullWriter target = new NullWriter();

    assertThat(proxy(target).save("42")).isNull();
    assertThat(target.ttlEvaluations).hasValue(0);
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
  }

  static class VetoedTtlWriter {

    final AtomicInteger ttlEvaluations = new AtomicInteger();

    @ZetaPut(key = "'users:' + (#p0)", hardTtl = "#root.target.nextTtl()", unless = "true", sync = false)
    public String save(String id) {
      return "v-" + id;
    }

    public long nextTtl() {
      ttlEvaluations.incrementAndGet();
      return 1000L;
    }
  }

  @Test
  @DisplayName("a vetoed write evaluates no TTL")
  void vetoedWriteEvaluatesNoTtl() {
    VetoedTtlWriter target = new VetoedTtlWriter();

    assertThat(proxy(target).save("42")).isEqualTo("v-42");
    assertThat(target.ttlEvaluations).hasValue(0);
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
  }

  static class ThrowingWriter {

    @ZetaPut(key = "'users:' + (#p0)")
    public String save(String id) {
      throw new IllegalStateException("boom");
    }
  }

  @Test
  @DisplayName("a write body exception writes nothing and propagates")
  void writeBodyFailurePropagates() {
    ThrowingWriter service = proxy(new ThrowingWriter());

    assertThatThrownBy(() -> service.save("42"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("boom");
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
  }

  static class PreflightWriter {

    final AtomicInteger calls = new AtomicInteger();

    /** A bare parameter key keeps a null argument a null key instead of the text "null". */
    @ZetaPut(key = "#p0")
    public String save(String id) {
      calls.incrementAndGet();
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a result-independent write key fails before the body runs")
  void resultIndependentWriteKeyFailsBeforeTheBody() {
    PreflightWriter target = new PreflightWriter();

    assertThatThrownBy(() -> proxy(target).save(null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    assertThat(target.calls).hasValue(0);
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
  }

  static class SyncedWriter {

    @ZetaPut(key = "'users:' + (#p0)", sync = true)
    public String save(String id) {
      return "v-" + id;
    }
  }

  /**
   * A caller rejection from the facade is not a cache-engine failure: it must reach the
   * caller instead of being logged away as a failed write.
   */
  @Test
  @DisplayName("a synced write's caller rejection propagates to the caller")
  void syncedWriteCallerRejectionPropagates() {
    doThrow(new IllegalArgumentException("cacheKey must not be null or blank"))
      .when(zeta)
      .put(anyString(), any(), any(PutPolicy.class));

    assertThatThrownBy(() -> proxy(new SyncedWriter()).save("u1"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("cacheKey must not be null or blank");
  }

  static class MutableEntity {

    String id;

    MutableEntity(String id) {
      this.id = id;
    }

    public String getId() {
      return id;
    }
  }

  static class MutatingWriter {

    @ZetaPut(key = "'users:' + (#p0.id)")
    public MutableEntity save(MutableEntity entity) {
      entity.id = "mutated";
      return entity;
    }
  }

  @Test
  @DisplayName("a result-independent key sees the argument state of the call, not the body's mutation")
  void resultIndependentKeyIsResolvedBeforeTheBodyMutatesArguments() {
    MutableEntity entity = new MutableEntity("original");

    proxy(new MutatingWriter()).save(entity);

    verify(zeta).put(eq(key("users", "original")), eq(entity), any(PutPolicy.class));
  }

  static class HugeTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "99999999999999999999")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a digits-only TTL literal outside the long range fails resolution with a clear message")
  void hugeTtlLiteralFailsResolution() {
    assertRejectedAtStartup(() -> proxy(new HugeTtlReader()), "hardTtl", "exceeds the long range");
  }

  static class UnencodableTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "3000000000000")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a constant TTL above the packed entry range fails resolution, not the first miss")
  void unencodableConstantTtlFailsResolution() {
    assertRejectedAtStartup(() -> proxy(new UnencodableTtlReader()), "hardTtl", "out of range");
  }

  static class NumberTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p1")
    public String load(String id, Number ttl) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a dynamic TTL outside the long range is rejected, not wrapped")
  void hugeNumericTtlIsRejected() {
    NumberTtlReader service = proxy(new NumberTtlReader());

    missRunsBody();
    service.load("big", new BigInteger("9223372036854775808"));
    assertThatThrownBy(() -> lastOptions.hardTtlMs().getAsLong()).isInstanceOf(IllegalStateException.class);

    missRunsBody();
    service.load("decimal", new BigDecimal("9223372036854775808"));
    assertThatThrownBy(() -> lastOptions.hardTtlMs().getAsLong()).isInstanceOf(IllegalStateException.class);
  }

  @Test
  @DisplayName("a floating-point dynamic TTL is rejected")
  void floatingDynamicTtlIsRejected() {
    NumberTtlReader service = proxy(new NumberTtlReader());

    missRunsBody();
    service.load("double", 1500.5d);
    assertThatThrownBy(() -> lastOptions.hardTtlMs().getAsLong()).isInstanceOf(IllegalStateException.class);

    missRunsBody();
    service.load("float", 1500.5f);
    assertThatThrownBy(() -> lastOptions.hardTtlMs().getAsLong()).isInstanceOf(IllegalStateException.class);
  }

  @Test
  @DisplayName("a dynamic TTL outside the encodable range is rejected")
  void dynamicUnencodableTtlIsRejected() {
    NumberTtlReader service = proxy(new NumberTtlReader());

    missRunsBody();
    service.load("huge", 3_000_000_000_000L);

    assertThatThrownBy(() -> lastOptions.hardTtlMs().getAsLong()).isInstanceOf(RuntimeException.class);
  }

  /** A generated-id entity: the id only exists after the body ran. */
  public static class Saved {

    private final String id;
    private final String status;
    private final long ttl;

    Saved(String id, String status, long ttl) {
      this.id = id;
      this.status = status;
      this.ttl = ttl;
    }

    public String getId() {
      return id;
    }

    public String getStatus() {
      return status;
    }

    public long getTtl() {
      return ttl;
    }
  }

  static class ResultKeyWriter {

    @ZetaPut(key = "'users:' + (#result.id)", hardTtl = "#result.ttl")
    public Saved save(String name) {
      return new Saved("id-" + name, "ACTIVE", 60_000L);
    }
  }

  @Test
  @DisplayName("#result is available to a @ZetaPut key and TTL because the body already returned")
  void writeResolvesResultInKeyAndTtl() {
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);
    Saved saved = proxy(new ResultKeyWriter()).save("u1");

    verify(zeta).put(eq(key("users", "id-u1")), eq(saved), options.capture());
    assertThat(options.getValue().hardTtlMs()).isEqualTo(60_000L);
  }

  static class NullResultKeyWriter {

    @ZetaPut(key = "#result?.id")
    public Saved save(String name) {
      return new Saved(null, "ACTIVE", 1L);
    }
  }

  @Test
  @DisplayName("a result-dependent @ZetaPut key that resolves to null skips the write after the body")
  void nullResultWriteKeySkipsTheWrite() {
    Saved saved = proxy(new NullResultKeyWriter()).save("u1");

    assertThat(saved.getId()).isNull();
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
  }

  static class WholeResultWriter {

    @ZetaPut(key = "'users:' + (#result)")
    public String save(String id) {
      return "saved-" + id;
    }
  }

  @Test
  @DisplayName("a whole-result key reads the bound result directly")
  void wholeResultKeyUsesTheResult() {
    proxy(new WholeResultWriter()).save("42");

    verify(zeta).put(eq(key("users", "saved-42")), eq("saved-42"), any(PutPolicy.class));
  }

  static class ConditionalWriter {

    @ZetaPut(key = "'users:' + (#result.id)", unless = "#result.status != 'ACTIVE'")
    public Saved save(String status) {
      return new Saved("id-" + status, status, 1L);
    }
  }

  @Test
  @DisplayName("@ZetaPut.unless vetoes the write but still returns the value")
  void writeUnlessVetoesTheWrite() {
    ConditionalWriter service = proxy(new ConditionalWriter());

    assertThat(service.save("ACTIVE").getId()).isEqualTo("id-ACTIVE");
    verify(zeta, times(1)).put(eq(key("users", "id-ACTIVE")), any(), any(PutPolicy.class));

    assertThat(service.save("ARCHIVED").getStatus()).isEqualTo("ARCHIVED");
    verify(zeta, times(1)).put(anyString(), any(), any(PutPolicy.class));
  }

  static class FailingWriteUnlessService {

    @ZetaPut(key = "'users:' + (#p0)", unless = "#result.id.charAt(99) == 'x'")
    public Saved save(String id) {
      return new Saved(id, "ACTIVE", 1L);
    }
  }

  @Test
  @DisplayName("a runtime write-unless failure is thrown to the caller")
  void runtimeWriteUnlessFailureIsThrown() {
    FailingWriteUnlessService service = proxy(new FailingWriteUnlessService());

    assertThatThrownBy(() -> service.save("v")).isInstanceOf(RuntimeException.class);
  }

  static class BrokenWriteUnless {

    @ZetaPut(key = "'users:' + (#p0)", unless = "#result +")
    public Saved save(String id) {
      return new Saved(id, "ACTIVE", 1L);
    }
  }

  @Test
  @DisplayName("a broken @ZetaPut.unless fails at proxy creation")
  void brokenWriteUnlessFailsAtStartup() {
    assertRejectedAtStartup(() -> proxy(new BrokenWriteUnless()), "cannot be parsed");
  }

  // ---------------------------------------------------------------------
  // @ZetaInvalidate: the removal
  // ---------------------------------------------------------------------

  static class InvalidatingService {

    final List<String> events = new ArrayList<>();

    @ZetaInvalidate(key = "'users:' + (#p0)")
    public String rename(String id) {
      events.add("body");
      return "renamed-" + id;
    }
  }

  @Test
  @DisplayName("an invalidation runs after the body by default")
  void invalidationRunsAfterBody() {
    InvalidatingService target = new InvalidatingService();
    ArgumentCaptor<InvalidatePolicy> options = ArgumentCaptor.forClass(InvalidatePolicy.class);
    doAnswer(invocation -> target.events.add("invalidate"))
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));

    assertThat(proxy(target).rename("42")).isEqualTo("renamed-42");

    assertThat(target.events).containsExactly("body", "invalidate");
    verify(zeta).invalidate(eq(key("users", "42")), options.capture());
    assertThat(options.getValue().scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
    assertThat(options.getValue().immediate()).isFalse();
  }

  static class BeforeInvocationService {

    final List<String> events = new ArrayList<>();

    @ZetaInvalidate(key = "'users:' + (#p0)", beforeInvocation = true, scope = InvalidatePolicy.Scope.LOCAL)
    public String rename(String id) {
      events.add("body");
      return "renamed-" + id;
    }
  }

  @Test
  @DisplayName("beforeInvocation invalidates before the body, immediately, in the declared scope")
  void beforeInvocationRunsFirst() {
    BeforeInvocationService target = new BeforeInvocationService();
    ArgumentCaptor<InvalidatePolicy> options = ArgumentCaptor.forClass(InvalidatePolicy.class);
    doAnswer(invocation -> target.events.add("invalidate"))
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));

    proxy(target).rename("42");

    assertThat(target.events).containsExactly("invalidate", "body");
    verify(zeta).invalidate(eq(key("users", "42")), options.capture());
    assertThat(options.getValue().scope()).isEqualTo(InvalidatePolicy.Scope.LOCAL);
    assertThat(options.getValue().immediate()).isTrue();
  }

  static class ResultInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result.id)")
    public Saved rename(String name) {
      return new Saved("id-" + name, "ACTIVE", 1L);
    }
  }

  @Test
  @DisplayName("an after-the-body invalidation resolves #result in its key")
  void invalidationResolvesResultInKey() {
    proxy(new ResultInvalidator()).rename("u1");

    verify(zeta).invalidate(eq(key("users", "id-u1")), any(InvalidatePolicy.class));
  }

  @Test
  @DisplayName("one plan reuses the same prebuilt InvalidatePolicy instance across calls")
  void invalidationOptionsArePrebuiltOnce() {
    InvalidatingService service = proxy(new InvalidatingService());
    ArgumentCaptor<InvalidatePolicy> options = ArgumentCaptor.forClass(InvalidatePolicy.class);

    service.rename("1");
    service.rename("2");

    verify(zeta, times(2)).invalidate(anyString(), options.capture());
    assertThat(options.getAllValues().get(0)).isSameAs(options.getAllValues().get(1));
  }

  static class NullResultInvalidator {

    @ZetaInvalidate(key = "#result?.id")
    public Saved rename(String name) {
      return null;
    }
  }

  @Test
  @DisplayName("a null-safe key on a null body result is a no-op removal instead of a failure")
  void nullResultSkipsNullSafeResultKey() {
    assertThat(proxy(new NullResultInvalidator()).rename("u1")).isNull();

    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class DirectNullResultInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result.id)")
    public Saved rename(String name) {
      return null;
    }
  }

  @Test
  @DisplayName("a direct #result dereference on a null result fails; #result?.id is the null-safe form")
  void directNullResultDereferenceFails() {
    DirectNullResultInvalidator service = proxy(new DirectNullResultInvalidator());

    assertThatThrownBy(() -> service.rename("u1")).isInstanceOf(SpelEvaluationException.class);
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class FallbackInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result != null ? #result.id : #p0)")
    public Saved rename(String id) {
      return null;
    }
  }

  @Test
  @DisplayName("a null result still runs a result-dependent key that has its own null fallback")
  void nullResultRunsFallbackExpression() {
    assertThat(proxy(new FallbackInvalidator()).rename("u1")).isNull();

    verify(zeta).invalidate(eq(key("users", "u1")), any(InvalidatePolicy.class));
  }

  static class NullFallbackInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result != null ? #result.id : #p0.id)")
    public Saved rename(Saved fallback) {
      return null;
    }
  }

  @Test
  @DisplayName("a null result does not hide a failure from another null variable")
  void nullResultDoesNotHideAnotherVariableFailure() {
    NullFallbackInvalidator service = proxy(new NullFallbackInvalidator());

    assertThatThrownBy(() -> service.rename(null)).isInstanceOf(SpelEvaluationException.class);
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class NullKeyResultInvalidator {

    @ZetaInvalidate(key = "#result.id")
    public Saved rename(String name) {
      return new Saved(null, "ACTIVE", 1L);
    }
  }

  @Test
  @DisplayName("a result-dependent key that resolves to null is a no-op removal")
  void nullResultKeySkipsInvalidation() {
    assertThat(proxy(new NullKeyResultInvalidator()).rename("u1").getId()).isNull();

    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class NullKeyInvalidator {

    @ZetaInvalidate(key = "#p0")
    public String rename(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a null key from a non-result expression stays a configuration error")
  void nullNonResultKeyIsAnError() {
    NullKeyInvalidator service = proxy(new NullKeyInvalidator());

    assertThatThrownBy(() -> service.rename(null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class ThrowingInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)")
    public String rename(String id) {
      throw new IllegalStateException("boom");
    }
  }

  @Test
  @DisplayName("a throwing invalidation body leaves the cache untouched")
  void throwingInvalidationBodyLeavesCacheUntouched() {
    ThrowingInvalidator service = proxy(new ThrowingInvalidator());

    assertThatThrownBy(() -> service.rename("42")).isInstanceOf(IllegalStateException.class);
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  // ---------------------------------------------------------------------
  // flat-key contract
  // ---------------------------------------------------------------------

  static class ContainerKeyReader {

    @ZetaCached(key = "#p0")
    public String load(List<String> ids) {
      return "v";
    }
  }

  @Test
  @DisplayName("a container key is refused instead of stringified into an identity hash")
  void containerKeyIsRefused() {
    ContainerKeyReader service = proxy(new ContainerKeyReader());

    assertThatThrownBy(() -> service.load(List.of("a", "b")))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("container")
      .hasMessageContaining("List");
    verify(zeta, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class));
  }

  static class NumberKeyReader {

    @ZetaCached(key = "'users:' + #p0")
    public String load(Number id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a Long and an Integer that print the same share one flat key")
  void longAndIntegerShareOneKey() {
    NumberKeyReader service = proxy(new NumberKeyReader());

    missRunsBody();
    service.load(42L);
    String fromLong = lastKey;

    missRunsBody();
    service.load(Integer.valueOf(42));

    assertThat(fromLong).isEqualTo("users:42");
    assertThat(lastKey).isEqualTo(fromLong);
  }

  static class PrefixInvalidator {

    @ZetaInvalidate(prefix = "'users:'")
    public void importAll() {}
  }

  @Test
  @DisplayName("a prefix declaration sweeps the family through clearPrefix")
  void prefixDeclarationClearsTheFamily() {
    proxy(new PrefixInvalidator()).importAll();

    verify(zeta).clearPrefix(eq("users:"), any(InvalidatePolicy.class));
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class KeyAndKeysInvalidator {

    @ZetaInvalidate(key = "'users:' + #p0", keys = "#p1")
    public void rename(String id, List<String> ids) {}
  }

  static class KeysAndPrefixInvalidator {

    @ZetaInvalidate(keys = "#p0", prefix = "'users:'")
    public void rename(List<String> ids) {}
  }

  static class KeyAndPrefixInvalidator {

    @ZetaInvalidate(key = "'users:' + #p0", prefix = "'users:'")
    public void rename(String id) {}
  }

  static class NeitherTargetInvalidator {

    @ZetaInvalidate
    public void rename(String id) {}
  }

  @Test
  @DisplayName("a declaration naming more than one target (key, keys, prefix) fails startup")
  void multipleInvalidateTargetsFailStartup() {
    assertRejectedAtStartup(
      () -> proxy(new KeyAndKeysInvalidator()),
      "declares multiple targets",
      "mutually exclusive"
    );
    assertRejectedAtStartup(
      () -> proxy(new KeysAndPrefixInvalidator()),
      "declares multiple targets",
      "mutually exclusive"
    );
    assertRejectedAtStartup(
      () -> proxy(new KeyAndPrefixInvalidator()),
      "declares multiple targets",
      "mutually exclusive"
    );
  }

  @Test
  @DisplayName("a declaration naming none of key, keys, or prefix fails startup")
  void missingTargetFailsStartup() {
    assertRejectedAtStartup(() -> proxy(new NeitherTargetInvalidator()), "declares none of key, keys, or prefix");
  }
}
