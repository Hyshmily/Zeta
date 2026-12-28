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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.ProxyMethodInvocation;
import org.springframework.aop.TargetSource;
import org.springframework.aop.framework.Advised;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.aop.support.DefaultIntroductionAdvisor;
import org.springframework.aop.support.DefaultPointcutAdvisor;
import org.springframework.aop.support.DelegatingIntroductionInterceptor;

@ZetaUnitTest
class AnnotationProxyAndRefreshBypassTest {

  private PlanResolver resolver;
  private AnnotationHarness harness;

  private String lastKey;
  private CacheLoader<Object> lastLoader;
  private boolean hit;
  private Object hitValue;

  @BeforeEach
  void setUp() {
    HotKeyCache cache = mock(HotKeyCache.class);
    resolver = new PlanResolver(null);
    harness = AnnotationHarness.create(mock(Zeta.class), cache, resolver);
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      lastKey = invocation.getArgument(0);
      lastLoader = invocation.getArgument(1);
      return hit ? hitValue : lastLoader.load(lastKey);
    });
  }

  private void miss() {
    hit = false;
    hitValue = null;
  }

  private void hitServes(Object value) {
    hit = true;
    hitValue = value;
  }

  private static <T> T plainProxy(Object target, Class<T> iface) {
    ProxyFactory factory = new ProxyFactory();
    factory.setTarget(target);
    factory.setInterfaces(iface);
    return iface.cast(factory.getProxy());
  }

  private static <T> T rawProxy(Class<T> iface) {
    return iface.cast(
      Proxy.newProxyInstance(
        iface.getClassLoader(),
        new Class<?>[] { iface },
        (p, m, a) ->
          switch (m.getName()) {
            case "equals" -> p == a[0];
            case "hashCode" -> System.identityHashCode(p);
            case "toString" -> iface.getSimpleName() + "@" + Integer.toHexString(System.identityHashCode(p));
            default -> "raw-" + a[0];
          }
      )
    );
  }

  private Object refreshOf(Object target, Class<?> view) throws Throwable {
    MethodInvocation invocation = stubInvocation(view.getMethod("load", String.class), target, "42", "body-42");
    miss();
    assertThat(harness.interceptor().invoke(invocation)).isEqualTo("body-42");
    return lastLoader.reload(lastKey);
  }

  private static MethodInvocation stubInvocation(
    Method method,
    Object target,
    Object arg,
    Object result
  ) throws Throwable {
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(new Object[] { arg });
    when(invocation.proceed()).thenReturn(result);
    return invocation;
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
  void finalMethodWithInterfaceViewAndJdkProxyWork() {
    assertThat(AopUtils.canApply(harness.advisor().getPointcut(), FinalMethodImpl.class, false)).isTrue();
    miss();
    FinalMethodView service = harness.jdkProxy(new FinalMethodImpl(), FinalMethodView.class);
    assertThat(service.getClass()).isNotSameAs(FinalMethodImpl.class);
    assertThat(service.load("42")).isEqualTo("v-42");
    assertThat(lastKey).isEqualTo("users:42");
  }

  static class RefreshReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "v-" + id;
    }
  }

  @Test
  void backgroundRefreshRunsOffInvocationThreadAndReleasedLoaderSkipsChain() throws Exception {
    RefreshReader target = new RefreshReader();
    AtomicInteger adviceCalls = new AtomicInteger();
    MethodInterceptor counting = inv -> {
      adviceCalls.incrementAndGet();
      return inv.proceed();
    };
    RefreshReader service = harness.proxy(target, counting);

    hitServes("cached-42");
    assertThat(service.load("42")).isEqualTo("cached-42");
    assertThat(adviceCalls).hasValue(0);

    CacheLoader<Object> retained = lastLoader;
    // Post-return load() and reload() must both bypass the released invocation chain on the caller thread.
    assertThat(retained.load("users:42")).isEqualTo("v-42");
    assertThat(retained.reload("users:42")).isEqualTo("v-42");
    assertThat(adviceCalls).hasValue(0);
    assertThat(target.calls).hasValue(2);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(() -> retained.reload("users:42")).get(5, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
    assertThat(target.calls).hasValue(3);
  }

  static class ThrowingRefreshReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      throw new IllegalStateException("source down: " + id);
    }
  }

  @Test
  void refreshFailureIsThrownToEngine() {
    hitServes("stale-42");
    assertThat(harness.proxy(new ThrowingRefreshReader()).load("42")).isEqualTo("stale-42");
    assertThatThrownBy(() -> lastLoader.reload("users:42"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("source down: 42");
  }

  static class NonStaticTargetSource implements TargetSource {

    final RefreshReader target = new RefreshReader();
    final AtomicInteger released = new AtomicInteger();

    @Override
    public Class<?> getTargetClass() {
      return RefreshReader.class;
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
  void nonStaticTargetSourceRefreshInvokesActualTargetWithoutReenteringAdvice() {
    NonStaticTargetSource source = new NonStaticTargetSource();
    ProxyFactory factory = new ProxyFactory();
    factory.setTargetSource(source);
    factory.setProxyTargetClass(true);
    factory.addAdvisor(harness.advisor());
    RefreshReader service = (RefreshReader) factory.getProxy();

    hitServes("stale-42");
    assertThat(service.load("42")).isEqualTo("stale-42");
    assertThat(lastLoader.reload("users:42")).isEqualTo("v-42");
    assertThat(source.target.calls).hasValue(1);
    assertThat(source.released).hasValue(1);
  }

  interface ProxyOnlyReader {
    @ZetaCached(key = "'users:' + (#id)")
    String fetch(String id);
  }

  @Test
  void jdkProxyWithoutUserClassBindsParameterNames() {
    ProxyFactory factory = new ProxyFactory();
    factory.setInterfaces(ProxyOnlyReader.class);
    factory.addAdvisor(harness.advisor());
    factory.addAdvisor(new DefaultPointcutAdvisor((MethodInterceptor) inv -> "proxied-" + inv.getArguments()[0]));
    miss();
    assertThat(((ProxyOnlyReader) factory.getProxy()).fetch("42")).isEqualTo("proxied-42");
    assertThat(lastKey).isEqualTo("users:42");
  }

  interface Audited {
    String audit();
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
  void nestedAndMixinProxiesUnwrapToRealTargetForRefresh() throws Throwable {
    NestedProxyReaderImpl target = new NestedProxyReaderImpl();
    NestedProxyReader nested = plainProxy(target, NestedProxyReader.class);
    MethodInvocation invocation = stubInvocation(
      NestedProxyReaderImpl.class.getMethod("load", String.class),
      nested,
      "42",
      "real-42"
    );
    when(invocation.proceed()).thenAnswer(ignored -> target.load("42"));
    miss();
    assertThat(harness.interceptor().invoke(invocation)).isEqualTo("real-42");
    assertThat(lastLoader.reload("users:42")).isEqualTo("real-42");
    assertThat(target.calls).hasValue(2);

    NestedProxyReaderImpl mixinTarget = new NestedProxyReaderImpl();
    ProxyFactory inner = new ProxyFactory(mixinTarget);
    inner.setInterfaces(NestedProxyReader.class);
    inner.addAdvisor(
      new DefaultIntroductionAdvisor(new DelegatingIntroductionInterceptor((Audited) () -> "audit"), Audited.class)
    );
    inner.addAdvisor(harness.advisor());
    ProxyFactory outer = new ProxyFactory(inner.getProxy());
    outer.setInterfaces(NestedProxyReader.class);
    outer.addAdvisor(harness.advisor());
    NestedProxyReader service = (NestedProxyReader) outer.getProxy();

    miss();
    assertThat(service.load("42")).isEqualTo("real-42");
    hitServes("stale-42");
    assertThat(lastLoader.reload("users:42")).isEqualTo("real-42");
    assertThat(mixinTarget.calls).hasValue(2);
  }

  static class AnnotatedObjectMethod {

    @ZetaCached(key = "'users:toString'")
    @Override
    public String toString() {
      return "annotated";
    }
  }

  @Test
  void objectMethodsNeverMatch() throws NoSuchMethodException {
    assertThat(resolver.matches(Object.class.getMethod("toString"), AnnotatedObjectMethod.class)).isFalse();
    assertThat(
      resolver.matches(AnnotatedObjectMethod.class.getMethod("toString"), AnnotatedObjectMethod.class)
    ).isFalse();
  }

  static class ArraySnapshotReader {

    @ZetaCached(key = "'users:' + ('k')")
    public String stringHead(String[] ids) {
      return ids[0];
    }

    @ZetaCached(key = "'users:' + ('k')")
    public String nestedBytes(byte[][] ids) {
      return ids[0][0] + ":" + ids[1][0];
    }

    @ZetaCached(key = "'users:' + ('k')")
    public String objectArray(Object[] payload) {
      return String.valueOf(((byte[]) payload[0])[0]);
    }

    @ZetaCached(key = "'users:' + ('k')")
    public String varargs(Object... payload) {
      return String.valueOf(((byte[]) payload[1])[0]);
    }

    @ZetaCached(key = "'users:' + ('k')")
    public String cyclic(Object[][] matrix) {
      return String.valueOf(matrix[0] == matrix);
    }

    @ZetaCached(key = "'users:' + ('k')")
    public String selfMutating(int[] ids) {
      int first = ids[0];
      ids[0] = 99;
      return String.valueOf(first);
    }
  }

  @Test
  void arrayArgumentsAreSnapshottedDeeplyOnHitMissAndRefresh() {
    ArraySnapshotReader service = harness.proxy(new ArraySnapshotReader());

    String[] ids = { "a", "b" };
    hitServes("cached");
    assertThat(service.stringHead(ids)).isEqualTo("cached");
    ids[0] = "changed";
    assertThat(lastLoader.reload(lastKey)).isEqualTo("a");

    miss();
    byte[][] matrix = { { 1 }, { 2 } };
    assertThat(service.nestedBytes(matrix)).isEqualTo("1:2");
    matrix[0][0] = 9;
    assertThat(lastLoader.reload(lastKey)).isEqualTo("1:2");

    Object[] payload = { new byte[] { 1 } };
    assertThat(service.objectArray(payload)).isEqualTo("1");
    ((byte[]) payload[0])[0] = 9;
    assertThat(lastLoader.reload(lastKey)).isEqualTo("1");

    byte[] tail = { 1 };
    assertThat(service.varargs("k", tail)).isEqualTo("1");
    tail[0] = 9;
    assertThat(lastLoader.reload(lastKey)).isEqualTo("1");

    Object[][] cycle = new Object[1][];
    cycle[0] = cycle;
    assertThat(service.cyclic(cycle)).isEqualTo("true");
    cycle[0] = null;
    assertThat(lastLoader.reload(lastKey)).isEqualTo("true");

    assertThat(service.selfMutating(new int[] { 1 })).isEqualTo("1");
    assertThat(lastLoader.reload(lastKey)).isEqualTo("1");
    assertThat(lastLoader.reload(lastKey)).isEqualTo("1");
  }

  interface RepositoryView {
    @ZetaCached(key = "'users:' + (#id)")
    String load(String id);
  }

  static class RepositoryTarget {

    final AtomicInteger calls = new AtomicInteger();

    String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  @Test
  void interfaceProxyTargetAndRawJdkProxyResolveAndReload() throws Throwable {
    RepositoryTarget repoTarget = new RepositoryTarget();
    TargetSource source = mock(TargetSource.class);
    when(source.isStatic()).thenReturn(true);
    when(source.getTarget()).thenReturn(repoTarget);
    RepositoryView nested = (RepositoryView) Proxy.newProxyInstance(
      RepositoryView.class.getClassLoader(),
      new Class<?>[] { RepositoryView.class, Advised.class },
      (p, m, a) ->
        switch (m.getName()) {
          case "getTargetSource" -> source;
          case "getProxiedInterfaces" -> new Class<?>[] { RepositoryView.class };
          case "getTargetClass" -> null;
          case "equals" -> p == a[0];
          case "hashCode" -> System.identityHashCode(p);
          case "toString" -> "NestedRepositoryView@" + Integer.toHexString(System.identityHashCode(p));
          default -> repoTarget.load((String) a[0]);
        }
    );
    MethodInvocation invocation = stubInvocation(
      RepositoryView.class.getMethod("load", String.class),
      nested,
      "42",
      null
    );
    when(invocation.proceed()).thenAnswer(ignored -> nested.load("42"));
    miss();
    assertThat(harness.interceptor().invoke(invocation)).isEqualTo("real-42");
    assertThat(lastLoader.reload("users:42")).isEqualTo("real-42");
    assertThat(repoTarget.calls).hasValue(2);

    miss();
    assertThat(harness.proxy(rawProxy(RepositoryView.class)).load("42")).isEqualTo("raw-42");
    assertThat(lastKey).isEqualTo("users:42");
  }

  interface RawTargetClassView {
    @ZetaCached(key = "'users:' + (#root.targetClass.simpleName + ':' + #p0)")
    String load(String id);
  }

  @Test
  void rawJdkProxyReportsInterfaceViewAsTargetClass() {
    miss();
    assertThat(harness.proxy(rawProxy(RawTargetClassView.class)).load("42")).isEqualTo("raw-42");
    assertThat(lastKey).isEqualTo("users:RawTargetClassView:42");
  }

  interface GenericRepository<T, ID> {
    T find(ID id);
  }

  interface StringRepository extends GenericRepository<String, String> {
    @Override
    @ZetaCached(key = "'users:' + (#id)")
    String find(String id);
  }

  static class ErasedStringRepository<T, ID> implements GenericRepository<T, ID> {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    @SuppressWarnings("unchecked")
    public T find(ID id) {
      calls.incrementAndGet();
      return (T) ("erased-" + id);
    }
  }

  interface ErasedCrudRepository<T, ID> {
    Optional<T> findById(ID id);
  }

  interface ErasedUserRepository extends ErasedCrudRepository<String, String> {
    @Override
    @ZetaCached(key = "'users:' + (#id)")
    Optional<String> findById(String id);
  }

  static class ErasedSimpleRepository implements ErasedCrudRepository<String, Object> {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    public Optional<String> findById(Object id) {
      calls.incrementAndGet();
      return Optional.of("db-" + id);
    }
  }

  static class ParentOnlyTarget implements GenericRepository<String, Object> {

    final AtomicInteger calls = new AtomicInteger();

    @Override
    public String find(Object id) {
      calls.incrementAndGet();
      return "base-" + id;
    }
  }

  interface TargetClassRepository extends GenericRepository<String, String> {
    @Override
    @ZetaCached(key = "'users:' + (#root.targetClass.simpleName + ':' + #id)")
    String find(String id);
  }

  @Test
  void genericRepositoryProxiesReenterQueryProxyAndKeepChildTable() throws Throwable {
    ErasedStringRepository<String, String> target = new ErasedStringRepository<>();
    AtomicInteger queryCalls = new AtomicInteger();
    MethodInterceptor query = inv -> {
      queryCalls.incrementAndGet();
      return target.find((String) inv.getArguments()[0]);
    };
    StringRepository service = (StringRepository) harness.jdkProxyWith(
      (Object) target,
      new Class<?>[] { StringRepository.class },
      query
    );

    hitServes("cached");
    assertThat(service.find("42")).isEqualTo("cached");
    assertThat(lastLoader.reload(lastKey)).isEqualTo("erased-42");
    assertThat(queryCalls).hasValue(1);
    assertThat(service.find("7")).isEqualTo("cached");
    GenericRepository<String, String> parent = service;
    assertThat(parent.find("7")).isEqualTo("cached");
    assertThat(lastLoader.reload(lastKey)).isEqualTo("erased-7");
    assertThat(queryCalls).hasValue(2);

    ParentOnlyTarget baseTarget = new ParentOnlyTarget();
    AtomicInteger baseQueryCalls = new AtomicInteger();
    StringRepository repo = (StringRepository) harness.jdkProxyWith(
      (Object) baseTarget,
      new Class<?>[] { StringRepository.class },
      (MethodInterceptor) inv -> {
        if ("find".equals(inv.getMethod().getName())) {
          baseQueryCalls.incrementAndGet();
          return "query-" + inv.getArguments()[0];
        }
        return inv.proceed();
      }
    );
    miss();
    assertThat(((GenericRepository<String, String>) repo).find("7")).isEqualTo("query-7");
    assertThat(lastLoader.reload(lastKey)).isEqualTo("query-7");
    assertThat(baseQueryCalls).hasValue(2);
    assertThat(baseTarget.calls).hasValue(0);
    assertThat(resolver.cachedTable(repo.getClass()).userClass()).isEqualTo(StringRepository.class);
    assertThat(resolver.matches(GenericRepository.class.getMethod("find", Object.class), service.getClass())).isTrue();

    StringRepository nested = plainProxy(target, StringRepository.class);
    MethodInvocation advisedInv = stubInvocation(
      GenericRepository.class.getMethod("find", Object.class),
      nested,
      "7",
      "erased-7"
    );
    hitServes("cached");
    assertThat(harness.interceptor().invoke(advisedInv)).isEqualTo("cached");
    assertThat(lastKey).isEqualTo("users:7");

    Object tcProxy = harness.jdkProxy(baseTarget, TargetClassRepository.class);
    ProxyMethodInvocation pm = mock(ProxyMethodInvocation.class);
    when(pm.getMethod()).thenReturn(GenericRepository.class.getMethod("find", Object.class));
    when(pm.getThis()).thenReturn(baseTarget);
    when(pm.getProxy()).thenReturn(tcProxy);
    when(pm.getArguments()).thenReturn(new Object[] { "42" });
    when(pm.proceed()).thenReturn("db-42");
    miss();
    assertThat(harness.interceptor().invoke(pm)).isEqualTo("db-42");
    assertThat(lastKey).isEqualTo("users:TargetClassRepository:42");

    ErasedSimpleRepository simple = new ErasedSimpleRepository();
    MethodInvocation erasedInv = stubInvocation(
      ErasedUserRepository.class.getMethod("findById", String.class),
      simple,
      "42",
      Optional.of("db-42")
    );
    miss();
    assertThat(harness.interceptor().invoke(erasedInv)).isEqualTo(Optional.of("db-42"));
    assertThat(lastLoader.reload("users:42")).isEqualTo("db-42");
    assertThat(simple.calls).hasValue(1);
  }

  @Test
  void refreshThroughAdviceProxyBypassesCacheRead() {
    ProxyFactory factory = new ProxyFactory();
    factory.setTarget(new RepositoryTarget());
    factory.setInterfaces(RepositoryView.class);
    factory.addAdvisor(harness.advisor());
    factory.addAdvisor(new DefaultPointcutAdvisor((MethodInterceptor) inv -> "real-" + inv.getArguments()[0]));
    RepositoryView service = (RepositoryView) factory.getProxy();

    miss();
    assertThat(service.load("42")).isEqualTo("real-42");
    hitServes("stale-42");
    assertThat(lastLoader.reload("users:42")).isEqualTo("real-42");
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

  static class StaticCollisionTarget implements StaticHelperParent {

    public static String load(String id) {
      return "static-" + id;
    }

    @Override
    public String load(CharSequence id) {
      return "parent-" + id;
    }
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

  @Test
  void erasedMethodSelectionSkipsStaticPrivateAndPicksMostSpecific() throws Throwable {
    StaticHelperParent staticTarget = id -> "parent-" + id;
    PrivateHelperParent privateTarget = id -> "parent-" + id;
    assertThat(refreshOf(staticTarget, StaticHelperChild.class)).isEqualTo("parent-42");
    assertThat(refreshOf(new StaticCollisionTarget(), StaticHelperChild.class)).isEqualTo("parent-42");
    assertThat(refreshOf(privateTarget, PrivateHelperChild.class)).isEqualTo("parent-42");
    assertThat(refreshOf(new OverloadedTarget(), OverloadedChild.class)).isEqualTo("charsequence-42");

    DiamondNumericTarget diamond = new DiamondNumericTarget();
    MethodInvocation diamondInv = stubInvocation(
      DiamondLongRepo.class.getMethod("find", Long.class),
      diamond,
      42L,
      "body"
    );
    miss();
    assertThat(harness.interceptor().invoke(diamondInv)).isEqualTo("body");
    assertThat(lastLoader.reload("users:42")).isEqualTo(2L);

    IntegerBridgeRoot bridgeTarget = new IntegerBridgeRoot();
    Method reported = NumberBridgeRoot.class.getMethod("load", Number.class);
    CachePlan.Read read = (CachePlan.Read) resolver.lookupPlanForMethod(reported, bridgeTarget.getClass());
    assertThat(resolver.targetMethod(read.specific(), bridgeTarget).method().getName()).isEqualTo("load");
  }
}
