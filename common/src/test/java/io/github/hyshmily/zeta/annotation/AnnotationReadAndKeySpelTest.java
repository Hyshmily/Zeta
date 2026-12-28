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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.StalePolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.aopalliance.intercept.MethodInvocation;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.aop.framework.AopConfigException;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

@ZetaUnitTest
class AnnotationReadAndKeySpelTest {

  private Zeta zeta;
  private HotKeyCache cache;
  private PlanResolver resolver;
  private AnnotationHarness harness;

  private String lastKey;
  private GetPolicy lastOptions;
  private TtlDeclaration lastDeclaredTtl;
  private Boolean lastShouldCache;
  private Throwable lastLoadFailure;
  private boolean hit;
  private Object hitValue;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    cache = mock(HotKeyCache.class);
    resolver = new PlanResolver(null);
    harness = AnnotationHarness.create(zeta, cache, resolver);
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      lastKey = invocation.getArgument(0);
      CacheLoader<Object> loader = invocation.getArgument(1);
      lastOptions = invocation.getArgument(2);
      lastDeclaredTtl = invocation.getArgument(3);
      if (hit) {
        return hitValue;
      }
      try {
        Object loaded = loader.load(lastKey);
        lastShouldCache = loader.isCacheable(lastKey, loaded);
        return loaded;
      } catch (RuntimeException failure) {
        lastLoadFailure = failure;
        throw failure;
      }
    });
  }

  private <T> T proxy(T target) {
    return harness.proxy(target);
  }

  private void miss() {
    hit = false;
    hitValue = null;
  }

  private void hitServes(Object value) {
    hit = true;
    hitValue = value;
  }

  private static void assertRejected(ThrowingCallable call, String... fragments) {
    Throwable thrown = catchThrowable(call);
    assertThat(thrown).isInstanceOf(AopConfigException.class);
    Throwable diagnosis = thrown;
    while (diagnosis != null && !(diagnosis instanceof IllegalStateException)) {
      diagnosis = diagnosis.getCause();
    }
    assertThat(diagnosis).isInstanceOf(IllegalStateException.class);
    for (String fragment : fragments) {
      assertThat(diagnosis.getMessage()).contains(fragment);
    }
  }

  static class UserReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  static class PrefixedReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "#p0", keyPrefix = "users:", pattern = "users:*")
    public String load(String id) {
      calls.incrementAndGet();
      return "real-" + id;
    }
  }

  @Test
  void keyPrefixBuildsFamilyKeyWithoutSpelAndStillSatisfiesPattern() {
    PrefixedReader target = new PrefixedReader();
    PrefixedReader service = proxy(target);
    miss();

    assertThat(service.load("42")).isEqualTo("real-42");
    assertThat(target.calls).hasValue(1);
    assertThat(lastKey).isEqualTo("users:42");
  }

  static class QuietReader {

    @ZetaCached(key = "'audit:' + (#p0)", report = false)
    public String load(String id) {
      return "loaded-" + id;
    }
  }

  static class NestedOptionalReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public Optional<Optional<String>> load(String id) {
      return Optional.of(Optional.of("v-" + id));
    }
  }

  @Test
  void missAndHitHonorFlatKeyAndDefaults() {
    UserReader target = new UserReader();
    UserReader service = proxy(target);
    miss();

    assertThat(service.load("42")).isEqualTo("real-42");
    assertThat(target.calls).hasValue(1);
    assertThat(lastKey).isEqualTo("users:42");
    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.SOFT_REFRESH);
    assertThat(lastOptions.report()).isTrue();
    assertThat(lastOptions.callerRunsLoader()).isTrue();
    assertThat(lastDeclaredTtl).isNull();

    hitServes("cached-42");
    assertThat(service.load("42")).isEqualTo("cached-42");
    assertThat(target.calls).hasValue(1);
  }

  @Test
  void freshHitProbesBeforeBuildingLoaderAndCarriesReportFlag() {
    UserReader target = new UserReader();
    when(cache.getIfFresh("users:42", true)).thenReturn("probe-42");
    assertThat(proxy(target).load("42")).isEqualTo("probe-42");
    assertThat(target.calls).hasValue(0);

    when(cache.getIfFresh("audit:42", false)).thenReturn("v-42");
    assertThat(proxy(new QuietReader()).load("42")).isEqualTo("v-42");
    verify(cache).getIfFresh("audit:42", false);

    when(cache.getIfFresh("users:42", true)).thenReturn(Optional.of("v-42"));
    assertThat(proxy(new NestedOptionalReader()).load("42")).isEqualTo(Optional.of(Optional.of("v-42")));
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  @Test
  void nestedOptionalKeepsItsOuterWrapperOnMissAndHit() {
    NestedOptionalReader service = proxy(new NestedOptionalReader());
    miss();
    assertThat(service.load("42")).isEqualTo(Optional.of(Optional.of("v-42")));
    hitServes(Optional.of("v-42"));
    assertThat(service.load("42")).isEqualTo(Optional.of(Optional.of("v-42")));
  }

  static class ConstantAndRootKeys {

    @ZetaCached(key = "'users:' + ('fixed')")
    public String literal(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (1 + 2)")
    public String arithmetic(String id) {
      return id;
    }

    @ZetaCached(key = "'quotes:' + (#root.methodName + ':' + #p0)")
    public String methodName(String symbol) {
      return symbol;
    }

    @ZetaCached(key = "'quotes:' + (#root.methodName + ':' + #root.args[0] + ':' + #root.targetClass.simpleName)")
    public String rootAccessors(String symbol) {
      return symbol;
    }

    @ZetaCached(key = "'users:' + ('#result')")
    public String singleQuotedResult(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (\"#result\")")
    public String doubleQuotedResult(String id) {
      return id;
    }
  }

  @Test
  void constantRootAndLiteralResultKeysResolve() {
    ConstantAndRootKeys service = proxy(new ConstantAndRootKeys());
    miss();

    service.literal("42");
    assertThat(lastKey).isEqualTo("users:fixed");
    service.arithmetic("42");
    assertThat(lastKey).isEqualTo("users:3");
    service.methodName("ACME");
    assertThat(lastKey).isEqualTo("quotes:methodName:ACME");
    service.rootAccessors("ACME");
    assertThat(lastKey).isEqualTo("quotes:rootAccessors:ACME:ConstantAndRootKeys");
    service.singleQuotedResult("42");
    assertThat(lastKey).isEqualTo("users:#result");
    service.doubleQuotedResult("42");
    assertThat(lastKey).isEqualTo("users:#result");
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
  void beanReferenceInKeyResolvesThroughBeanFactory() {
    StaticListableBeanFactory beanFactory = new StaticListableBeanFactory();
    beanFactory.addBean("keys", new KeyHelper());
    harness = AnnotationHarness.create(zeta, cache, new PlanResolver(beanFactory));
    miss();

    proxy(new BeanReferenceKey()).load("42");
    assertThat(lastKey).isEqualTo("users:k-42");
  }

  static class NamedAndPrefixedReaders {

    @ZetaCached(key = "'users:' + (#id)")
    public String byName(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)")
    public String resultParamUnused(String result) {
      return result;
    }

    @ZetaCached(key = "'users:' + (#accountId)")
    public String byAccount(String accountId, int page, String p01) {
      return accountId;
    }

    @ZetaCached(key = "'users:' + (#page)")
    public String byPage(String accountId, int page, String p01) {
      return String.valueOf(page);
    }

    @ZetaCached(key = "'users:' + (#p01)")
    public String byNonCanonical(String accountId, int page, String p01) {
      return p01;
    }

    @ZetaCached(key = "'users:' + (#a1)")
    public String byPosition(String accountId, int page, String p01) {
      return String.valueOf(page);
    }
  }

  @Test
  void namedResultNamedAndPrefixedParametersBindProperly() {
    NamedAndPrefixedReaders service = proxy(new NamedAndPrefixedReaders());
    miss();

    service.byName("42");
    assertThat(lastKey).isEqualTo("users:42");
    service.resultParamUnused("42");
    assertThat(lastKey).isEqualTo("users:42");
    service.byAccount("acme", 9, "p1");
    assertThat(lastKey).isEqualTo("users:acme");
    service.byPage("acme", 9, "p1");
    assertThat(lastKey).isEqualTo("users:9");
    service.byNonCanonical("acme", 9, "p1");
    assertThat(lastKey).isEqualTo("users:p1");
    service.byPosition("acme", 9, "p1");
    assertThat(lastKey).isEqualTo("users:9");
  }

  static class ThrowingReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) {
      throw new IllegalStateException("source down: " + id);
    }
  }

  static class CheckedThrowingReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public String load(String id) throws IOException {
      throw new IOException("disk down: " + id);
    }
  }

  @Test
  void bodyExceptionsPropagateAndCheckedOnesAreRestored() {
    miss();
    assertThatThrownBy(() -> proxy(new ThrowingReader()).load("42"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("source down: 42");
    assertThat(lastLoadFailure).isInstanceOf(IllegalStateException.class);
    assertThat(lastShouldCache).isNull();

    miss();
    assertThatThrownBy(() -> proxy(new CheckedThrowingReader()).load("42"))
      .isInstanceOf(IOException.class)
      .hasMessage("disk down: 42");
    assertThat(lastLoadFailure).isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IOException.class);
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
  void nullIsNeverStored() {
    NullReturningReader target = new NullReturningReader();
    NullReturningReader service = proxy(target);
    miss();
    assertThat(service.load("42")).isNull();
    assertThat(service.load("42")).isNull();
    assertThat(target.calls).hasValue(2);
    assertThat(lastShouldCache).isFalse();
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

  static class NumberKeyReader {

    @ZetaCached(key = "'users:' + #p0")
    public String load(Number id) {
      return "v-" + id;
    }
  }

  static class ContainerKeyReader {

    @ZetaCached(key = "#p0")
    public String load(List<String> ids) {
      return "v";
    }
  }

  @Test
  void keyFamiliesIsolateNumbersShareOneKeyAndContainersAreRefused() {
    miss();
    proxy(new UsersService()).load("1");
    String usersKey = lastKey;
    proxy(new OrdersService()).load("1");
    assertThat(usersKey).isEqualTo("users:1");
    assertThat(lastKey).isEqualTo("orders:1");

    NumberKeyReader numbers = proxy(new NumberKeyReader());
    numbers.load(42L);
    String fromLong = lastKey;
    numbers.load(42);
    assertThat(fromLong).isEqualTo("users:42").isEqualTo(lastKey);

    assertThatThrownBy(() -> proxy(new ContainerKeyReader()).load(List.of("a", "b")))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("container")
      .hasMessageContaining("List");
  }

  static class NoArgReader {

    @ZetaCached(key = "'users:all'")
    public String load() {
      return "v";
    }
  }

  @Test
  void nullArgumentsArrayIsNormalizedToEmpty() throws Throwable {
    NoArgReader target = new NoArgReader();
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(NoArgReader.class.getMethod("load"));
    when(invocation.getThis()).thenReturn(target);
    when(invocation.getArguments()).thenReturn(null);
    when(invocation.proceed()).thenReturn("v");

    miss();
    assertThat(harness.interceptor().invoke(invocation)).isEqualTo("v");
  }

  static class BrokenKeyService {

    @ZetaCached(key = "'users:' + ('unclosed)")
    public String load(String id) {
      return id;
    }
  }

  static class MisspelledUnlessService {

    @ZetaCached(key = "'users:' + (#p0)", unless = "#reslt != null")
    public String load(String id) {
      return id;
    }
  }

  static class ConflictService {

    @ZetaCached(key = "'users:' + (#p0)")
    @ZetaPut(key = "'users:' + (#p0)")
    public String load(String id) {
      return id;
    }
  }

  static class VoidReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public void load(String id) {}
  }

  static class BoxedVoidReader {

    @ZetaCached(key = "'users:' + (#p0)")
    public Void load(String id) {
      return null;
    }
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

  static class PaddedOutOfRangeKeyReader {

    @ZetaCached(key = "'users:' + (  #p1  )")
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

  static class ResultKeyReader {

    @ZetaCached(key = "'users:' + (#result.id)")
    public String load(String id) {
      return id;
    }
  }

  static Stream<Arguments> startupRejections() {
    return Stream.of(
      Arguments.of(new BrokenKeyService(), new String[] { "cannot be parsed" }),
      Arguments.of(new MisspelledUnlessService(), new String[] { "unknown variable '#reslt'" }),
      Arguments.of(new ConflictService(), new String[] { "mutually exclusive" }),
      Arguments.of(new VoidReader(), new String[] { "returns void" }),
      Arguments.of(new BoxedVoidReader(), new String[] { "Void" }),
      Arguments.of(new OutOfRangeKeyReader(), new String[] { "addresses parameter 1" }),
      Arguments.of(new OutOfRangeAliasNameReader(), new String[] { "addresses parameter 1" }),
      Arguments.of(new ZeroArgumentNamedKeyReader(), new String[] { "unknown variable '#foo'" }),
      Arguments.of(new PaddedOutOfRangeKeyReader(), new String[] { "cache key", "addresses parameter 1" }),
      Arguments.of(new PaddedOutOfRangeUnlessReader(), new String[] { "unless", "addresses parameter 1" }),
      Arguments.of(new ResultKeyReader(), new String[] { "#result", "does not bind a method result" })
    );
  }

  @ParameterizedTest
  @MethodSource("startupRejections")
  void invalidReadDeclarationFailsStartup(Object target, String[] fragments) {
    assertRejected(() -> proxy(target), fragments);
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());
  }
}
