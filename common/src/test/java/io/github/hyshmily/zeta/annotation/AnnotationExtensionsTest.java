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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.core.annotation.AliasFor;

@ZetaUnitTest
class AnnotationExtensionsTest {

  private Zeta zeta;
  private HotKeyCache cache;
  private PlanResolver resolver;
  private AnnotationHarness harness;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    cache = mock(HotKeyCache.class);
    resolver = new PlanResolver(null);
    harness = AnnotationHarness.create(zeta, cache, resolver);
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      CacheLoader<Object> loader = invocation.getArgument(1);
      return loader.load(invocation.getArgument(0));
    });
  }

  private <T> T proxy(T target) {
    return harness.proxy(target);
  }

  private static Throwable rootCause(Throwable error) {
    Throwable cause = error;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  record Saved(String id, String status) {}

  static class ConditionalRead {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)", condition = "#p0 != null")
    public String load(String id) {
      calls.incrementAndGet();
      return id == null ? null : "v-" + id;
    }
  }

  @Test
  void falseReadConditionBypassesBeforeKeyResolution() {
    ConditionalRead target = new ConditionalRead();
    ConditionalRead service = proxy(target);

    assertThat(service.load(null)).isNull();
    assertThat(target.calls).hasValue(1);
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());

    assertThat(service.load("42")).isEqualTo("v-42");
    verify(cache).get(eq("users:42"), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  static class ConditionalWrite {

    @ZetaPut(key = "'users:' + (#p0)", condition = "#p0 != null")
    public String save(String id) {
      return id == null ? null : "s-" + id;
    }
  }

  @Test
  void falseWriteConditionSkipsTheWrite() {
    ConditionalWrite service = proxy(new ConditionalWrite());

    assertThat(service.save(null)).isNull();
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));

    assertThat(service.save("42")).isEqualTo("s-42");
    verify(zeta).put(eq("users:42"), eq("s-42"), any(PutPolicy.class));
  }

  static class BrokenConditionReader {

    @ZetaCached(key = "'users:' + (#p0)", condition = "#p0.charAt(99) == 'x'")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  void brokenConditionIsThrown() {
    assertThatThrownBy(() -> proxy(new BrokenConditionReader()).load("42")).isInstanceOf(RuntimeException.class);
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  static class ConstantConditionReader {

    @ZetaCached(key = "'users:' + (#p0)", condition = "true")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  void constantConditionUsesTheCache() {
    assertThat(proxy(new ConstantConditionReader()).load("42")).isEqualTo("v-42");
    verify(cache).get(eq("users:42"), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  static class ResultConditionInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result.id)", condition = "#result.status == 'ACTIVE'")
    public Saved rename() {
      return new Saved("u1", "ACTIVE");
    }
  }

  static class InactiveResultConditionInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result.id)", condition = "#result.status == 'ACTIVE'")
    public Saved rename() {
      return new Saved("u1", "DELETED");
    }
  }

  @Test
  void afterBodyConditionSeesTheResult() {
    proxy(new ResultConditionInvalidator()).rename();
    verify(zeta).invalidate(eq("users:u1"), any(InvalidatePolicy.class));

    proxy(new InactiveResultConditionInvalidator()).rename();
    verify(zeta, times(1)).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class OptionalReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public Optional<String> load(String id) {
      calls.incrementAndGet();
      return Optional.of("v-" + id);
    }
  }

  static class EmptyOptionalReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public Optional<String> load(String id) {
      calls.incrementAndGet();
      return Optional.empty();
    }
  }

  @Test
  void optionalReadUnwrapsStoresAndRewraps() {
    AtomicReference<Object> stored = new AtomicReference<>();
    AtomicReference<Boolean> cacheable = new AtomicReference<>();
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      CacheLoader<Object> loader = invocation.getArgument(1);
      Object value = loader.load(invocation.getArgument(0));
      stored.set(value);
      cacheable.set(loader.isCacheable(invocation.getArgument(0), value));
      return value;
    });

    OptionalReader presentTarget = new OptionalReader();
    assertThat(proxy(presentTarget).load("42")).contains("v-42");
    assertThat(presentTarget.calls).hasValue(1);
    assertThat(stored.get()).isEqualTo("v-42");
    assertThat(cacheable.get()).isTrue();

    EmptyOptionalReader emptyTarget = new EmptyOptionalReader();
    EmptyOptionalReader emptyService = proxy(emptyTarget);
    assertThat(emptyService.load("42")).isEmpty();
    assertThat(emptyService.load("42")).isEmpty();
    assertThat(emptyTarget.calls).hasValue(2);
    assertThat(cacheable.get()).isFalse();

    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenReturn("cached-42");
    assertThat(proxy(new OptionalReader()).load("42")).contains("cached-42");
  }

  static class OptionalWriter {

    @ZetaPut(key = "'users:' + (#p0)")
    public Optional<String> save(String id) {
      return Optional.of("saved-" + id);
    }
  }

  static class EmptyOptionalWriter {

    @ZetaPut(key = "'users:' + (#p0)")
    public Optional<String> save(String id) {
      return Optional.empty();
    }
  }

  @Test
  void optionalWriteStoresDomainValue() {
    assertThat(proxy(new OptionalWriter()).save("42")).contains("saved-42");
    verify(zeta).put(eq("users:42"), eq("saved-42"), any(PutPolicy.class));

    assertThat(proxy(new EmptyOptionalWriter()).save("42")).isEmpty();
    verify(zeta, times(1)).put(anyString(), any(), any(PutPolicy.class));
  }

  static class RepeatableInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)")
    @ZetaInvalidate(key = "'emails:' + (#p0)")
    public String update(String id) {
      return id;
    }
  }

  @Test
  void repeatedInvalidationsRemoveEveryKey() {
    proxy(new RepeatableInvalidator()).update("42");
    verify(zeta).invalidate(eq("users:42"), any(InvalidatePolicy.class));
    verify(zeta).invalidate(eq("emails:42"), any(InvalidatePolicy.class));
  }

  static class DeferredInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)")
    public String rename(String id) {
      return id;
    }
  }

  @Test
  void deferredInvalidationFailureDoesNotFailTheCaller() {
    doThrow(new IllegalStateException("invalidate failed"))
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));

    assertThat(proxy(new DeferredInvalidator()).rename("42")).isEqualTo("42");
    verify(zeta).invalidate(eq("users:42"), any(InvalidatePolicy.class));
  }

  static class MixedStateInvalidator {

    final AtomicInteger body = new AtomicInteger();

    @ZetaInvalidate(key = "'before:' + (#p0)", beforeInvocation = true)
    @ZetaInvalidate(key = "'pre:' + (#p0)")
    @ZetaInvalidate(key = "'result:' + (#result.id)", condition = "#result.status == 'ACTIVE'")
    @ZetaInvalidate(key = "'skipped:' + (#p0)", condition = "#p0 == null")
    public Saved rename(String id) {
      body.incrementAndGet();
      return new Saved("u1", "ACTIVE");
    }
  }

  @Test
  void repeatedInvalidationsKeepIndependentPhaseStates() {
    MixedStateInvalidator target = new MixedStateInvalidator();
    List<String> events = new ArrayList<>();
    doAnswer(invocation -> events.add(invocation.getArgument(0)))
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));

    assertThat(proxy(target).rename("42").status()).isEqualTo("ACTIVE");
    assertThat(target.body).hasValue(1);
    assertThat(events).containsExactly("before:42", "pre:42", "result:u1");
    verify(zeta, never()).invalidate(eq("skipped:42"), any(InvalidatePolicy.class));
  }

  static class PartiallyResolvableInvalidator {

    final AtomicInteger body = new AtomicInteger();

    @ZetaInvalidate(key = "'early:' + (#p0)", beforeInvocation = true)
    @ZetaInvalidate(key = "#p1")
    public void rename(String id, String unused) {
      body.incrementAndGet();
    }
  }

  @Test
  void batchValidationPrecedesEveryImmediateRemoval() {
    PartiallyResolvableInvalidator target = new PartiallyResolvableInvalidator();
    assertThatThrownBy(() -> proxy(target).rename("42", null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    assertThat(target.body).hasValue(0);
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class PhaseTrackingInvalidator {

    private boolean committed;

    @ZetaInvalidate(key = "'users:' + (#p0)", condition = "#root.target.committed")
    public String rename(String id) {
      committed = true;
      return id;
    }

    public boolean isCommitted() {
      return committed;
    }
  }

  @Test
  void presentConditionIsEvaluatedAfterTheBody() {
    proxy(new PhaseTrackingInvalidator()).rename("42");
    verify(zeta).invalidate(eq("users:42"), any(InvalidatePolicy.class));
  }

  static class NullPostKeyInvalidator {

    @ZetaInvalidate(key = "#p0", condition = "#result != null")
    public Saved rename(String id) {
      return new Saved("u1", "ACTIVE");
    }
  }

  @Test
  void nullResultIndependentKeyStillThrowsWhenGatedByAfterBodyCondition() {
    assertThatThrownBy(() -> proxy(new NullPostKeyInvalidator()).rename(null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class ParentInvalidator {

    @ZetaInvalidate(key = "'parent:' + (#p0)")
    public String update(String id) {
      return id;
    }
  }

  static class ChildInvalidator extends ParentInvalidator {

    @Override
    @ZetaInvalidate(key = "'child:' + (#p0)")
    public String update(String id) {
      return id;
    }
  }

  @Test
  void childInvalidationSetOverridesParent() {
    proxy(new ChildInvalidator()).update("42");
    verify(zeta).invalidate(eq("child:42"), any(InvalidatePolicy.class));
    verify(zeta, never()).invalidate(eq("parent:42"), any(InvalidatePolicy.class));
  }

  static class BatchInvalidator {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaInvalidate(keys = "#p0")
    public void delete(long[] ids) {
      calls.incrementAndGet();
    }
  }

  @Test
  void keysExpandsPrimitiveArrayAndRejectsNullBeforeBody() {
    BatchInvalidator target = new BatchInvalidator();
    BatchInvalidator service = proxy(target);

    service.delete(new long[] { 1L, 2L, 2L });
    verify(zeta).invalidateAll(eq(List.of("1", "2")), any(InvalidatePolicy.class));

    service.delete(new long[0]);
    verify(zeta, times(1)).invalidateAll(anyList(), any(InvalidatePolicy.class));

    assertThatThrownBy(() -> service.delete(null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    assertThat(target.calls).hasValue(2);
  }

  static class ConstantBatchInvalidator {

    @ZetaInvalidate(keys = "{'users:a','users:b'}")
    public void delete() {}
  }

  @Test
  void constantKeysExpandsWithoutAContext() {
    proxy(new ConstantBatchInvalidator()).delete();
    verify(zeta).invalidateAll(eq(List.of("users:a", "users:b")), any(InvalidatePolicy.class));
  }

  static class PrefixSweep {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaInvalidate(clearPrefix = "'dict:'")
    public void reload() {
      calls.incrementAndGet();
    }
  }

  @Test
  void prefixDeclarationClearsTheFamily() {
    PrefixSweep target = new PrefixSweep();
    proxy(target).reload();
    assertThat(target.calls).hasValue(1);
    verify(zeta).invalidatePrefix(eq("dict:"), any(InvalidatePolicy.class));
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  @Target(ElementType.METHOD)
  @Retention(RetentionPolicy.RUNTIME)
  @ZetaCached(key = "'users:' + #id", hardTtl = "60000")
  @interface UserCache {
    @AliasFor(annotation = ZetaCached.class, attribute = "key")
    String key() default "'users:' + #id";
  }

  @Target(ElementType.METHOD)
  @Retention(RetentionPolicy.RUNTIME)
  @ZetaCached(key = "'users:' + #id")
  @interface KeylessCache {
    @AliasFor(annotation = ZetaCached.class, attribute = "key")
    String key() default "";
  }

  static class ComposedConfigService {

    @UserCache
    public String load(String id) {
      return "v-" + id;
    }

    @UserCache(key = "'users:fixed'")
    public String loadFixed(String id) {
      return "v-" + id;
    }
  }

  @Test
  void composedAnnotationCarriesKeyTtlAndAliasOverride() {
    ArgumentCaptor<TtlDeclaration> ttl = ArgumentCaptor.forClass(TtlDeclaration.class);
    ComposedConfigService service = proxy(new ComposedConfigService());

    service.load("42");
    verify(cache).get(eq("users:42"), any(CacheLoader.class), any(GetPolicy.class), ttl.capture());
    assertThat(ttl.getValue().hardTtlMs()).isEqualTo(60_000L);

    service.loadFixed("42");
    verify(cache).get(eq("users:fixed"), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  static class MethodOverrideService {

    @ZetaCached(key = "'method-cache:' + #p0", hardTtl = "0")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  void explicitZeroTtlDefersToTheDefault() {
    ArgumentCaptor<TtlDeclaration> ttl = ArgumentCaptor.forClass(TtlDeclaration.class);
    proxy(new MethodOverrideService()).load("42");

    verify(cache).get(eq("method-cache:42"), any(CacheLoader.class), any(GetPolicy.class), ttl.capture());
    assertThat(ttl.getValue()).isNull();
  }

  interface ConfigParentView {
    @ZetaCached(key = "'view-cache:' + (#p0)")
    default String load(String id) {
      return "v-" + id;
    }
  }

  interface ConfigChildView extends ConfigParentView {}

  static class ConfigViewService implements ConfigChildView {}

  @Test
  void childInterfaceTableResolvesInheritedDefaultMethod() throws NoSuchMethodException {
    ConfigChildView service = (ConfigChildView) proxy(new ConfigViewService());
    assertThat(service.load("42")).isEqualTo("v-42");
    verify(cache).get(eq("view-cache:42"), any(CacheLoader.class), any(GetPolicy.class), any());

    Method method = ConfigParentView.class.getMethod("load", String.class);
    assertThat(resolver.matches(method, ConfigChildView.class)).isTrue();
  }

  static class ErasableKeysInvalidator {

    @ZetaInvalidate(keys = "#keys")
    public void delete(Object keys) {}
  }

  @Test
  void keysAcceptsErasableKeyTypes() {
    assertThat(catchThrowable(() -> proxy(new ErasableKeysInvalidator()))).isNull();
  }

  static class PreBodyResultConditionInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)", condition = "#result != null", beforeInvocation = true)
    public String rename(String id) {
      return id;
    }
  }

  static class KeylessCacheService {

    @KeylessCache
    public String load(String id) {
      return "v-" + id;
    }
  }

  static class BlankConstantKeyService {

    @ZetaCached(key = "'   '")
    public String load(String id) {
      return id;
    }
  }

  static class KeysAndPrefixInvalidator {

    @ZetaInvalidate(keys = "#ids", clearPrefix = "'users:'")
    public void delete(List<String> ids) {}
  }

  static class CachedAndPutService {

    @ZetaCached(key = "'users:' + #p0")
    @ZetaPut(key = "'users:' + #p0")
    public String load(String id) {
      return id;
    }
  }

  static class BlankPrefixInvalidator {

    @ZetaInvalidate(clearPrefix = "'   '")
    public void clear() {}
  }

  static Stream<Arguments> rejectedTargets() {
    return Stream.of(
      Arguments.of(new PreBodyResultConditionInvalidator(), new String[] { "cannot use #result" }),
      Arguments.of(new KeylessCacheService(), new String[] { "neither key nor pattern" }),
      Arguments.of(new BlankConstantKeyService(), new String[] { "blank string" }),
      Arguments.of(new KeysAndPrefixInvalidator(), new String[] { "mutually exclusive" }),
      Arguments.of(new CachedAndPutService(), new String[] { "mutually exclusive" }),
      Arguments.of(new BlankPrefixInvalidator(), new String[] { "cache prefix", "blank" })
    );
  }

  @ParameterizedTest
  @MethodSource("rejectedTargets")
  void invalidAnnotationDeclarationFailsStartup(Object target, String[] fragments) {
    Throwable thrown = catchThrowable(() -> proxy(target));
    assertThat(thrown).isNotNull();
    assertThat(rootCause(thrown)).isInstanceOf(IllegalStateException.class);
    for (String fragment : fragments) {
      assertThat(rootCause(thrown).getMessage()).contains(fragment);
    }
  }

  static class BrokenThenGoodInvalidator {

    @ZetaInvalidate(key = "'broken:' + (#result.id)")
    @ZetaInvalidate(key = "'good:' + ('k')")
    public String delete() {
      return null;
    }
  }

  @Test
  void postBodyInvalidationFailureDoesNotSuppressSiblings() {
    assertThat(catchThrowable(proxy(new BrokenThenGoodInvalidator())::delete)).isNotNull();
    verify(zeta).invalidate(eq("good:k"), any(InvalidatePolicy.class));
  }

  static class PutFailureService {

    @ZetaPut(key = "'users:' + (#p0)")
    public String save(String id) {
      return "saved-" + id;
    }
  }

  @Test
  void putFailureDoesNotFailTheCaller() {
    doThrow(new IllegalStateException("cache down")).when(zeta).put(anyString(), any(), any(PutPolicy.class));
    assertThat(proxy(new PutFailureService()).save("42")).isEqualTo("saved-42");
  }

  static class PutStoreFailureWithPostInvalidateService {

    @ZetaPut(key = "'users:' + (#p0)")
    @ZetaInvalidate(key = "'index:' + (#p0)")
    public String save(String id) {
      return "saved-" + id;
    }
  }

  @Test
  void storeFailureStillRunsPostBodyInvalidationsWithoutFailingTheCaller() {
    doThrow(new IllegalStateException("put failed")).when(zeta).put(anyString(), any(), any(PutPolicy.class));

    assertThat(proxy(new PutStoreFailureWithPostInvalidateService()).save("42")).isEqualTo("saved-42");
    verify(zeta).invalidate(eq("index:42"), any(InvalidatePolicy.class));
  }

  static class BeforeInvalidateFailureService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaInvalidate(key = "'users:' + (#p0)", beforeInvocation = true)
    public String rename(String id) {
      calls.incrementAndGet();
      return "renamed-" + id;
    }
  }

  @Test
  void preInvocationFailureStopsTheBody() {
    doThrow(new IllegalStateException("cache down")).when(zeta).invalidate(anyString(), any(InvalidatePolicy.class));
    BeforeInvalidateFailureService target = new BeforeInvalidateFailureService();

    assertThatThrownBy(() -> proxy(target).rename("42"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("cache down");
    assertThat(target.calls).hasValue(0);
  }

  static class PutWithInvalidateGateService {

    @ZetaPut(key = "'users:' + #p0", condition = "#p0 != null", unless = "'draft'.equals(#result)")
    @ZetaInvalidate(key = "'list:' + #p0")
    public String save(String id, String value) {
      return value;
    }
  }

  @Test
  void putConditionGatesOnlyItsStoreWhileUnlessAndNullResultStillInvalidate() {
    PutWithInvalidateGateService service = proxy(new PutWithInvalidateGateService());

    assertThatThrownBy(() -> service.save(null, "ok"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));

    assertThat(service.save("1", "draft")).isEqualTo("draft");
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
    verify(zeta).invalidate(eq("list:1"), any(InvalidatePolicy.class));

    assertThat(service.save("2", null)).isNull();
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
    verify(zeta).invalidate(eq("list:2"), any(InvalidatePolicy.class));

    assertThat(service.save("3", "live")).isEqualTo("live");
    verify(zeta).put(eq("users:3"), eq("live"), any(PutPolicy.class));
    verify(zeta).invalidate(eq("list:3"), any(InvalidatePolicy.class));
  }
}
