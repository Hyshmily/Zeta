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

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.PutPolicy;
import io.github.hyshmily.zeta.exception.ZetaModeException;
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.core.annotation.AliasFor;

@DisplayName("annotation extensions")
class AnnotationExtensionsTest {

  private Zeta zeta;
  private HotKeyCache cache;
  private PlanResolver resolver;
  private ZetaCacheInterceptor interceptor;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    cache = mock(HotKeyCache.class);
    resolver = new PlanResolver(null);
    interceptor = new ZetaCacheInterceptor(zeta, cache, resolver);
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      CacheLoader<String, Object> loader = invocation.getArgument(1);
      return loader.load(invocation.getArgument(0));
    });
  }

  /** The flat key an attribute such as {@code "'users:' + #id"} produces. */
  private static String key(String family, Object value) {
    return family + ":" + value;
  }

  @SuppressWarnings("unchecked")
  private <T> T proxy(T target) {
    return proxy(target, interceptor);
  }

  @SuppressWarnings("unchecked")
  private <T> T proxy(T target, ZetaCacheInterceptor advice) {
    ProxyFactory factory = new ProxyFactory(target);
    ZetaCacheAdvisor advisor = new ZetaCacheAdvisor(resolver);
    advisor.setAdvice(advice);
    factory.addAdvisor(advisor);
    return (T) factory.getProxy();
  }

  // ---------------------------------------------------------------------
  // condition
  // ---------------------------------------------------------------------

  static class ConditionalRead {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)", condition = "#p0 != null")
    public String load(String id) {
      calls.incrementAndGet();
      return id == null ? null : "v-" + id;
    }
  }

  @Test
  @DisplayName("a false read condition bypasses the cache before the null key is resolved")
  void falseReadConditionBypassesBeforeKeyResolution() {
    ConditionalRead target = new ConditionalRead();
    ConditionalRead service = proxy(target);

    assertThat(service.load(null)).isNull();
    assertThat(target.calls).hasValue(1);
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());

    assertThat(service.load("42")).isEqualTo("v-42");
    verify(cache).get(eq(key("users", "42")), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  static class ConditionalWrite {

    @ZetaPut(key = "'users:' + (#p0)", condition = "#p0 != null")
    public String save(String id) {
      return id == null ? null : "s-" + id;
    }
  }

  @Test
  @DisplayName("a false write condition runs the body without resolving the key or writing")
  void falseWriteConditionSkipsTheWrite() {
    ConditionalWrite service = proxy(new ConditionalWrite());

    assertThat(service.save(null)).isNull();
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));

    assertThat(service.save("42")).isEqualTo("s-42");
    verify(zeta).put(eq(key("users", "42")), eq("s-42"), any(PutPolicy.class));
  }

  static class BrokenConditionReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)", condition = "#p0.charAt(99) == 'x'")
    public String load(String id) {
      calls.incrementAndGet();
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a condition evaluation failure is thrown to the caller")
  void brokenConditionIsThrown() {
    BrokenConditionReader service = proxy(new BrokenConditionReader());

    assertThatThrownBy(() -> service.load("42")).isInstanceOf(RuntimeException.class);
    verify(cache, never()).get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  static class ConstantConditionReader {

    @ZetaCached(key = "'users:' + (#p0)", condition = "true")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a constant condition is evaluated without an invocation context")
  void constantConditionUsesTheCache() {
    assertThat(proxy(new ConstantConditionReader()).load("42")).isEqualTo("v-42");

    verify(cache).get(eq(key("users", "42")), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  record Saved(String id, String status) {}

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
  @DisplayName("an after-the-body invalidation condition sees the unwrapped result")
  void afterBodyConditionSeesTheResult() {
    proxy(new ResultConditionInvalidator()).rename();
    verify(zeta).invalidate(eq(key("users", "u1")), any(InvalidatePolicy.class));

    proxy(new InactiveResultConditionInvalidator()).rename();
    verify(zeta, times(1)).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class PreBodyResultConditionInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)", condition = "#result != null", beforeInvocation = true)
    public String rename(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a pre-invocation condition cannot read #result")
  void preBodyConditionRejectsResult() {
    Throwable thrown = catchThrowable(() -> proxy(new PreBodyResultConditionInvalidator()));

    assertThat(thrown).isNotNull();
    assertThat(rootCause(thrown)).isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot use #result");
  }

  private static Throwable rootCause(Throwable error) {
    Throwable cause = error;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  // ---------------------------------------------------------------------
  // Optional
  // ---------------------------------------------------------------------

  static class OptionalReader {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + (#p0)")
    public Optional<String> load(String id) {
      calls.incrementAndGet();
      return Optional.of("v-" + id);
    }
  }

  @Test
  @DisplayName("an Optional read stores the domain value and rewraps it for the caller")
  void optionalReadStoresDomainValue() {
    OptionalReader target = new OptionalReader();
    OptionalReader service = proxy(target);
    AtomicReference<Object> stored = new AtomicReference<>();
    AtomicReference<Boolean> cacheable = new AtomicReference<>();
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      CacheLoader<String, Object> loader = invocation.getArgument(1);
      Object value = loader.load(invocation.getArgument(0));
      stored.set(value);
      cacheable.set(loader.isCacheable(invocation.getArgument(0), value));
      return value;
    });

    assertThat(service.load("42")).contains("v-42");
    assertThat(target.calls).hasValue(1);
    assertThat(stored.get()).isEqualTo("v-42");
    assertThat(cacheable.get()).isTrue();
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
  @DisplayName("an empty Optional is a null result and is never stored")
  void emptyOptionalIsNotStored() {
    EmptyOptionalReader target = new EmptyOptionalReader();
    EmptyOptionalReader service = proxy(target);
    AtomicReference<Boolean> cacheable = new AtomicReference<>();
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      CacheLoader<String, Object> loader = invocation.getArgument(1);
      Object value = loader.load(invocation.getArgument(0));
      cacheable.set(loader.isCacheable(invocation.getArgument(0), value));
      return value;
    });

    assertThat(service.load("42")).isEmpty();
    assertThat(service.load("42")).isEmpty();
    assertThat(target.calls).hasValue(2);
    assertThat(cacheable.get()).isFalse();
  }

  @Test
  @DisplayName("an Optional hit is rewrapped without a second Optional layer")
  void optionalHitIsRewrapped() {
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
  @DisplayName("an Optional write stores the domain value and returns the original wrapper")
  void optionalWriteStoresDomainValue() {
    assertThat(proxy(new OptionalWriter()).save("42")).contains("saved-42");
    verify(zeta).put(eq(key("users", "42")), eq("saved-42"), any(PutPolicy.class));

    assertThat(proxy(new EmptyOptionalWriter()).save("42")).isEmpty();
    verify(zeta, times(1)).put(anyString(), any(), any(PutPolicy.class));
  }

  // ---------------------------------------------------------------------
  // repeatable invalidations / eachKey / prefix
  // ---------------------------------------------------------------------

  static class RepeatableInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)")
    @ZetaInvalidate(key = "'emails:' + (#p0)")
    public String update(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("repeated invalidations remove every declared key")
  void repeatedInvalidationsRemoveEveryKey() {
    proxy(new RepeatableInvalidator()).update("42");

    verify(zeta).invalidate(eq(key("users", "42")), any(InvalidatePolicy.class));
    verify(zeta).invalidate(eq(key("emails", "42")), any(InvalidatePolicy.class));
  }

  static class DeferredInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)")
    public String rename(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a mode rejection from a deferred invalidation propagates to the caller")
  void deferredInvalidationModeRejectionPropagates() {
    doThrow(new ZetaModeException("invalidate", "Worker-only mode", "App-mode cache"))
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));
    DeferredInvalidator service = proxy(new DeferredInvalidator());

    assertThatThrownBy(() -> service.rename("42")).isInstanceOf(ZetaModeException.class);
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
  @DisplayName("repeated invalidations keep each phase state independent")
  void repeatedInvalidationsKeepIndependentPhaseStates() {
    MixedStateInvalidator target = new MixedStateInvalidator();
    List<String> events = new ArrayList<>();
    doAnswer(invocation -> {
      events.add(invocation.getArgument(0));
      return null;
    })
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));

    assertThat(proxy(target).rename("42").status()).isEqualTo("ACTIVE");
    assertThat(target.body).hasValue(1);
    assertThat(events)
      .as("the pre-invocation removal runs first, then the body, then the deferred removals")
      .containsExactly("before:42", "pre:42", "result:u1");
    verify(zeta).invalidate(eq(key("before", "42")), any(InvalidatePolicy.class));
    verify(zeta).invalidate(eq(key("pre", "42")), any(InvalidatePolicy.class));
    verify(zeta).invalidate(eq(key("result", "u1")), any(InvalidatePolicy.class));
    verify(zeta, never()).invalidate(eq(key("skipped", "42")), any(InvalidatePolicy.class));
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
  @DisplayName("a failing deferred target stops every pre-invocation removal from running")
  void batchValidationPrecedesEveryImmediateRemoval() {
    PartiallyResolvableInvalidator target = new PartiallyResolvableInvalidator();
    PartiallyResolvableInvalidator service = proxy(target);

    assertThatThrownBy(() -> service.rename("42", null))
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
  @DisplayName("a present condition is evaluated after the body, even when it does not read #result")
  void presentConditionIsEvaluatedAfterTheBody() {
    proxy(new PhaseTrackingInvalidator()).rename("42");

    verify(zeta).invalidate(eq(key("users", "42")), any(InvalidatePolicy.class));
  }

  static class NullPostKeyInvalidator {

    /** A bare parameter key keeps a null argument a null key instead of the text "null". */
    @ZetaInvalidate(key = "#p0", condition = "#result != null")
    public Saved rename(String id) {
      return new Saved("u1", "ACTIVE");
    }
  }

  @Test
  @DisplayName("a key resolved after the body treats a null as a no-op, even without #result")
  void nullKeyAfterTheBodyIsANoOp() {
    assertThat(proxy(new NullPostKeyInvalidator()).rename(null).status()).isEqualTo("ACTIVE");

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
  @DisplayName("a child invalidation set overrides the parent set instead of merging")
  void childInvalidationSetOverridesParent() {
    proxy(new ChildInvalidator()).update("42");

    verify(zeta).invalidate(eq(key("child", "42")), any(InvalidatePolicy.class));
    verify(zeta, never()).invalidate(eq(key("parent", "42")), any(InvalidatePolicy.class));
  }

  static class BatchInvalidator {

    final AtomicInteger calls = new AtomicInteger();

    /** {@code keys} element values are keys as they are: an id list is not a family. */
    @ZetaInvalidate(keys = "#p0")
    public void delete(long[] ids) {
      calls.incrementAndGet();
    }
  }

  @Test
  @DisplayName("keys expands a primitive array once per distinct element and skips an empty batch")
  void keysExpandsPrimitiveArray() {
    BatchInvalidator target = new BatchInvalidator();
    BatchInvalidator service = proxy(target);

    service.delete(new long[] { 1L, 2L, 2L });
    verify(zeta).invalidateAll(eq(List.of("1", "2")), any(InvalidatePolicy.class));

    service.delete(new long[0]);
    verify(zeta, times(1)).invalidateAll(anyList(), any(InvalidatePolicy.class));
    assertThat(target.calls).hasValue(2);
  }

  @Test
  @DisplayName("a null keys collection fails before the body")
  void nullKeysCollectionFailsBeforeBody() {
    BatchInvalidator target = new BatchInvalidator();
    BatchInvalidator service = proxy(target);

    assertThatThrownBy(() -> service.delete(null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    assertThat(target.calls).hasValue(0);
    verify(zeta, never()).invalidateAll(anyList(), any(InvalidatePolicy.class));
  }

  static class ConstantBatchInvalidator {

    @ZetaInvalidate(keys = "{'users:a','users:b'}")
    public void delete() {}
  }

  @Test
  @DisplayName("a constant keys expression expands without an invocation context")
  void constantKeysExpandsWithoutAContext() {
    proxy(new ConstantBatchInvalidator()).delete();

    verify(zeta).invalidateAll(eq(List.of(key("users", "a"), key("users", "b"))), any(InvalidatePolicy.class));
  }

  static class PrefixSweep {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaInvalidate(prefix = "'dict:'")
    public void reload() {
      calls.incrementAndGet();
    }
  }

  @Test
  @DisplayName("a prefix declaration sweeps the family through clearPrefix instead of removing one key")
  void prefixDeclarationClearsTheFamily() {
    PrefixSweep target = new PrefixSweep();
    proxy(target).reload();

    assertThat(target.calls).hasValue(1);
    verify(zeta).clearPrefix(eq("dict:"), any(InvalidatePolicy.class));
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  // ---------------------------------------------------------------------
  // composed annotation
  // ---------------------------------------------------------------------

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
    /** Blanking the meta-annotation's key leaves the plan with no expression at all. */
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

  static class KeylessCacheService {

    @KeylessCache
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a composed annotation is discovered and carries the key and static TTL")
  void composedAnnotationCarriesKeyAndTtl() {
    ArgumentCaptor<GetPolicy> options = ArgumentCaptor.forClass(GetPolicy.class);
    ArgumentCaptor<TtlDeclaration> ttl = ArgumentCaptor.forClass(TtlDeclaration.class);
    proxy(new ComposedConfigService()).load("42");

    verify(cache).get(eq(key("users", "42")), any(CacheLoader.class), options.capture(), ttl.capture());
    assertThat(ttl.getValue().hardTtlMs()).isEqualTo(60_000L);
  }

  @Test
  @DisplayName("an @AliasFor key on a composed annotation overrides the meta-annotation's key")
  void composedAliasOverridesTheKey() {
    proxy(new ComposedConfigService()).loadFixed("42");

    verify(cache).get(eq("users:fixed"), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  @Test
  @DisplayName("a composed annotation that blanks the key fails startup with \"no key expression\"")
  void composedBlankKeyFailsStartup() {
    Throwable thrown = catchThrowable(() -> proxy(new KeylessCacheService()));

    assertThat(thrown).isNotNull();
    assertThat(rootCause(thrown)).isInstanceOf(IllegalStateException.class).hasMessageContaining("no key expression");
  }

  static class MethodOverrideService {

    @ZetaCached(key = "'method-cache:' + #p0", hardTtl = "0")
    public String load(String id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a \"0\" TTL declares no lifetime and defers to the pattern/global default")
  void explicitZeroTtlDefersToTheDefault() {
    ArgumentCaptor<TtlDeclaration> ttl = ArgumentCaptor.forClass(TtlDeclaration.class);
    proxy(new MethodOverrideService()).load("42");

    verify(cache).get(eq(key("method-cache", "42")), any(CacheLoader.class), any(GetPolicy.class), ttl.capture());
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
  @DisplayName("a child interface's own plan table resolves an inherited default method")
  void childInterfaceTableResolvesInheritedDefaultMethod() {
    ConfigChildView service = (ConfigChildView) proxy(new ConfigViewService());

    assertThat(service.load("42")).isEqualTo("v-42");
    verify(cache).get(eq(key("view-cache", "42")), any(CacheLoader.class), any(GetPolicy.class), any());
  }

  @Test
  @DisplayName("a child interface's own plan table resolves an inherited method")
  void childInterfaceTableUsesItsOwnView() throws NoSuchMethodException {
    Method method = ConfigParentView.class.getMethod("load", String.class);

    assertThat(resolver.matches(method, ConfigChildView.class)).isTrue();
  }

  static class BlankConstantKeyService {

    @ZetaCached(key = "'   '")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a constant key that folds to blank fails startup instead of every call")
  void blankConstantKeyFailsStartup() {
    Throwable thrown = catchThrowable(() -> proxy(new BlankConstantKeyService()));

    assertThat(thrown).isNotNull();
    assertThat(rootCause(thrown)).isInstanceOf(IllegalStateException.class).hasMessageContaining("blank string");
  }

  static class KeysAndPrefixInvalidator {

    @ZetaInvalidate(keys = "#ids", prefix = "'users:'")
    public void delete(List<String> ids) {}
  }

  static class ErasableKeysInvalidator {

    @ZetaInvalidate(keys = "#keys")
    public void delete(Object keys) {}
  }

  @Test
  @DisplayName("keys accepts Object and generic keys whose runtime type can be a collection")
  void keysAcceptsErasableKeyTypes() {
    assertThat(catchThrowable(() -> proxy(new ErasableKeysInvalidator()))).isNull();
  }

  @Test
  @DisplayName("keys and prefix on the same @ZetaInvalidate fail startup")
  void keysAndPrefixTogetherFailStartup() {
    Throwable thrown = catchThrowable(() -> proxy(new KeysAndPrefixInvalidator()));
    assertThat(thrown).isNotNull();
    assertThat(rootCause(thrown)).isInstanceOf(IllegalStateException.class).hasMessageContaining("mutually exclusive");
  }

  static class BrokenThenGoodInvalidator {

    @ZetaInvalidate(key = "'broken:' + (#result.id)")
    @ZetaInvalidate(key = "'good:' + ('k')")
    public String delete() {
      return null;
    }
  }

  @Test
  @DisplayName("one post-body invalidation failure does not suppress the remaining removals")
  void postBodyInvalidationFailureDoesNotSuppressSiblings() {
    BrokenThenGoodInvalidator service = proxy(new BrokenThenGoodInvalidator());

    Throwable thrown = catchThrowable(service::delete);

    assertThat(thrown).isNotNull();
    verify(zeta).invalidate(eq(key("good", "k")), any(InvalidatePolicy.class));
  }

  static class CachedAndPutService {

    @ZetaCached(key = "'users:' + #p0")
    @ZetaPut(key = "'users:' + #p0")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("a read and a write verb on one method are still rejected")
  void readAndWriteVerbsAreMutuallyExclusive() {
    Throwable thrown = catchThrowable(() -> proxy(new CachedAndPutService()));

    assertThat(thrown).isNotNull();
    assertThat(rootCause(thrown)).isInstanceOf(IllegalStateException.class).hasMessageContaining("mutually exclusive");
  }

  // ---------------------------------------------------------------------
  // failure policy
  // ---------------------------------------------------------------------

  static class PutFailureService {

    @ZetaPut(key = "'users:' + (#p0)")
    public String save(String id) {
      return "saved-" + id;
    }
  }

  @Test
  @DisplayName("a put failure after the body is logged and the value is returned")
  void putFailureDoesNotFailTheCaller() {
    doThrow(new IllegalStateException("cache down")).when(zeta).put(anyString(), any(), any(PutPolicy.class));
    PutFailureService service = proxy(
      new PutFailureService(),
      new ZetaCacheInterceptor(zeta, mock(HotKeyCache.class), resolver)
    );

    assertThat(service.save("42")).isEqualTo("saved-42");
  }

  static class PutStoreFailureWithPostInvalidateService {

    @ZetaPut(key = "'users:' + (#p0)")
    @ZetaInvalidate(key = "'index:' + (#p0)")
    public String save(String id) {
      return "saved-" + id;
    }
  }

  @Test
  @DisplayName("a propagating store failure still runs post-body invalidations before rethrowing")
  void storeFailureStillRunsPostBodyInvalidations() {
    doThrow(new ZetaModeException("put", "Worker-only mode", "App-mode cache"))
      .when(zeta)
      .put(anyString(), any(), any(PutPolicy.class));
    PutStoreFailureWithPostInvalidateService service = proxy(new PutStoreFailureWithPostInvalidateService());

    assertThatThrownBy(() -> service.save("42"))
      .isInstanceOf(ZetaModeException.class)
      .hasMessageContaining("put");
    verify(zeta).invalidate(eq(key("index", "42")), any(InvalidatePolicy.class));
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
  @DisplayName("the default policy rethrows a pre-invocation removal failure before the body")
  void preInvocationFailureStopsTheBody() {
    doThrow(new IllegalStateException("cache down")).when(zeta).invalidate(anyString(), any(InvalidatePolicy.class));
    BeforeInvalidateFailureService target = new BeforeInvalidateFailureService();
    BeforeInvalidateFailureService service = proxy(target);

    assertThatThrownBy(() -> service.rename("42"))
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
  @DisplayName("put condition skips co-declared invalidations, whereas unless and null return still invalidate")
  void putConditionGatesAllWhileUnlessAndNullStillInvalidate() {
    PutWithInvalidateGateService service = proxy(new PutWithInvalidateGateService());

    assertThat(service.save(null, "ok")).isEqualTo("ok");
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));

    assertThat(service.save("1", "draft")).isEqualTo("draft");
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
    verify(zeta).invalidate(eq(key("list", "1")), any(InvalidatePolicy.class));

    assertThat(service.save("2", null)).isNull();
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
    verify(zeta).invalidate(eq(key("list", "2")), any(InvalidatePolicy.class));

    assertThat(service.save("3", "live")).isEqualTo("live");
    verify(zeta).put(eq(key("users", "3")), eq("live"), any(PutPolicy.class));
    verify(zeta).invalidate(eq(key("list", "3")), any(InvalidatePolicy.class));
  }

  static class BlankPrefixInvalidator {

    @ZetaInvalidate(prefix = "'   '")
    public void clear() {}
  }

  @Test
  @DisplayName("a blank prefix diagnostic names cache prefix rather than cache key")
  void blankPrefixReportsCachePrefixRole() {
    Throwable thrown = catchThrowable(() -> proxy(new BlankPrefixInvalidator()));

    assertThat(thrown).isNotNull();
    assertThat(rootCause(thrown))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cache prefix")
      .hasMessageContaining("blank");
  }
}
