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

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.framework.AopConfigException;
import org.springframework.expression.spel.SpelEvaluationException;

@ZetaUnitTest
class AnnotationPutAndInvalidateTest {

  private Zeta zeta;
  private AnnotationHarness harness;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    harness = AnnotationHarness.create(zeta, mock(HotKeyCache.class), new PlanResolver(null));
  }

  private <T> T proxy(T target) {
    return harness.proxy(target);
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

  static class MutableEntity {

    String id;

    MutableEntity(String id) {
      this.id = id;
    }

    public String getId() {
      return id;
    }
  }

  static class UserWriter {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaPut(key = "'users:' + (#p0)")
    public String save(String id) {
      calls.incrementAndGet();
      return "saved-" + id;
    }
  }

  static class PrefixedWriter {

    @ZetaPut(key = "#p0", keyPrefix = "users:")
    public String save(String id) {
      return "saved-" + id;
    }
  }

  @Test
  void keyPrefixBuildsFamilyKeyForWrites() {
    assertThat(proxy(new PrefixedWriter()).save("42")).isEqualTo("saved-42");
    verify(zeta).put(eq("users:42"), eq("saved-42"), any(PutPolicy.class));
  }

  @Test
  void writeThroughNonNullResultDefaultsToSynced() {
    UserWriter target = new UserWriter();
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);

    assertThat(proxy(target).save("42")).isEqualTo("saved-42");
    assertThat(target.calls).hasValue(1);
    verify(zeta).put(eq("users:42"), eq("saved-42"), options.capture());
    assertThat(options.getValue().isSync()).isTrue();
    assertThat(options.getValue().hardTtlMs()).isZero();
  }

  static class ResultWriters {

    @ZetaPut(key = "'users:' + (#result)")
    public String wholeResult(String result) {
      return "saved-" + result;
    }

    @ZetaPut(key = "'users:' + (#result.id)", hardTtl = "#result.ttl")
    public Saved entityResult(String name) {
      return new Saved("id-" + name, "ACTIVE", 60_000L);
    }

    @ZetaPut(key = "#result?.id")
    public Saved nullKeyResult() {
      return new Saved(null, "ACTIVE", 1L);
    }
  }

  @Test
  void resultKeyBindingsAndNullResultKeySkip() {
    ResultWriters service = proxy(new ResultWriters());
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);

    service.wholeResult("42");
    verify(zeta).put(eq("users:saved-42"), eq("saved-42"), any(PutPolicy.class));

    Saved saved = service.entityResult("u1");
    verify(zeta).put(eq("users:id-u1"), eq(saved), options.capture());
    assertThat(options.getValue().hardTtlMs()).isEqualTo(60_000L);

    assertThat(service.nullKeyResult().getId()).isNull();
    verify(zeta, times(2)).put(anyString(), any(), any(PutPolicy.class));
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
  void nullAndVetoedWritesEvaluateNoTtlAndStoreNothing() {
    NullWriter nullTarget = new NullWriter();
    assertThat(proxy(nullTarget).save("42")).isNull();
    assertThat(nullTarget.ttlEvaluations).hasValue(0);

    VetoedTtlWriter vetoTarget = new VetoedTtlWriter();
    assertThat(proxy(vetoTarget).save("42")).isEqualTo("v-42");
    assertThat(vetoTarget.ttlEvaluations).hasValue(0);

    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));
  }

  static class ThrowingWriter {

    @ZetaPut(key = "'users:' + (#p0)")
    public String save(String id) {
      throw new IllegalStateException("boom");
    }
  }

  static class PreflightWriter {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaPut(key = "#p0")
    public String save(String id) {
      calls.incrementAndGet();
      return "v-" + id;
    }
  }

  static class SyncedWriter {

    @ZetaPut(key = "'users:' + (#p0)", sync = true)
    public String save(String id) {
      return "v-" + id;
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
  void writePreflightMutationAndErrorPropagation() {
    assertThatThrownBy(() -> proxy(new ThrowingWriter()).save("42"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessage("boom");

    PreflightWriter preflight = new PreflightWriter();
    assertThatThrownBy(() -> proxy(preflight).save(null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    assertThat(preflight.calls).hasValue(0);

    MutableEntity entity = new MutableEntity("original");
    proxy(new MutatingWriter()).save(entity);
    verify(zeta).put(eq("users:original"), eq(entity), any(PutPolicy.class));

    doThrow(new IllegalArgumentException("cacheKey must not be null or blank"))
      .when(zeta)
      .put(anyString(), any(), any(PutPolicy.class));
    assertThatThrownBy(() -> proxy(new SyncedWriter()).save("u1"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("cacheKey must not be null or blank");
  }

  static class InvalidatingService {

    final List<String> events = new ArrayList<>();

    @ZetaInvalidate(key = "'users:' + (#p0)")
    public String rename(String id) {
      events.add("body");
      return "renamed-" + id;
    }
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
  void invalidationOrderPolicyReuseAndBeforeInvocation() {
    InvalidatingService afterTarget = new InvalidatingService();
    ArgumentCaptor<InvalidatePolicy> options = ArgumentCaptor.forClass(InvalidatePolicy.class);
    doAnswer(invocation -> afterTarget.events.add("invalidate"))
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));

    InvalidatingService afterService = proxy(afterTarget);
    assertThat(afterService.rename("42")).isEqualTo("renamed-42");
    afterService.rename("43");
    assertThat(afterTarget.events).containsExactly("body", "invalidate", "body", "invalidate");
    verify(zeta, times(2)).invalidate(anyString(), options.capture());
    assertThat(options.getAllValues().get(0)).isSameAs(options.getAllValues().get(1));
    assertThat(options.getValue().scope()).isEqualTo(InvalidatePolicy.Scope.BOTH);
    assertThat(options.getValue().isImmediate()).isFalse();

    org.mockito.Mockito.clearInvocations(zeta);
    BeforeInvocationService beforeTarget = new BeforeInvocationService();
    doAnswer(invocation -> beforeTarget.events.add("invalidate"))
      .when(zeta)
      .invalidate(anyString(), any(InvalidatePolicy.class));
    proxy(beforeTarget).rename("42");
    assertThat(beforeTarget.events).containsExactly("invalidate", "body");
    ArgumentCaptor<InvalidatePolicy> beforeOpts = ArgumentCaptor.forClass(InvalidatePolicy.class);
    verify(zeta).invalidate(eq("users:42"), beforeOpts.capture());
    assertThat(beforeOpts.getValue().scope()).isEqualTo(InvalidatePolicy.Scope.LOCAL);
    assertThat(beforeOpts.getValue().isImmediate()).isTrue();
  }

  static class ResultInvalidators {

    @ZetaInvalidate(key = "'users:' + (#result.id)")
    public Saved rename(String name) {
      return new Saved("id-" + name, "ACTIVE", 1L);
    }

    @ZetaInvalidate(key = "#result?.id")
    public Saved nullSafe() {
      return null;
    }

    @ZetaInvalidate(key = "'users:' + (#result.id)")
    public Saved directDereference() {
      return null;
    }

    @ZetaInvalidate(key = "'users:' + (#result != null ? #result.id : #p0)")
    public Saved fallback(String id) {
      return null;
    }

    @ZetaInvalidate(key = "'users:' + (#result != null ? #result.id : #p0.id)")
    public Saved nullFallback(Saved fallback) {
      return null;
    }

    @ZetaInvalidate(key = "#result.id")
    public Saved nullField() {
      return new Saved(null, "ACTIVE", 1L);
    }
  }

  @Test
  void postBodyResultInvalidationsAndNullSemantics() {
    ResultInvalidators service = proxy(new ResultInvalidators());

    service.rename("u1");
    verify(zeta).invalidate(eq("users:id-u1"), any(InvalidatePolicy.class));

    assertThat(service.nullSafe()).isNull();
    assertThat(service.nullField().getId()).isNull();

    assertThat(service.fallback("u1")).isNull();
    verify(zeta).invalidate(eq("users:u1"), any(InvalidatePolicy.class));

    assertThatThrownBy(service::directDereference).isInstanceOf(SpelEvaluationException.class);
    assertThatThrownBy(() -> service.nullFallback(null)).isInstanceOf(SpelEvaluationException.class);
    verify(zeta, times(2)).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class NullKeyInvalidator {

    @ZetaInvalidate(key = "#p0")
    public String rename(String id) {
      return id;
    }
  }

  static class ThrowingInvalidator {

    @ZetaInvalidate(key = "'users:' + (#p0)")
    public String rename(String id) {
      throw new IllegalStateException("boom");
    }
  }

  static class PrefixInvalidator {

    @ZetaInvalidate(clearPrefix = "'users:'")
    public void importAll() {}
  }

  @Test
  void nullNonResultKeyThrowingBodyAndPrefixSweep() {
    assertThatThrownBy(() -> proxy(new NullKeyInvalidator()).rename(null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");
    assertThatThrownBy(() -> proxy(new ThrowingInvalidator()).rename("42")).isInstanceOf(IllegalStateException.class);
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));

    proxy(new PrefixInvalidator()).importAll();
    verify(zeta).invalidatePrefix(eq("users:"), any(InvalidatePolicy.class));
    verify(zeta, never()).invalidate(anyString(), any(InvalidatePolicy.class));
  }

  static class ResultBeforeInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result.id)", beforeInvocation = true)
    public Saved rename(String id) {
      return new Saved(id, "ACTIVE", 1L);
    }
  }

  static class VoidResultInvalidator {

    @ZetaInvalidate(key = "'users:' + (#result)")
    public void rename(String id) {}
  }

  static class KeyAndKeysInvalidator {

    @ZetaInvalidate(key = "'users:' + #p0", keys = "#p1")
    public void rename(String id, List<String> ids) {}
  }

  static class KeysAndPrefixInvalidator {

    @ZetaInvalidate(keys = "#p0", clearPrefix = "'users:'")
    public void rename(List<String> ids) {}
  }

  static class KeyAndPrefixInvalidator {

    @ZetaInvalidate(key = "'users:' + #p0", clearPrefix = "'users:'")
    public void rename(String id) {}
  }

  static class NeitherTargetInvalidator {

    @ZetaInvalidate
    public void rename(String id) {}
  }

  static Stream<Arguments> invalidInvalidateDeclarations() {
    return Stream.of(
      Arguments.of(new ResultBeforeInvalidator(), new String[] { "#result", "does not bind a method result" }),
      Arguments.of(new VoidResultInvalidator(), new String[] { "#result", "does not bind a method result" }),
      Arguments.of(new KeyAndKeysInvalidator(), new String[] { "declares multiple targets", "mutually exclusive" }),
      Arguments.of(new KeysAndPrefixInvalidator(), new String[] { "declares multiple targets", "mutually exclusive" }),
      Arguments.of(new KeyAndPrefixInvalidator(), new String[] { "declares multiple targets", "mutually exclusive" }),
      Arguments.of(new NeitherTargetInvalidator(), new String[] { "declares none of key, keys, or clearPrefix" })
    );
  }

  @ParameterizedTest
  @MethodSource("invalidInvalidateDeclarations")
  void invalidInvalidateDeclarationFailsStartup(Object target, String[] fragments) {
    assertRejected(() -> proxy(target), fragments);
  }
}
