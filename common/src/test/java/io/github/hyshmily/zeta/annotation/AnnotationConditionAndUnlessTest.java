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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.AopConfigException;

@ZetaUnitTest
class AnnotationConditionAndUnlessTest {

  private Zeta zeta;
  private HotKeyCache cache;
  private AnnotationHarness harness;

  private String lastKey;
  private Boolean lastShouldCache;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    cache = mock(HotKeyCache.class);
    harness = AnnotationHarness.create(zeta, cache, new PlanResolver(null));
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      lastKey = invocation.getArgument(0);
      CacheLoader<Object> loader = invocation.getArgument(1);
      Object loaded = loader.load(lastKey);
      lastShouldCache = loader.isCacheable(lastKey, loaded);
      return loaded;
    });
  }

  private <T> T proxy(T target) {
    return harness.proxy(target);
  }

  record Saved(String id, String status) {}

  static class UnlessService {

    @ZetaCached(key = "'users:' + (#p0)", unless = "#result == 'skip'")
    public String load(String id) {
      return id;
    }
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
  void readUnlessVetoesIgnoresBlankAndPropagatesRuntimeFailure() {
    UnlessService service = proxy(new UnlessService());
    assertThat(service.load("skip")).isEqualTo("skip");
    assertThat(lastShouldCache).isFalse();
    assertThat(service.load("keep")).isEqualTo("keep");
    assertThat(lastShouldCache).isTrue();

    assertThat(proxy(new BlankUnlessService()).load("v")).isEqualTo("v");
    assertThat(lastShouldCache).isTrue();

    assertThatThrownBy(() -> proxy(new FailingUnlessService()).load("v")).isInstanceOf(RuntimeException.class);
  }

  static class InlineRefreshReader {

    @ZetaCached(key = "'users:' + (#p0)", unless = "#result == 'refreshed'")
    public String load(String id) {
      return "refreshed";
    }
  }

  @Test
  void inlineRefreshEvaluatesUnlessAgainstRefreshedValue() {
    AtomicReference<Boolean> admitted = new AtomicReference<>();
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      CacheLoader<Object> loader = invocation.getArgument(1);
      Object refreshed = loader.reload(invocation.getArgument(0));
      admitted.set(loader.isCacheable(invocation.getArgument(0), refreshed));
      return "stale";
    });

    assertThat(proxy(new InlineRefreshReader()).load("42")).isEqualTo("stale");
    assertThat(admitted.get()).isFalse();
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
  void writeConditionReadsParameterBeforeBuildingPostContext() {
    ConditionOnlyWriter target = new ConditionOnlyWriter();
    ConditionOnlyWriter service = proxy(target);

    assertThat(service.save(null)).isEqualTo("saved-null");
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));

    assertThat(service.save("42")).isEqualTo("saved-42");
    assertThat(target.calls).hasValue(2);
    verify(zeta).put(eq("users:42"), eq("saved-42"), any(PutPolicy.class));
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

  static class MutatingArrayService {

    @ZetaCached(key = "'users:' + (#p0[0])", unless = "#p0[0] < 0")
    public String load(int[] ids) {
      ids[0] = -ids[0];
      return "body";
    }
  }

  @Test
  void readConditionKeyAndUnlessSeeOnePreMutationArgumentView() {
    assertThat(proxy(new ArgumentViewReader()).load(new String[] { "a" })).isEqualTo("body");
    assertThat(lastKey).isEqualTo("users:same");

    assertThat(proxy(new MutatingArrayService()).load(new int[] { 7 })).isEqualTo("body");
    assertThat(lastKey).isEqualTo("users:7");
    assertThat(lastShouldCache).isTrue();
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
  void writeUnlessReadsPreMutationCallerArray() {
    ArrayGuardWriter service = proxy(new MutatingArrayGuardWriter());

    assertThat(service.save("1", new int[] { 5 })).isEqualTo("saved-1");
    verify(zeta, never()).put(anyString(), any(), any(PutPolicy.class));

    assertThat(service.save("2", new int[] { 0 })).isEqualTo("saved-2");
    verify(zeta).put(eq("counts:k:2"), eq("saved-2"), any(PutPolicy.class));
  }

  static class ConditionalWriter {

    @ZetaPut(key = "'users:' + (#result.id)", unless = "#result.status != 'ACTIVE'")
    public Saved save(String status) {
      return new Saved("id-" + status, status);
    }
  }

  static class FailingWriteUnlessService {

    @ZetaPut(key = "'users:' + (#p0)", unless = "#result.id.charAt(99) == 'x'")
    public Saved save(String id) {
      return new Saved(id, "ACTIVE");
    }
  }

  static class BrokenWriteUnless {

    @ZetaPut(key = "'users:' + (#p0)", unless = "#result +")
    public Saved save(String id) {
      return new Saved(id, "ACTIVE");
    }
  }

  @Test
  void writeUnlessVetoesPropagatesRuntimeFailureAndRejectsMalformedExpression() {
    ConditionalWriter service = proxy(new ConditionalWriter());
    assertThat(service.save("ACTIVE").id()).isEqualTo("id-ACTIVE");
    verify(zeta, times(1)).put(eq("users:id-ACTIVE"), any(), any(PutPolicy.class));

    assertThat(service.save("ARCHIVED").status()).isEqualTo("ARCHIVED");
    verify(zeta, times(1)).put(anyString(), any(), any(PutPolicy.class));

    assertThatThrownBy(() -> proxy(new FailingWriteUnlessService()).save("v")).isInstanceOf(RuntimeException.class);

    Throwable thrown = catchThrowable(() -> proxy(new BrokenWriteUnless()));
    assertThat(thrown)
      .isInstanceOf(AopConfigException.class)
      .hasCauseInstanceOf(IllegalStateException.class)
      .hasRootCauseInstanceOf(org.springframework.expression.spel.SpelParseException.class);
    assertThat(thrown.getCause().getMessage()).contains("cannot be parsed");
  }
}
