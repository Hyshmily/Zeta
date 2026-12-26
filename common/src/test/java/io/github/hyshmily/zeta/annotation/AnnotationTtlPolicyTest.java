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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.StalePolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.framework.AopConfigException;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

@ZetaUnitTest
class AnnotationTtlPolicyTest {

  private Zeta zeta;
  private HotKeyCache cache;
  private AnnotationHarness harness;

  private String lastKey;
  private GetPolicy lastOptions;
  private TtlDeclaration lastDeclaredTtl;
  private Boolean lastShouldCache;

  @BeforeEach
  void setUp() {
    zeta = mock(Zeta.class);
    cache = mock(HotKeyCache.class);
    harness = AnnotationHarness.create(zeta, cache, new PlanResolver(null));
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(invocation -> {
      lastKey = invocation.getArgument(0);
      CacheLoader<Object> loader = invocation.getArgument(1);
      lastOptions = invocation.getArgument(2);
      lastDeclaredTtl = invocation.getArgument(3);
      Object loaded = loader.load(lastKey);
      lastShouldCache = loader.isCacheable(lastKey, loaded);
      return loaded;
    });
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

  static class StaticTtlReaders {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "60000", softTtl = "5000")
    public String plain(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = " 60000 ", softTtl = "\t5000\n")
    public String whitespace(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = " 0 ", softTtl = " +5000 ")
    public String signed(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "60000L", softTtl = "5000L")
    public String suffixed(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "+60000L", softTtl = "+5000L")
    public String unaryPlus(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "new java.math.BigDecimal('100.00')")
    public String constructor(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "-1")
    public String softDisabled(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "-1L")
    public String softDisabledLong(String id) {
      return id;
    }

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "5000")
    public String liveSoft(String id) {
      return id;
    }
  }

  @Test
  void staticReadTtlFormsFoldAndSharePolicyInstances() {
    StaticTtlReaders service = proxy(new StaticTtlReaders());

    service.plain("a");
    GetPolicy plainFirst = lastOptions;
    TtlDeclaration plainTtl = lastDeclaredTtl;
    service.plain("b");
    assertThat(lastOptions).isSameAs(plainFirst);
    assertThat(plainTtl).isEqualTo(new TtlDeclaration(60_000L, 5_000L));

    service.whitespace("a");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(60_000L, 5_000L));
    service.signed("a");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(0L, 5_000L));
    service.suffixed("a");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(60_000L, 5_000L));
    service.unaryPlus("a");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(60_000L, 5_000L));
    service.constructor("a");
    assertThat(lastDeclaredTtl.hardTtlMs()).isEqualTo(100L);

    service.softDisabled("a");
    assertThat(lastDeclaredTtl.softTtlMs()).isEqualTo(-1L);
    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.RETURN);

    service.softDisabledLong("a");
    GetPolicy disabledFirst = lastOptions;
    service.softDisabledLong("b");
    assertThat(lastOptions).isSameAs(disabledFirst);
    assertThat(lastDeclaredTtl.softTtlMs()).isEqualTo(-1L);

    service.liveSoft("a");
    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.SOFT_REFRESH);
  }

  static class DisabledSoftMutatingService {

    @ZetaCached(key = "'users:' + (#p0[0])", unless = "#p0[0] < 0", softTtl = "-1")
    public String load(int[] ids) {
      ids[0] = -ids[0];
      return "body";
    }
  }

  @Test
  void disabledSoftWindowStillSnapshotsArgumentsBeforeBodyOnMiss() {
    assertThat(proxy(new DisabledSoftMutatingService()).load(new int[] { 7 })).isEqualTo("body");
    assertThat(lastKey).isEqualTo("users:7");
    assertThat(lastShouldCache).isTrue();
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

  @Test
  void durationLiteralsKeywordsAndDynamicDurationWorkOnReadAndWrite() {
    DurationLiteralsReader reader = proxy(new DurationLiteralsReader());
    reader.msAndSec("1");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(500L, 30_000L));
    reader.minAndOff("1");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(300_000L, -1L));
    assertThat(lastOptions.stalePolicy()).isEqualTo(StalePolicy.RETURN);
    reader.hourAndIso("1");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(3_600_000L, 300_000L));
    reader.permanentAndDays("1");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(Long.MAX_VALUE, 7L * 86_400_000L));

    DurationLiteralsWriter writer = proxy(new DurationLiteralsWriter());
    ArgumentCaptor<PutPolicy> putOpts = ArgumentCaptor.forClass(PutPolicy.class);
    writer.msAndSec("1");
    writer.minAndOff("1");
    writer.hourAndIso("1");
    writer.permanentAndDays("1");
    writer.dynamicDuration("1", Duration.ofMinutes(3), Duration.ofSeconds(20));

    verify(zeta, times(5)).put(anyString(), any(), putOpts.capture());
    assertThat(putOpts.getAllValues()).containsExactly(
      PutPolicy.fromDeclared(500L, 30_000L, true, false),
      PutPolicy.fromDeclared(300_000L, -1L, true, false),
      PutPolicy.fromDeclared(3_600_000L, 300_000L, true, false),
      PutPolicy.fromDeclared(Long.MAX_VALUE, 7L * 86_400_000L, true, false),
      PutPolicy.fromDeclared(180_000L, 20_000L, true, false)
    );
  }

  static class PlaceholderReader {

    @ZetaCached(key = "'users:' + #p0", hardTtl = "${users.hardTtl}", softTtl = "${users.softTtl}")
    public String load(String id) {
      return "v-" + id;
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

  @Test
  void placeholdersResolveDefaultsAndOverridesInBothTtls() {
    DefaultListableBeanFactory plainFactory = new DefaultListableBeanFactory();
    plainFactory.addEmbeddedValueResolver(v ->
      v.replace("${users.hardTtl}", "60000").replace("${users.softTtl}", "5000")
    );
    harness = AnnotationHarness.create(zeta, cache, new PlanResolver(plainFactory));
    proxy(new PlaceholderReader()).load("42");
    assertThat(lastKey).isEqualTo("users:42");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(60_000L, 5_000L));

    StandardEnvironment env = new StandardEnvironment();
    DefaultListableBeanFactory envFactory = new DefaultListableBeanFactory();
    envFactory.addEmbeddedValueResolver(env::resolveRequiredPlaceholders);
    harness = AnnotationHarness.create(zeta, cache, new PlanResolver(envFactory));
    DefaultPlaceholderDurationReader service = proxy(new DefaultPlaceholderDurationReader());
    service.read("1");
    assertThat(lastDeclaredTtl).isEqualTo(new TtlDeclaration(300_000L, -1L));

    ArgumentCaptor<PutPolicy> putOpts = ArgumentCaptor.forClass(PutPolicy.class);
    service.write("1");
    verify(zeta).put(eq("ph-put:1"), eq("1"), putOpts.capture());
    assertThat(putOpts.getValue()).isEqualTo(PutPolicy.fromDeclared(300_000L, 30_000L, true, false));

    env.getPropertySources().addFirst(new MapPropertySource("override", Map.of("app.ttl", "45s")));
    harness = AnnotationHarness.create(zeta, cache, new PlanResolver(envFactory));
    proxy(new DefaultPlaceholderDurationReader()).read("2");
    assertThat(lastDeclaredTtl.hardTtlMs()).isEqualTo(45_000L);
  }

  static class TtlWriter {

    @ZetaPut(key = "'users:' + (#p0)", hardTtl = "60000", softTtl = "5000", sync = false)
    public String save(String id) {
      return "v";
    }
  }

  static class TypeReferenceTtlWriter {

    @ZetaPut(key = "'users:' + #p0", hardTtl = "T(java.util.concurrent.TimeUnit).MINUTES.toMillis(5)", sync = false)
    public String save(String id) {
      return "v";
    }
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
  void writeTtlsReuseConstantPolicyAndEvaluateDynamicExpressionsAfterBody() {
    ArgumentCaptor<PutPolicy> options = ArgumentCaptor.forClass(PutPolicy.class);
    TtlWriter writer = proxy(new TtlWriter());
    writer.save("1");
    writer.save("2");
    verify(zeta, times(2)).put(anyString(), any(), options.capture());
    assertThat(options.getAllValues().get(0)).isSameAs(options.getAllValues().get(1));
    assertThat(options.getValue()).isEqualTo(PutPolicy.fromDeclared(60_000L, 5_000L, false, false));

    ArgumentCaptor<PutPolicy> typeOpts = ArgumentCaptor.forClass(PutPolicy.class);
    proxy(new TypeReferenceTtlWriter()).save("42");
    verify(zeta).put(eq("users:42"), eq("v"), typeOpts.capture());
    assertThat(typeOpts.getValue().hardTtlMs()).isEqualTo(300_000L);

    DynamicTtlWriter dynamicTarget = new DynamicTtlWriter();
    ArgumentCaptor<PutPolicy> dynOpts = ArgumentCaptor.forClass(PutPolicy.class);
    assertThat(proxy(dynamicTarget).save("vip")).isEqualTo("v");
    verify(zeta).put(eq("users:vip"), eq("v"), dynOpts.capture());
    assertThat(dynamicTarget.events).containsExactly("body", "ttl");
    assertThat(dynOpts.getValue().hardTtlMs()).isEqualTo(1000L);
  }

  static class DynamicReadTtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p0 == 'vip' ? 1000 : 5", softTtl = "7")
    public String load(String id) {
      return id;
    }
  }

  static class BrokenTtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "'unclosed")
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

  static class FailingTtlService {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p0.charAt(99)")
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

  static class DynamicHardTtlDisabledSoftReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p1", softTtl = "-1")
    public String load(String id, int ttl) {
      return id;
    }
  }

  static class NegativeHardTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "-5")
    public String load(String id) {
      return id;
    }
  }

  static class NegativeSoftTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "-2")
    public String load(String id) {
      return id;
    }
  }

  static class UnresolvedTtlPlaceholderReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "${users.hardTtl}")
    public String load(String id) {
      return id;
    }
  }

  static class DynamicDurationReadReader {

    @ZetaCached(key = "'dyn:' + #p0", hardTtl = "#p1", softTtl = "#p2")
    public String dynamicDuration(String id, Duration hard, Duration soft) {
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

  static class InvalidDurationLiteralWriter {

    @ZetaPut(key = "'u:' + #p0", hardTtl = "5w")
    public String save(String id) {
      return id;
    }
  }

  static class ResultTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#result.ttl")
    public String load(String id) {
      return id;
    }
  }

  static class ResultSoftTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", softTtl = "#result.ttl")
    public String load(String id) {
      return id;
    }
  }

  static class HugeTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "99999999999999999999")
    public String load(String id) {
      return id;
    }
  }

  static class UnencodableTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "3000000000000")
    public String load(String id) {
      return id;
    }
  }

  static class NumberTtlReader {

    @ZetaCached(key = "'users:' + (#p0)", hardTtl = "#p1")
    public String load(String id, Number ttl) {
      return id;
    }
  }

  static Stream<Arguments> invalidTtlDeclarations() {
    return Stream.of(
      Arguments.of(new DynamicReadTtlService(), new String[] { "hardTtl/softTtl", "must be static", "@ZetaPut" }),
      Arguments.of(new BrokenTtlService(), new String[] { "cannot be parsed" }),
      Arguments.of(new MisspelledTtlService(), new String[] { "unknown variable '#customTtl'" }),
      Arguments.of(new FailingTtlService(), new String[] { "hardTtl/softTtl", "must be static" }),
      Arguments.of(new PaddedOutOfRangeTtlReader(), new String[] { "hardTtl", "addresses parameter 1" }),
      Arguments.of(new DynamicHardTtlDisabledSoftReader(), new String[] { "hardTtl/softTtl", "must be static" }),
      Arguments.of(new NegativeHardTtlReader(), new String[] { "hardTtl", "negative" }),
      Arguments.of(new NegativeSoftTtlReader(), new String[] { "softTtl", "negative" }),
      Arguments.of(new UnresolvedTtlPlaceholderReader(), new String[] { "hardTtl", "placeholder was not resolved" }),
      Arguments.of(new DynamicDurationReadReader(), new String[] { "hardTtl/softTtl", "must be static" }),
      Arguments.of(new HardOffReader(), new String[] { "hardTtl", "cannot be disabled" }),
      Arguments.of(new SoftPermanentReader(), new String[] { "softTtl", "cannot be permanent" }),
      Arguments.of(new InvalidDurationLiteralWriter(), new String[] { "hardTtl" }),
      Arguments.of(new ResultTtlReader(), new String[] { "hardTtl", "#result" }),
      Arguments.of(new ResultSoftTtlReader(), new String[] { "softTtl", "#result" }),
      Arguments.of(new HugeTtlReader(), new String[] { "hardTtl", "exceeds the long range" }),
      Arguments.of(new UnencodableTtlReader(), new String[] { "hardTtl", "out of range" }),
      Arguments.of(new NumberTtlReader(), new String[] { "hardTtl/softTtl", "must be static" })
    );
  }

  @ParameterizedTest
  @MethodSource("invalidTtlDeclarations")
  void invalidTtlDeclarationFailsStartup(Object target, String[] fragments) {
    assertRejected(() -> proxy(target), fragments);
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

  @Test
  void nonPositiveAndNegativeDurationLiteralsFailStartup() {
    assertThatThrownBy(() -> proxy(new ZeroDurationWriter())).hasRootCauseInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> proxy(new NegativeDurationReader())).hasRootCauseInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> proxy(new IsoZeroDurationReader())).hasRootCauseInstanceOf(IllegalArgumentException.class);
  }
}
