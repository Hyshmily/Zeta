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

import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

@DisplayName("warmPattern")
class AnnotatedWarmLoaderTest {

  private static PlanResolver resolver() {
    return new PlanResolver(null);
  }

  private static Method method(Class<?> type, String name, Class<?>... parameters) throws Exception {
    return type.getDeclaredMethod(name, parameters);
  }

  /** Resolves the plan, binds the loader, freezes, and answers the pattern's loader. */
  private static CacheLoader<String, Object> loader(PlanResolver resolver, Object target, Method read, String pattern) {
    assertThat(resolver.matches(read, target.getClass())).isTrue();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    StaticListableBeanFactory beanFactory = new StaticListableBeanFactory(Map.of("target", target));
    new AnnotatedWarmLoader(beanFactory, resolver, policies).bindAll();
    policies.validateAndFreeze();
    CacheLoader<String, Object> loader = policies.resolvePattern(pattern).loader();
    assertThat(loader).as("the annotation declared this pattern's loader").isNotNull();
    return loader;
  }

  static class UserService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*")
    public String load(Long id) {
      calls.incrementAndGet();
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a prefix warmPattern rebuilds the argument from the key text")
  void prefixPatternRebuildsTheArgument() throws Exception {
    UserService target = new UserService();
    CacheLoader<String, Object> loader = loader(
      resolver(),
      target,
      method(UserService.class, "load", Long.class),
      "users:*"
    );

    assertThat(loader.load("users:42")).isEqualTo("v-42");
    assertThat(target.calls).hasValue(1);
    assertThat(loader.load("orders:42")).as("another family is a miss, not a load").isNull();
    assertThat(loader.load("users:not-a-number")).as("an unparsable suffix is a miss").isNull();
    assertThat(target.calls).hasValue(1);
  }

  static class BannerService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'home_banner'", warmPattern = "home_banner")
    public String banner() {
      calls.incrementAndGet();
      return "banner-v1";
    }
  }

  @Test
  @DisplayName("an exact warmPattern loads exactly its one key")
  void exactPatternLoadsOnlyItsKey() throws Exception {
    BannerService target = new BannerService();
    CacheLoader<String, Object> loader = loader(
      resolver(),
      target,
      method(BannerService.class, "banner"),
      "home_banner"
    );

    assertThat(loader.load("home_banner")).isEqualTo("banner-v1");
    assertThat(loader.load("home_banner:2")).as("a longer key is not this pattern's").isNull();
    assertThat(target.calls).hasValue(1);
  }

  static class StaticTtlWarmService {

    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*", hardTtl = "5m", softTtl = "30s")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a warmPattern method registers its static annotation TTL as the pattern's contract")
  void warmPatternRegistersTheStaticAnnotationTtl() throws Exception {
    StaticTtlWarmService target = new StaticTtlWarmService();
    PlanResolver resolver = resolver();
    Method read = method(StaticTtlWarmService.class, "load", Long.class);
    assertThat(resolver.matches(read, StaticTtlWarmService.class)).isTrue();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    new AnnotatedWarmLoader(new StaticListableBeanFactory(Map.of("target", target)), resolver, policies).bindAll();
    policies.validateAndFreeze();

    assertThat(policies.resolveTtl("users:7")).isEqualTo(new TtlContract(300_000L, 30_000L));
  }

  static class AppendingService {

    @ZetaCached(key = "'users:' + #p0 + '-v2'", warmPattern = "users:*")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a key that appends more than the argument fails startup")
  void nonInvertibleKeyFailsStartup() throws Exception {
    Method read = method(AppendingService.class, "load", Long.class);

    assertThatThrownBy(() -> resolver().matches(read, AppendingService.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("could not rebuild the argument");
  }

  static class ConditionalService {

    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*", condition = "#p0 != null")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a condition is refused: a background load has no caller to evaluate it against")
  void conditionFailsStartup() throws Exception {
    Method read = method(ConditionalService.class, "load", Long.class);

    assertThatThrownBy(() -> resolver().matches(read, ConditionalService.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot combine with condition");
  }

  static class TwoParameterService {

    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*")
    public String load(Long id, String tenant) {
      return "v-" + id;
    }
  }

  @Test
  @DisplayName("a two-parameter method cannot be a family loader")
  void twoParametersFailStartup() throws Exception {
    Method read = method(TwoParameterService.class, "load", Long.class, String.class);

    assertThatThrownBy(() -> resolver().matches(read, TwoParameterService.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("exactly one non-varargs parameter");
  }

  static class DuplicateOne {

    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*")
    public String load(Long id) {
      return "a-" + id;
    }
  }

  static class DuplicateTwo {

    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*")
    public String load(Long id) {
      return "b-" + id;
    }
  }

  @Test
  @DisplayName("two methods may not claim one pattern")
  void oneLoaderPerPattern() throws Exception {
    PlanResolver resolver = resolver();
    assertThat(resolver.matches(method(DuplicateOne.class, "load", Long.class), DuplicateOne.class)).isTrue();

    assertThatThrownBy(() -> resolver.matches(method(DuplicateTwo.class, "load", Long.class), DuplicateTwo.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("keep one loader per pattern");
  }

  static class VetoingService {

    @ZetaCached(key = "'flags:' + #p0", warmPattern = "flags:*", unless = "#result == null")
    public String flag(String name) {
      return name;
    }
  }

  @Test
  @DisplayName("unless may read #result and still vetoes the background store")
  void resultOnlyUnlessVetoes() throws Exception {
    VetoingService target = new VetoingService();
    CacheLoader<String, Object> loader = loader(
      resolver(),
      target,
      method(VetoingService.class, "flag", String.class),
      "flags:*"
    );

    assertThat(loader.load("flags:beta")).isEqualTo("beta");
    assertThat(loader.isCacheable("flags:beta", "beta")).isTrue();
    assertThat(loader.isCacheable("flags:beta", null)).isFalse();
  }

  static class ConstantPrefixKeyService {

    @ZetaCached(key = "'users:7'", warmPattern = "users:*")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  static class CaseFoldingKeyService {

    @ZetaCached(key = "'users:' + #p0.toLowerCase()", warmPattern = "users:*")
    public String load(String name) {
      return name;
    }
  }

  static class AtomicNumberService {

    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*")
    public String load(AtomicInteger id) {
      return "v-" + id;
    }
  }

  enum EmptyMode {}

  enum CustomTextMode {
    FAST {
      @Override
      public String toString() {
        return "fast-mode";
      }
    },
  }

  static class EmptyEnumService {

    @ZetaCached(key = "'modes:' + #p0", warmPattern = "modes:*")
    public String load(EmptyMode mode) {
      return String.valueOf(mode);
    }
  }

  static class CustomToStringEnumService {

    @ZetaCached(key = "'modes:' + #p0", warmPattern = "modes:*")
    public String load(CustomTextMode mode) {
      return String.valueOf(mode);
    }
  }

  @Test
  @DisplayName("constant keys, case-folding expressions and non-reversible parameter types fail startup")
  void nonInvertibleAndUnsupportedTypesFailStartup() throws Exception {
    assertThatThrownBy(() ->
      resolver().matches(method(ConstantPrefixKeyService.class, "load", Long.class), ConstantPrefixKeyService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("could not rebuild the argument");

    assertThatThrownBy(() ->
      resolver().matches(method(CaseFoldingKeyService.class, "load", String.class), CaseFoldingKeyService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("could not rebuild the argument");

    assertThatThrownBy(() ->
      resolver().matches(method(AtomicNumberService.class, "load", AtomicInteger.class), AtomicNumberService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("that a key cannot reproduce");

    assertThatThrownBy(() ->
      resolver().matches(method(EmptyEnumService.class, "load", EmptyMode.class), EmptyEnumService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("that a key cannot reproduce");

    assertThatThrownBy(() ->
      resolver().matches(
        method(CustomToStringEnumService.class, "load", CustomTextMode.class),
        CustomToStringEnumService.class
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("that a key cannot reproduce");
  }

  @Test
  @DisplayName("non-canonical numeric suffixes are rejected as misses instead of minting unmatchable keys")
  void nonCanonicalNumericSuffixesAreMisses() throws Exception {
    UserService target = new UserService();
    CacheLoader<String, Object> loader = loader(
      resolver(),
      target,
      method(UserService.class, "load", Long.class),
      "users:*"
    );

    assertThat(loader.load("users:+42")).isNull();
    assertThat(loader.load("users:042")).isNull();
    assertThat(target.calls).hasValue(0);
    assertThat(loader.load("users:42")).isEqualTo("v-42");
    assertThat(target.calls).hasValue(1);
  }

  interface UserPort {
    @ZetaCached(key = "'users:' + #p0", warmPattern = "users:*")
    String load(Long id);
  }

  static class UserPortImpl implements UserPort {

    @Override
    public String load(Long id) {
      return "impl-" + id;
    }
  }

  @Test
  @DisplayName("scanning both an interface and its implementation does not falsely collide on warmPattern")
  void interfaceAndImplementationDoNotCollide() throws Exception {
    PlanResolver resolver = resolver();
    assertThat(resolver.matches(method(UserPort.class, "load", Long.class), UserPort.class)).isTrue();
    assertThat(resolver.matches(method(UserPortImpl.class, "load", Long.class), UserPortImpl.class)).isTrue();
    assertThat(resolver.warmSpecs()).hasSize(1);
  }

  static class PartiallyBrokenWarmService {

    @ZetaCached(key = "'good:' + #p0", warmPattern = "good:*")
    public String good(Long id) {
      return "g-" + id;
    }

    @ZetaCached(key = "'bad:' + #p0 + '-extra'", warmPattern = "bad:*")
    public String bad(Long id) {
      return "b-" + id;
    }
  }

  @Test
  @DisplayName("a failed class scan does not leak earlier warmPattern specifications")
  void failedClassScanDoesNotLeakWarmSpecs() throws Exception {
    PlanResolver resolver = resolver();
    Method good = method(PartiallyBrokenWarmService.class, "good", Long.class);

    assertThatThrownBy(() -> resolver.matches(good, PartiallyBrokenWarmService.class)).isInstanceOf(
      IllegalStateException.class
    );
    assertThat(resolver.warmSpecs()).isEmpty();
  }

  static class BareWildcardWarmService {

    @ZetaCached(key = "#p0", warmPattern = "*")
    public String load(String key) {
      return key;
    }
  }

  static class MiddleWildcardWarmService {

    @ZetaCached(key = "'users:' + #p0 + ':profile'", warmPattern = "users:*:profile")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("invalid warmPattern syntax fails startup with IllegalStateException naming the annotation")
  void invalidWarmPatternSyntaxFailsWithIllegalState() throws Exception {
    assertThatThrownBy(() ->
      resolver().matches(method(BareWildcardWarmService.class, "load", String.class), BareWildcardWarmService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("warmPattern")
      .hasMessageContaining("not a valid pattern");

    assertThatThrownBy(() ->
      resolver().matches(method(MiddleWildcardWarmService.class, "load", String.class), MiddleWildcardWarmService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("warmPattern")
      .hasMessageContaining("not a valid pattern");
  }

  static class RootKeyWarmService {

    @ZetaCached(key = "#root.methodName", warmPattern = "home")
    public String home() {
      return "v";
    }
  }

  static class BeanKeyWarmService {

    @ZetaCached(key = "@prefixBean.prefix() + #p0", warmPattern = "users:*")
    public String load(String id) {
      return id;
    }
  }

  static class PrefixBean {

    public String prefix() {
      return "users:";
    }
  }

  @Test
  @DisplayName("#root and @bean references in a warmPattern key fail startup without instantiating beans")
  void rootAndBeanReferencesInWarmKeyFailStartup() throws Exception {
    assertThatThrownBy(() -> resolver().matches(method(RootKeyWarmService.class, "home"), RootKeyWarmService.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot reference #root or Spring beans in key");

    AtomicBoolean instantiated = new AtomicBoolean();
    DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
    beanFactory.registerBeanDefinition(
      "prefixBean",
      new RootBeanDefinition(PrefixBean.class, () -> {
        instantiated.set(true);
        return new PrefixBean();
      })
    );
    PlanResolver resolverWithFactory = new PlanResolver(beanFactory);

    assertThatThrownBy(() ->
      resolverWithFactory.matches(method(BeanKeyWarmService.class, "load", String.class), BeanKeyWarmService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot reference #root or Spring beans in key");
    assertThat(instantiated).as("rejected @bean key must not instantiate the bean during proxy matching").isFalse();
  }

  static class TrimmingKeyWarmService {

    @ZetaCached(key = "'users:' + #p0.trim()", warmPattern = "users:*")
    public String load(String id) {
      return id;
    }
  }

  static class VarargsWarmService {

    @ZetaCached(key = "'users:' + #p0[0]", warmPattern = "users:*")
    public String load(String... ids) {
      return ids[0];
    }
  }

  static class ExactPatternWithArgService {

    @ZetaCached(key = "'home_banner'", warmPattern = "home_banner")
    public String load(String unused) {
      return "banner";
    }
  }

  @Test
  @DisplayName("trimming keys, varargs methods, and exact patterns with parameters fail startup")
  void trimmingKeyVarargsAndExactWithArgFailStartup() throws Exception {
    assertThatThrownBy(() ->
      resolver().matches(method(TrimmingKeyWarmService.class, "load", String.class), TrimmingKeyWarmService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("could not rebuild the argument");

    assertThatThrownBy(() ->
      resolver().matches(method(VarargsWarmService.class, "load", String[].class), VarargsWarmService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("exactly one non-varargs parameter");

    assertThatThrownBy(() ->
      resolver().matches(
        method(ExactPatternWithArgService.class, "load", String.class),
        ExactPatternWithArgService.class
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("must take no argument");
  }

  enum Region {
    US,
    EU,
  }

  static class MultiScalarWarmService {

    @ZetaCached(key = "'uuid:' + #p0", warmPattern = "uuid:*")
    public String byUuid(UUID id) {
      return "u-" + id;
    }

    @ZetaCached(key = "'date:' + #p0", warmPattern = "date:*")
    public String byDate(LocalDate date) {
      return "d-" + date;
    }

    @ZetaCached(key = "'inst:' + #p0", warmPattern = "inst:*")
    public String byInstant(Instant instant) {
      return "i-" + instant;
    }

    @ZetaCached(key = "'dur:' + #p0", warmPattern = "dur:*")
    public String byDuration(Duration duration) {
      return "t-" + duration;
    }

    @ZetaCached(key = "'dec:' + #p0", warmPattern = "dec:*")
    public String byDecimal(BigDecimal amount) {
      return "m-" + amount;
    }

    @ZetaCached(key = "'big:' + #p0", warmPattern = "big:*")
    public String byBigInt(BigInteger count) {
      return "b-" + count;
    }

    @ZetaCached(key = "'reg:' + #p0", warmPattern = "reg:*")
    public String byRegion(Region region) {
      return "r-" + region;
    }

    @ZetaCached(key = "'opt:' + #p0", warmPattern = "opt:*")
    public Optional<String> byOptional(int id) {
      return id > 0 ? Optional.of("o-" + id) : Optional.empty();
    }
  }

  @Test
  @DisplayName("reversible scalar types decode canonically and Optional returns unwrap cleanly")
  void reversibleScalarTypesAndOptionalUnwrapping() throws Exception {
    MultiScalarWarmService target = new MultiScalarWarmService();
    PlanResolver resolver = resolver();
    assertThat(
      resolver.matches(method(MultiScalarWarmService.class, "byUuid", UUID.class), MultiScalarWarmService.class)
    ).isTrue();

    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    StaticListableBeanFactory beanFactory = new StaticListableBeanFactory(Map.of("target", target));
    new AnnotatedWarmLoader(beanFactory, resolver, policies).bindAll();
    policies.validateAndFreeze();

    // The digits-only spelling of a UUID is its own upper case, so the non-canonical probe below
    // would have been the canonical text again; this one carries hex letters to make it real.
    UUID id = UUID.fromString("12345678-1234-5678-1234-56781234567a");
    assertThat(policies.resolvePattern("uuid:*").loader().load("uuid:" + id)).isEqualTo("u-" + id);
    assertThat(policies.resolvePattern("uuid:*").loader().load("uuid:" + id.toString().toUpperCase())).isNull();
    assertThat(policies.resolvePattern("date:*").loader().load("date:2026-06-15")).isEqualTo("d-2026-06-15");
    assertThat(policies.resolvePattern("inst:*").loader().load("inst:2026-06-15T12:00:00Z")).isEqualTo(
      "i-2026-06-15T12:00:00Z"
    );
    assertThat(policies.resolvePattern("dur:*").loader().load("dur:PT5M")).isEqualTo("t-PT5M");
    assertThat(policies.resolvePattern("dec:*").loader().load("dec:12.50")).isEqualTo("m-12.50");
    assertThat(policies.resolvePattern("big:*").loader().load("big:-9000000000000000000")).isEqualTo(
      "b--9000000000000000000"
    );
    assertThat(policies.resolvePattern("reg:*").loader().load("reg:EU")).isEqualTo("r-EU");
    assertThat(policies.resolvePattern("reg:*").loader().load("reg:UNKNOWN")).isNull();

    CacheLoader<String, Object> optLoader = policies.resolvePattern("opt:*").loader();
    assertThat(optLoader.load("opt:7")).isEqualTo("o-7");
    assertThat(optLoader.load("opt:-1")).isNull();
    assertThat(optLoader.isCacheable("opt:-1", null)).isFalse();
  }

  static class ArgUnlessWarmService {

    @ZetaCached(key = "'u:' + #p0", warmPattern = "u:*", unless = "#p0 == 0")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  static class VetoBean {

    public boolean veto(String value) {
      return "draft".equals(value);
    }
  }

  static class BeanUnlessWarmService {

    @ZetaCached(key = "'u:' + #p0", warmPattern = "u:*", unless = "@vetoBean.veto(#result)")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("warmPattern unless rejects invocation arguments while allowing #result with @bean")
  void warmPatternUnlessAllowsBeanAndResultOnly() throws Exception {
    assertThatThrownBy(() ->
      resolver().matches(method(ArgUnlessWarmService.class, "load", Long.class), ArgUnlessWarmService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("only allows #result in unless");

    BeanUnlessWarmService target = new BeanUnlessWarmService();
    StaticListableBeanFactory beanFactory = new StaticListableBeanFactory(
      Map.of("target", target, "vetoBean", new VetoBean())
    );
    PlanResolver resolver = new PlanResolver(beanFactory);
    assertThat(
      resolver.matches(method(BeanUnlessWarmService.class, "load", String.class), BeanUnlessWarmService.class)
    ).isTrue();

    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    new AnnotatedWarmLoader(beanFactory, resolver, policies).bindAll();
    policies.validateAndFreeze();

    CacheLoader<String, Object> loader = policies.resolvePattern("u:*").loader();
    assertThat(loader.isCacheable("u:draft", "draft")).isFalse();
    assertThat(loader.isCacheable("u:live", "live")).isTrue();
  }

  interface OverridePort {
    @ZetaCached(key = "'p:' + #p0", warmPattern = "p:*")
    String load(String id);
  }

  static class OverridePortImpl implements OverridePort {

    @Override
    @ZetaCached(key = "'p:' + #p0", warmPattern = "p:*", unless = "#result.equals('draft')")
    public String load(String id) {
      return id;
    }
  }

  @Test
  @DisplayName("scanning interface before implementation upgrades WarmSpec so impl overrides take effect")
  void interfaceBeforeImplUpgradesWarmSpecRegardlessOfOrder() throws Exception {
    for (boolean interfaceFirst : new boolean[] { true, false }) {
      PlanResolver resolver = resolver();
      if (interfaceFirst) {
        assertThat(resolver.matches(method(OverridePort.class, "load", String.class), OverridePort.class)).isTrue();
        assertThat(
          resolver.matches(method(OverridePortImpl.class, "load", String.class), OverridePortImpl.class)
        ).isTrue();
      } else {
        assertThat(
          resolver.matches(method(OverridePortImpl.class, "load", String.class), OverridePortImpl.class)
        ).isTrue();
        assertThat(resolver.matches(method(OverridePort.class, "load", String.class), OverridePort.class)).isTrue();
      }
      assertThat(resolver.warmSpecs()).hasSize(1);
      assertThat(resolver.warmSpecs().get(0).beanClass()).isEqualTo(OverridePortImpl.class);

      KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
      StaticListableBeanFactory beanFactory = new StaticListableBeanFactory(Map.of("impl", new OverridePortImpl()));
      new AnnotatedWarmLoader(beanFactory, resolver, policies).bindAll();
      policies.validateAndFreeze();
      CacheLoader<String, Object> loader = policies.resolvePattern("p:*").loader();
      assertThat(loader.isCacheable("p:draft", "draft")).isFalse();
      assertThat(loader.isCacheable("p:live", "live")).isTrue();
    }
  }

  static class ConcreteParentService {

    @ZetaCached(key = "'c:' + #p0", warmPattern = "c:*")
    public String load(Long id) {
      return "parent-" + id;
    }
  }

  static class ConcreteChildService extends ConcreteParentService {

    @Override
    public String load(Long id) {
      return "child-" + id;
    }
  }

  @Test
  @DisplayName("two concrete subclasses claiming one warmPattern conflict regardless of scan order")
  void concreteParentAndChildCollideRegardlessOfOrder() throws Exception {
    PlanResolver parentFirst = resolver();
    assertThat(
      parentFirst.matches(method(ConcreteParentService.class, "load", Long.class), ConcreteParentService.class)
    ).isTrue();
    assertThatThrownBy(() ->
      parentFirst.matches(method(ConcreteChildService.class, "load", Long.class), ConcreteChildService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("keep one loader per pattern");

    PlanResolver childFirst = resolver();
    assertThat(
      childFirst.matches(method(ConcreteChildService.class, "load", Long.class), ConcreteChildService.class)
    ).isTrue();
    assertThatThrownBy(() ->
      childFirst.matches(method(ConcreteParentService.class, "load", Long.class), ConcreteParentService.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("keep one loader per pattern");
  }

  abstract static class AbstractEntityService<ID> {

    @ZetaCached(key = "'ent:' + #p0", warmPattern = "ent:*")
    public String load(ID id) {
      return "ent-" + id;
    }
  }

  static class LongEntityService extends AbstractEntityService<Long> {}

  @Test
  @DisplayName("a generic abstract superclass resolves its concrete specialization's parameter type")
  void genericSuperclassResolvesSpecializedParameterType() throws Exception {
    LongEntityService target = new LongEntityService();
    CacheLoader<String, Object> loader = loader(
      resolver(),
      target,
      AbstractEntityService.class.getDeclaredMethod("load", Object.class),
      "ent:*"
    );

    assertThat(loader.load("ent:99")).isEqualTo("ent-99");
    assertThat(loader.load("ent:not-a-long")).isNull();
  }
}
