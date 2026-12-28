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

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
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
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

@ZetaUnitTest
class AnnotatedWarmLoaderTest {

  private static PlanResolver resolver() {
    return new PlanResolver(null);
  }

  private static Method method(Class<?> type, String name, Class<?>... params) throws Exception {
    return type.getMethod(name, params);
  }

  private static KeyPolicyStore bind(PlanResolver resolver, Map<String, Object> beans) {
    KeyPolicyStore store = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
    new AnnotatedWarmLoader(
      new StaticListableBeanFactory(beans),
      resolver,
      DefaultKeyPolicyRegistry.create(store)
    ).bindAll();
    store.validateAndFreeze();
    return store;
  }

  private static CacheLoader<Object> loader(PlanResolver resolver, Object target, Method read, String pattern) {
    assertThat(resolver.matches(read, target.getClass())).isTrue();
    CacheLoader<Object> loader = bind(resolver, Map.of("target", target)).resolvePattern(pattern).loader();
    assertThat(loader).as("the annotation declared this pattern's loader").isNotNull();
    return loader;
  }

  static class UserService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'users:' + #p0", pattern = "users:*")
    public String load(Long id) {
      calls.incrementAndGet();
      return "v-" + id;
    }
  }

  @Test
  void prefixPatternRebuildsTheArgumentAndRejectsNonCanonicalSuffixes() throws Exception {
    UserService target = new UserService();
    CacheLoader<Object> loader = loader(resolver(), target, method(UserService.class, "load", Long.class), "users:*");

    assertThat(loader.load("orders:42")).as("another family is a miss").isNull();
    assertThat(loader.load("users:not-a-number")).as("unparsable suffix is a miss").isNull();
    assertThat(loader.load("users:+42")).isNull();
    assertThat(loader.load("users:042")).isNull();
    assertThat(target.calls).hasValue(0);

    assertThat(loader.load("users:42")).isEqualTo("v-42");
    assertThat(target.calls).hasValue(1);
  }

  static class BannerService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(key = "'home_banner'", pattern = "home_banner")
    public String banner() {
      calls.incrementAndGet();
      return "banner-v1";
    }
  }

  @Test
  void exactPatternLoadsOnlyItsKey() throws Exception {
    BannerService target = new BannerService();
    CacheLoader<Object> loader = loader(resolver(), target, method(BannerService.class, "banner"), "home_banner");

    assertThat(loader.load("home_banner")).isEqualTo("banner-v1");
    assertThat(loader.load("home_banner:2")).isNull();
    assertThat(target.calls).hasValue(1);
  }

  static class StaticTtlWarmService {

    @ZetaCached(key = "'users:' + #p0", pattern = "users:*", hardTtl = "5m", softTtl = "30s")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  @Test
  void warmPatternRegistersTheStaticAnnotationTtl() throws Exception {
    PlanResolver resolver = resolver();
    assertThat(
      resolver.matches(method(StaticTtlWarmService.class, "load", Long.class), StaticTtlWarmService.class)
    ).isTrue();
    KeyPolicyStore policies = bind(resolver, Map.of("target", new StaticTtlWarmService()));

    assertThat(policies.resolveTtl("users:7")).isEqualTo(Ttl.of(Duration.ofMinutes(5), Duration.ofSeconds(30)));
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

  static class AppendingService {

    @ZetaCached(key = "'users:' + #p0 + '-v2'", pattern = "users:*")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  static class ConditionalService {

    @ZetaCached(key = "'users:' + #p0", pattern = "users:*", condition = "#p0 != null")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  static class TwoParameterService {

    @ZetaCached(key = "'users:' + #p0", pattern = "users:*")
    public String load(Long id, String tenant) {
      return "v-" + id;
    }
  }

  static class ConstantPrefixKeyService {

    @ZetaCached(key = "'users:7'", pattern = "users:*")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  static class CaseFoldingKeyService {

    @ZetaCached(key = "'users:' + #p0.toLowerCase()", pattern = "users:*")
    public String load(String name) {
      return name;
    }
  }

  static class TrimmingKeyWarmService {

    @ZetaCached(key = "'users:' + #p0.trim()", pattern = "users:*")
    public String load(String id) {
      return id;
    }
  }

  static class AtomicNumberService {

    @ZetaCached(key = "'users:' + #p0", pattern = "users:*")
    public String load(AtomicInteger id) {
      return "v-" + id;
    }
  }

  static class EmptyEnumService {

    @ZetaCached(key = "'modes:' + #p0", pattern = "modes:*")
    public String load(EmptyMode mode) {
      return String.valueOf(mode);
    }
  }

  static class CustomToStringEnumService {

    @ZetaCached(key = "'modes:' + #p0", pattern = "modes:*")
    public String load(CustomTextMode mode) {
      return String.valueOf(mode);
    }
  }

  static class BareWildcardWarmService {

    @ZetaCached(key = "#p0", pattern = "*")
    public String load(String key) {
      return key;
    }
  }

  static class MiddleWildcardWarmService {

    @ZetaCached(key = "'users:' + #p0 + ':profile'", pattern = "users:*:profile")
    public String load(String id) {
      return id;
    }
  }

  static class VarargsWarmService {

    @ZetaCached(key = "'users:' + #p0[0]", pattern = "users:*")
    public String load(String... ids) {
      return ids[0];
    }
  }

  static class ExactPatternWithArgService {

    @ZetaCached(key = "'home_banner'", pattern = "home_banner")
    public String load(String unused) {
      return "banner";
    }
  }

  static class ArgUnlessWarmService {

    @ZetaCached(key = "'u:' + #p0", pattern = "u:*", unless = "#p0 == 0")
    public String load(Long id) {
      return "v-" + id;
    }
  }

  static class RootKeyWarmService {

    @ZetaCached(key = "#root.methodName", pattern = "home")
    public String home() {
      return "v";
    }
  }

  static Stream<Arguments> invalidWarmDeclarations() {
    return Stream.of(
      Arguments.of(AppendingService.class, "load", new Class<?>[] { Long.class }, "could not rebuild the argument"),
      Arguments.of(
        ConstantPrefixKeyService.class,
        "load",
        new Class<?>[] { Long.class },
        "could not rebuild the argument"
      ),
      Arguments.of(
        CaseFoldingKeyService.class,
        "load",
        new Class<?>[] { String.class },
        "could not rebuild the argument"
      ),
      Arguments.of(
        TrimmingKeyWarmService.class,
        "load",
        new Class<?>[] { String.class },
        "could not rebuild the argument"
      ),
      Arguments.of(ConditionalService.class, "load", new Class<?>[] { Long.class }, "cannot combine with condition"),
      Arguments.of(
        TwoParameterService.class,
        "load",
        new Class<?>[] { Long.class, String.class },
        "exactly one non-varargs parameter"
      ),
      Arguments.of(
        VarargsWarmService.class,
        "load",
        new Class<?>[] { String[].class },
        "exactly one non-varargs parameter"
      ),
      Arguments.of(ExactPatternWithArgService.class, "load", new Class<?>[] { String.class }, "must take no argument"),
      Arguments.of(
        AtomicNumberService.class,
        "load",
        new Class<?>[] { AtomicInteger.class },
        "that a key cannot reproduce"
      ),
      Arguments.of(EmptyEnumService.class, "load", new Class<?>[] { EmptyMode.class }, "that a key cannot reproduce"),
      Arguments.of(
        CustomToStringEnumService.class,
        "load",
        new Class<?>[] { CustomTextMode.class },
        "that a key cannot reproduce"
      ),
      Arguments.of(BareWildcardWarmService.class, "load", new Class<?>[] { String.class }, "not a valid pattern"),
      Arguments.of(MiddleWildcardWarmService.class, "load", new Class<?>[] { String.class }, "not a valid pattern"),
      Arguments.of(RootKeyWarmService.class, "home", new Class<?>[0], "cannot reference #root or Spring beans in key"),
      Arguments.of(ArgUnlessWarmService.class, "load", new Class<?>[] { Long.class }, "only allows #result in unless")
    );
  }

  @ParameterizedTest
  @MethodSource("invalidWarmDeclarations")
  void invalidWarmDeclarationFailsStartup(
    Class<?> type,
    String name,
    Class<?>[] params,
    String fragment
  ) throws Exception {
    Method read = method(type, name, params);
    assertThatThrownBy(() -> resolver().matches(read, type))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining(fragment);
  }

  static class DuplicateOne {

    @ZetaCached(key = "'users:' + #p0", pattern = "users:*")
    public String load(Long id) {
      return "a-" + id;
    }
  }

  static class DuplicateTwo {

    @ZetaCached(key = "'users:' + #p0", pattern = "users:*")
    public String load(Long id) {
      return "b-" + id;
    }
  }

  @Test
  void oneLoaderPerPattern() throws Exception {
    PlanResolver resolver = resolver();
    assertThat(resolver.matches(method(DuplicateOne.class, "load", Long.class), DuplicateOne.class)).isTrue();
    assertThatThrownBy(() -> resolver.matches(method(DuplicateTwo.class, "load", Long.class), DuplicateTwo.class))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("keep one loader per pattern");
  }

  static class VetoingService {

    @ZetaCached(key = "'flags:' + #p0", pattern = "flags:*", unless = "#result == null")
    public String flag(String name) {
      return name;
    }
  }

  @Test
  void resultOnlyUnlessVetoes() throws Exception {
    CacheLoader<Object> loader = loader(
      resolver(),
      new VetoingService(),
      method(VetoingService.class, "flag", String.class),
      "flags:*"
    );

    assertThat(loader.load("flags:beta")).isEqualTo("beta");
    assertThat(loader.isCacheable("flags:beta", "beta")).isTrue();
    assertThat(loader.isCacheable("flags:beta", null)).isFalse();
  }

  interface UserPort {
    @ZetaCached(key = "'users:' + #p0", pattern = "users:*")
    String load(Long id);
  }

  static class UserPortImpl implements UserPort {

    @Override
    public String load(Long id) {
      return "impl-" + id;
    }
  }

  @Test
  void interfaceAndImplementationDoNotCollide() throws Exception {
    PlanResolver resolver = resolver();
    assertThat(resolver.matches(method(UserPort.class, "load", Long.class), UserPort.class)).isTrue();
    assertThat(resolver.matches(method(UserPortImpl.class, "load", Long.class), UserPortImpl.class)).isTrue();
    assertThat(resolver.warmSpecs()).hasSize(1);
  }

  static class PartiallyBrokenWarmService {

    @ZetaCached(key = "'good:' + #p0", pattern = "good:*")
    public String good(Long id) {
      return "g-" + id;
    }

    @ZetaCached(key = "'bad:' + #p0 + '-extra'", pattern = "bad:*")
    public String bad(Long id) {
      return "b-" + id;
    }
  }

  @Test
  void failedClassScanDoesNotLeakWarmSpecs() throws Exception {
    PlanResolver resolver = resolver();
    Method good = method(PartiallyBrokenWarmService.class, "good", Long.class);

    assertThatThrownBy(() -> resolver.matches(good, PartiallyBrokenWarmService.class)).isInstanceOf(
      IllegalStateException.class
    );
    assertThat(resolver.warmSpecs()).isEmpty();
  }

  static class BeanKeyWarmService {

    @ZetaCached(key = "@prefixBean.prefix() + #p0", pattern = "users:*")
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
  void beanReferenceInWarmKeyFailsWithoutInstantiatingBean() throws Exception {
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
    assertThat(instantiated).isFalse();
  }

  enum Region {
    US,
    EU,
  }

  static class MultiScalarWarmService {

    @ZetaCached(key = "'uuid:' + #p0", pattern = "uuid:*")
    public String byUuid(UUID id) {
      return "u-" + id;
    }

    @ZetaCached(key = "'date:' + #p0", pattern = "date:*")
    public String byDate(LocalDate date) {
      return "d-" + date;
    }

    @ZetaCached(key = "'inst:' + #p0", pattern = "inst:*")
    public String byInstant(Instant instant) {
      return "i-" + instant;
    }

    @ZetaCached(key = "'dur:' + #p0", pattern = "dur:*")
    public String byDuration(Duration duration) {
      return "t-" + duration;
    }

    @ZetaCached(key = "'dec:' + #p0", pattern = "dec:*")
    public String byDecimal(BigDecimal amount) {
      return "m-" + amount;
    }

    @ZetaCached(key = "'big:' + #p0", pattern = "big:*")
    public String byBigInt(BigInteger count) {
      return "b-" + count;
    }

    @ZetaCached(key = "'reg:' + #p0", pattern = "reg:*")
    public String byRegion(Region region) {
      return "r-" + region;
    }

    @ZetaCached(key = "'opt:' + #p0", pattern = "opt:*")
    public Optional<String> byOptional(int id) {
      return id > 0 ? Optional.of("o-" + id) : Optional.empty();
    }
  }

  @Test
  void reversibleScalarTypesAndOptionalUnwrapping() throws Exception {
    PlanResolver resolver = resolver();
    assertThat(
      resolver.matches(method(MultiScalarWarmService.class, "byUuid", UUID.class), MultiScalarWarmService.class)
    ).isTrue();
    KeyPolicyStore policies = bind(resolver, Map.of("target", new MultiScalarWarmService()));

    // Non-digits hex letters distinguish canonical lowercase UUID spelling from uppercase input.
    UUID id = UUID.fromString("12345678-1234-5678-1234-56781234567a");
    assertThat(
      policies
        .resolvePattern("uuid:*")
        .loader()
        .load("uuid:" + id)
    ).isEqualTo("u-" + id);
    assertThat(
      policies
        .resolvePattern("uuid:*")
        .loader()
        .load("uuid:" + id.toString().toUpperCase())
    ).isNull();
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

    CacheLoader<Object> optLoader = policies.resolvePattern("opt:*").loader();
    assertThat(optLoader.load("opt:7")).isEqualTo("o-7");
    assertThat(optLoader.load("opt:-1")).isNull();
    assertThat(optLoader.isCacheable("opt:-1", null)).isFalse();
  }

  static class VetoBean {

    public boolean veto(String value) {
      return "draft".equals(value);
    }
  }

  static class BeanUnlessWarmService {

    @ZetaCached(key = "'u:' + #p0", pattern = "u:*", unless = "@vetoBean.veto(#result)")
    public String load(String id) {
      return id;
    }
  }

  @Test
  void warmPatternUnlessAllowsBeanAndResultOnly() throws Exception {
    Map<String, Object> beans = Map.of("target", new BeanUnlessWarmService(), "vetoBean", new VetoBean());
    StaticListableBeanFactory beanFactory = new StaticListableBeanFactory(beans);
    PlanResolver resolver = new PlanResolver(beanFactory);
    assertThat(
      resolver.matches(method(BeanUnlessWarmService.class, "load", String.class), BeanUnlessWarmService.class)
    ).isTrue();
    KeyPolicyStore policies = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    new AnnotatedWarmLoader(beanFactory, resolver, registry).bindAll();
    policies.validateAndFreeze();

    CacheLoader<Object> loader = policies.resolvePattern("u:*").loader();
    assertThat(loader.isCacheable("u:draft", "draft")).isFalse();
    assertThat(loader.isCacheable("u:live", "live")).isTrue();
  }

  interface OverridePort {
    @ZetaCached(key = "'p:' + #p0", pattern = "p:*")
    String load(String id);
  }

  static class OverridePortImpl implements OverridePort {

    @Override
    @ZetaCached(key = "'p:' + #p0", pattern = "p:*", unless = "#result.equals('draft')")
    public String load(String id) {
      return id;
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void interfaceBeforeImplUpgradesWarmSpecRegardlessOfOrder(boolean interfaceFirst) throws Exception {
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

    CacheLoader<Object> loader = bind(resolver, Map.of("impl", new OverridePortImpl())).resolvePattern("p:*").loader();
    assertThat(loader.isCacheable("p:draft", "draft")).isFalse();
    assertThat(loader.isCacheable("p:live", "live")).isTrue();
  }

  static class ConcreteParentService {

    @ZetaCached(key = "'c:' + #p0", pattern = "c:*")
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

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void concreteParentAndChildCollideRegardlessOfOrder(boolean parentFirst) throws Exception {
    PlanResolver resolver = resolver();
    Class<?> first = parentFirst ? ConcreteParentService.class : ConcreteChildService.class;
    Class<?> second = parentFirst ? ConcreteChildService.class : ConcreteParentService.class;

    assertThat(resolver.matches(method(first, "load", Long.class), first)).isTrue();
    assertThatThrownBy(() -> resolver.matches(method(second, "load", Long.class), second))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("keep one loader per pattern");
  }

  abstract static class AbstractEntityService<ID> {

    @ZetaCached(key = "'ent:' + #p0", pattern = "ent:*")
    public String load(ID id) {
      return "ent-" + id;
    }
  }

  static class LongEntityService extends AbstractEntityService<Long> {}

  @Test
  void genericSuperclassResolvesSpecializedParameterType() throws Exception {
    CacheLoader<Object> loader = loader(
      resolver(),
      new LongEntityService(),
      AbstractEntityService.class.getMethod("load", Object.class),
      "ent:*"
    );

    assertThat(loader.load("ent:99")).isEqualTo("ent-99");
    assertThat(loader.load("ent:not-a-long")).isNull();
  }
}
