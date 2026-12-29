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
import io.github.hyshmily.zeta.annotation.support.CompiledExpression;
import io.github.hyshmily.zeta.annotation.support.ParameterBindings;
import io.github.hyshmily.zeta.annotation.support.ZetaEvaluationContext;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.KeyDecoder;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.expression.spel.standard.SpelExpressionParser;

/** Covers the 4 legal {@link ZetaCached} shapes, {@link KeyDecoder} lifecycle, pure conditions, and concat folding. */
@ZetaUnitTest
class CompositeKeyWarmLoaderTest {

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

  static class CatalogService {

    final AtomicInteger calls = new AtomicInteger();

    @ZetaCached(pattern = "catalog:{categoryId}:{page}", condition = "#categoryId > 0 && #page >= 0")
    public String listProducts(Long categoryId, int page) {
      calls.incrementAndGet();
      return "cat=" + categoryId + ",page=" + page;
    }

    @ZetaCached(pattern = "rev:{page}:{categoryId}")
    public String reversed(Long categoryId, int page) {
      return categoryId + ":" + page;
    }

    @ZetaCached(pattern = "pos:{0}:{1}")
    public String positional(Long categoryId, int page) {
      return categoryId + "/" + page;
    }

    @ZetaCached(pattern = "items:{result}:{page}")
    public String paramNamedResult(String result, int page) {
      return result + "#" + page;
    }

    @ZetaCached(pattern = "users:{id}:profile")
    public String profile(Long id) {
      return "prof-" + id;
    }
  }

  @Test
  void unifiedTemplatesBindMultiArgReorderedPositionalResultNamedAndPureCondition() throws Exception {
    PlanResolver resolver = new PlanResolver(null);
    assertThat(
      resolver.matches(CatalogService.class.getMethod("listProducts", Long.class, int.class), CatalogService.class)
    ).isTrue();
    CatalogService target = new CatalogService();
    KeyPolicyStore store = bind(resolver, Map.of("catalog", target));

    CacheLoader<Object> listLoader = store.resolvePattern("catalog:{0}:{1}").loader();
    assertThat(listLoader.load("catalog:42:3")).isEqualTo("cat=42,page=3");
    assertThat(listLoader.load("catalog:0:3")).isNull();
    assertThat(listLoader.load("catalog:42:-1")).isNull();
    assertThat(listLoader.load("catalog:042:3")).isNull();
    assertThat(target.calls).hasValue(1);

    assertThat(store.resolvePattern("rev:{0}:{1}").loader().load("rev:2:99")).isEqualTo("99:2");
    assertThat(store.resolvePattern("pos:{0}:{1}").loader().load("pos:7:5")).isEqualTo("7/5");
    assertThat(store.resolvePattern("items:{0}:{1}").loader().load("items:a:b:4")).isEqualTo("a:b#4");
    assertThat(store.resolvePattern("users:{0}:profile").loader().load("users:12:profile")).isEqualTo("prof-12");
  }

  static class PipeDecoder implements KeyDecoder {

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      if (!key.startsWith("orders:") || key.endsWith(":skip")) {
        return null;
      }
      String body = key.substring("orders:".length());
      int split = body.lastIndexOf(':');
      return split > 0 && split < body.length() - 1
        ? new Object[] { body.substring(0, split), body.substring(split + 1) }
        : null;
    }
  }

  static class SearchDecoder implements KeyDecoder {

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      if (!key.startsWith("search:")) {
        return null;
      }
      String[] parts = key.substring("search:".length()).split("/", 2);
      return parts.length == 2 ? new Object[] { parts[0], parts[1] } : null;
    }
  }

  static class VarargsDecoder implements KeyDecoder {

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      return key.startsWith("var:") ? key.substring("var:".length()).split(":") : null;
    }
  }

  static class BadLengthDecoder implements KeyDecoder {

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      return new Object[] { "only-one" };
    }
  }

  static class NullPrimitiveDecoder implements KeyDecoder {

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      return new Object[] { "acme", null };
    }
  }

  static class WrongTypeDecoder implements KeyDecoder {

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      return new Object[] { "acme", "not-an-int" };
    }
  }

  static class DecoderService {

    @ZetaCached(pattern = "orders:{tenant}:{orderId}", decoder = PipeDecoder.class)
    public String order(String tenant, String orderId) {
      return tenant + "/" + orderId;
    }

    @ZetaCached(key = "'search:' + #p0 + '/' + #p1", pattern = "search:{}/{}", decoder = SearchDecoder.class)
    public String search(String tenant, String query) {
      return tenant + "?" + query;
    }

    @ZetaCached(key = "'var:' + #p0[0]", pattern = "var:*", decoder = VarargsDecoder.class)
    public String varargs(String... parts) {
      return String.join("-", parts);
    }

    @ZetaCached(pattern = "badlen:{a}:{b}", decoder = BadLengthDecoder.class)
    public String badLength(String a, String b) {
      return a + b;
    }

    @ZetaCached(pattern = "nullprim:{a}:{b}", decoder = NullPrimitiveDecoder.class)
    public String nullPrim(String a, int b) {
      return a + b;
    }

    @ZetaCached(pattern = "wrongtype:{a}:{b}", decoder = WrongTypeDecoder.class)
    public String wrongType(String a, int b) {
      return a + b;
    }
  }

  @Test
  void decoderShapesCoverForwardTemplateSpelVarargsAndContractFailures() throws Exception {
    HotKeyCache cache = mock(HotKeyCache.class);
    AtomicReference<String> lastKey = new AtomicReference<>();
    when(cache.get(anyString(), any(CacheLoader.class), any(GetPolicy.class), any())).thenAnswer(inv -> {
      lastKey.set(inv.getArgument(0));
      return ((CacheLoader<Object>) inv.getArgument(1)).load(inv.getArgument(0));
    });
    PlanResolver resolver = new PlanResolver(null);
    try (AnnotationHarness harness = AnnotationHarness.create(mock(Zeta.class), cache, resolver)) {
      DecoderService proxy = harness.proxy(new DecoderService());
      assertThat(proxy.order("acme", "o1")).isEqualTo("acme/o1");
      assertThat(lastKey.get()).isEqualTo("orders:acme:o1");
      assertThat(proxy.search("eu", "shoes")).isEqualTo("eu?shoes");
      assertThat(lastKey.get()).isEqualTo("search:eu/shoes");
    }

    KeyPolicyStore store = bind(resolver, Map.of("dec", new DecoderService()));
    assertThat(store.resolvePattern("orders:{0}:{1}").loader().load("orders:acme:sub:o1")).isEqualTo("acme:sub/o1");
    assertThat(store.resolvePattern("orders:{0}:{1}").loader().load("orders:acme:skip")).isNull();
    assertThat(store.resolvePattern("search:{0}/{1}").loader().load("search:eu/shoes")).isEqualTo("eu?shoes");
    assertThat(store.resolvePattern("var:*").loader().load("var:a:b:c")).isEqualTo("a-b-c");

    assertThatThrownBy(() -> store.resolvePattern("badlen:{0}:{1}").loader().load("badlen:x:y"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("returned 1 argument(s), expected 2");
    assertThatThrownBy(() -> store.resolvePattern("nullprim:{0}:{1}").loader().load("nullprim:x:1"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("returned null for primitive parameter 1");
    assertThatThrownBy(() -> store.resolvePattern("wrongtype:{0}:{1}").loader().load("wrongtype:x:1"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("java.lang.String for parameter 1");
  }

  interface CustomOrderDecoder extends KeyDecoder {}

  static class InterfaceDecoderService {

    @ZetaCached(pattern = "iface:{tenant}:{id}", decoder = CustomOrderDecoder.class)
    public String load(String tenant, String id) {
      return tenant + ":" + id;
    }
  }

  static class LazyDecoderBean implements KeyDecoder {

    final String tag;

    LazyDecoderBean(String tag) {
      this.tag = tag;
    }

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      if (!key.startsWith("lazy:")) {
        return null;
      }
      int split = key.lastIndexOf(':');
      return split >= 5 ? new Object[] { tag, key.substring(split + 1) } : null;
    }
  }

  static class LazyDecoderService {

    @ZetaCached(pattern = "lazy:{tag}:{id}", decoder = LazyDecoderBean.class)
    public String load(String tag, String id) {
      return tag + "=" + id;
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class DecoderBeanConfig {

    @Bean
    CustomOrderDecoder orderDecoder() {
      return key -> key.startsWith("iface:") ? key.substring("iface:".length()).split(":", 2) : null;
    }

    @Bean
    @Lazy
    LazyDecoderBean lazyDecoderBean() {
      return new LazyDecoderBean("from-bean");
    }

    @Bean
    InterfaceDecoderService interfaceDecoderService() {
      return new InterfaceDecoderService();
    }

    @Bean
    LazyDecoderService lazyDecoderService() {
      return new LazyDecoderService();
    }
  }

  @Test
  void resolvesInterfaceTypedAndLazyKeyDecoderSpringBeans() throws Exception {
    try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext(DecoderBeanConfig.class)) {
      PlanResolver resolver = new PlanResolver(ctx.getBeanFactory());
      assertThat(
        resolver.matches(
          InterfaceDecoderService.class.getMethod("load", String.class, String.class),
          InterfaceDecoderService.class
        )
      ).isTrue();
      assertThat(
        resolver.matches(
          LazyDecoderService.class.getMethod("load", String.class, String.class),
          LazyDecoderService.class
        )
      ).isTrue();

      KeyPolicyStore store = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
      new AnnotatedWarmLoader(ctx.getBeanFactory(), resolver, DefaultKeyPolicyRegistry.create(store)).bindAll();
      store.validateAndFreeze();

      assertThat(store.resolvePattern("iface:{0}:{1}").loader().load("iface:acme:7")).isEqualTo("acme:7");
      assertThat(store.resolvePattern("lazy:{0}:{1}").loader().load("lazy:ignored:9")).isEqualTo("from-bean=9");
    }
  }

  static class DuplicateNameOne {

    @ZetaCached(pattern = "dup:{a}:{b}")
    public String load(Long a, int b) {
      return a + ":" + b;
    }
  }

  static class DuplicateNameTwo {

    @ZetaCached(pattern = "dup:{0}:{1}")
    public String load(Long a, int b) {
      return a + ":" + b;
    }
  }

  static class DuplicateCollapsedOne {

    @ZetaCached(pattern = "u:{id}")
    public String load(Long id) {
      return String.valueOf(id);
    }
  }

  static class DuplicateCollapsedTwo {

    @ZetaCached(key = "'u:' + #id", pattern = "u:*", decoder = PipeDecoder.class)
    public String load(Long id) {
      return String.valueOf(id);
    }
  }

  static class RawDecoderInterfaceService {

    @ZetaCached(pattern = "x:{a}:{b}", decoder = KeyDecoder.class)
    public String load(String a, String b) {
      return a + b;
    }
  }

  static class DecoderWithoutPatternService {

    @ZetaCached(key = "'x:' + #a", decoder = PipeDecoder.class)
    public String load(String a) {
      return a;
    }
  }

  static class DecoderOnExactService {

    @ZetaCached(pattern = "home_banner", decoder = PipeDecoder.class)
    public String load() {
      return "v";
    }
  }

  static class AnonymousSlotWithoutDecoderService {

    @ZetaCached(pattern = "x:{}:{}")
    public String load(String a, String b) {
      return a + b;
    }
  }

  static class DuplicateSlotParamService {

    @ZetaCached(pattern = "x:{0}:{0}")
    public String load(Long a, int b) {
      return a + ":" + b;
    }
  }

  static class WildcardZeroArgDecoderService {

    @ZetaCached(pattern = "search:*", decoder = SearchDecoder.class)
    public String load() {
      return "v";
    }
  }

  static class WildcardOneArgDecoderService {

    @ZetaCached(pattern = "search:*", decoder = SearchDecoder.class)
    public String load(String q) {
      return q;
    }
  }

  static class TemplateVarargsDecoderService {

    @ZetaCached(pattern = "items:{ids}", decoder = VarargsDecoder.class)
    public String load(String... ids) {
      return String.join(",", ids);
    }
  }

  static class TemplateContainerDecoderService {

    @ZetaCached(pattern = "items:{ids}:{page}", decoder = PipeDecoder.class)
    public String load(java.util.List<String> ids, int page) {
      return ids + ":" + page;
    }
  }

  static Stream<Arguments> invalidCompositeDeclarations() {
    return Stream.of(
      Arguments.of(
        RawDecoderInterfaceService.class,
        "load",
        new Class<?>[] { String.class, String.class },
        "KeyDecoder.class"
      ),
      Arguments.of(
        DecoderWithoutPatternService.class,
        "load",
        new Class<?>[] { String.class },
        "decoder without pattern"
      ),
      Arguments.of(DecoderOnExactService.class, "load", new Class<?>[0], "takes no decoder"),
      Arguments.of(
        AnonymousSlotWithoutDecoderService.class,
        "load",
        new Class<?>[] { String.class, String.class },
        "anonymous slot"
      ),
      Arguments.of(DuplicateSlotParamService.class, "load", new Class<?>[] { Long.class, int.class }, "more than once"),
      Arguments.of(WildcardZeroArgDecoderService.class, "load", new Class<?>[0], "wildcard"),
      Arguments.of(WildcardOneArgDecoderService.class, "load", new Class<?>[] { String.class }, "wildcard"),
      Arguments.of(TemplateVarargsDecoderService.class, "load", new Class<?>[] { String[].class }, "varargs"),
      Arguments.of(
        TemplateContainerDecoderService.class,
        "load",
        new Class<?>[] { java.util.List.class, int.class },
        "container"
      )
    );
  }

  @ParameterizedTest
  @MethodSource("invalidCompositeDeclarations")
  void rejectsInvalidCompositeAndDecoderDeclarations(
    Class<?> type,
    String name,
    Class<?>[] params,
    String fragment
  ) throws Exception {
    Method read = type.getMethod(name, params);
    assertThatThrownBy(() -> new PlanResolver(null).matches(read, type))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining(fragment);
  }

  @Test
  void rejectsDuplicateCanonicalPatternsAcrossTemplatesAndCollapsedPrefixes() throws Exception {
    PlanResolver templates = new PlanResolver(null);
    assertThat(
      templates.matches(DuplicateNameOne.class.getMethod("load", Long.class, int.class), DuplicateNameOne.class)
    ).isTrue();
    assertThatThrownBy(() ->
      templates.matches(DuplicateNameTwo.class.getMethod("load", Long.class, int.class), DuplicateNameTwo.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("keep one loader per pattern");

    PlanResolver collapsed = new PlanResolver(null);
    assertThat(
      collapsed.matches(DuplicateCollapsedOne.class.getMethod("load", Long.class), DuplicateCollapsedOne.class)
    ).isTrue();
    assertThatThrownBy(() ->
      collapsed.matches(DuplicateCollapsedTwo.class.getMethod("load", Long.class), DuplicateCollapsedTwo.class)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("keep one loader per pattern");
  }

  @Test
  void rejectsAmbiguousAndMissingDecoderBeansAtBindTime() throws Exception {
    PlanResolver resolver = new PlanResolver(null);
    assertThat(
      resolver.matches(
        InterfaceDecoderService.class.getMethod("load", String.class, String.class),
        InterfaceDecoderService.class
      )
    ).isTrue();

    DefaultListableBeanFactory missingFactory = new DefaultListableBeanFactory();
    missingFactory.registerSingleton("svc", new InterfaceDecoderService());
    assertThatThrownBy(() ->
      new AnnotatedWarmLoader(
        missingFactory,
        resolver,
        DefaultKeyPolicyRegistry.create(new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties()))
      ).bindAll()
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("neither a Spring bean nor a concrete");

    DefaultListableBeanFactory ambiguousFactory = new DefaultListableBeanFactory();
    ambiguousFactory.registerSingleton("svc", new InterfaceDecoderService());
    ambiguousFactory.registerBeanDefinition("d1", new RootBeanDefinition(CustomOrderDecoder.class, () -> key -> null));
    ambiguousFactory.registerBeanDefinition("d2", new RootBeanDefinition(CustomOrderDecoder.class, () -> key -> null));
    assertThatThrownBy(() ->
      new AnnotatedWarmLoader(
        ambiguousFactory,
        resolver,
        DefaultKeyPolicyRegistry.create(new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties()))
      ).bindAll()
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("multiple KeyDecoder beans");
  }

  @SuppressWarnings("unused")
  public String arithOrConcat(int a, int b) {
    return a + ":" + b;
  }

  @Test
  void concatTemplateFoldsStringChainsAndLeavesArithmeticOnSpel() throws Exception {
    Method method = CompositeKeyWarmLoaderTest.class.getMethod("arithOrConcat", int.class, int.class);
    ParameterBindings bindings = ParameterBindings.of(CompositeKeyWarmLoaderTest.class, method, null);
    SpelExpressionParser parser = new SpelExpressionParser();
    ZetaEvaluationContext.ExpressionSupport support = ZetaEvaluationContext.ExpressionSupport.defaults();

    CompiledExpression concat = CompiledExpression.of(
      "':k' + #p0 + ':' + #p1",
      parser,
      support.emptyContext(),
      "cache key",
      method,
      bindings,
      false,
      false
    );
    assertThat(concat.concatTemplate(method, bindings)).isNotNull();
    CachePlan.Key concatKey = CachePlan.Key.of(method, concat, bindings, "cache key", null);
    assertThat(concatKey.resolve(new Object[] { 2, 3 }, null)).isEqualTo(":k2:3");
    assertThatThrownBy(() -> concatKey.resolve(new Object[] { null, 3 }, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("resolved to null");

    CompiledExpression arithmeticFirst = CompiledExpression.of(
      "#p0 + #p1 + ':k'",
      parser,
      support.emptyContext(),
      "cache key",
      method,
      bindings,
      false,
      false
    );
    assertThat(arithmeticFirst.concatTemplate(method, bindings)).isNull();
    CachePlan.Key arithKey = CachePlan.Key.of(method, arithmeticFirst, bindings, "cache key", null);
    ZetaEvaluationContext ctx = ZetaEvaluationContext.create(
      null,
      CompositeKeyWarmLoaderTest.class,
      method,
      new Object[] { 2, 3 },
      bindings,
      support,
      false
    );
    assertThat(arithKey.resolve(new Object[] { 2, 3 }, ctx)).isEqualTo("5:k");
  }

  @SuppressWarnings("unused")
  public String joinStrings(String a, String b) {
    return a + b;
  }

  @Test
  void concatTemplateWithKeyPrefixStillRejectsBlankArgs() throws Exception {
    Method method = CompositeKeyWarmLoaderTest.class.getMethod("joinStrings", String.class, String.class);
    ParameterBindings bindings = ParameterBindings.of(CompositeKeyWarmLoaderTest.class, method, null);
    SpelExpressionParser parser = new SpelExpressionParser();
    ZetaEvaluationContext.ExpressionSupport support = ZetaEvaluationContext.ExpressionSupport.defaults();

    CompiledExpression expr = CompiledExpression.of(
      "#p0 + #p1",
      parser,
      support.emptyContext(),
      "cache key",
      method,
      bindings,
      false,
      false
    );
    CachePlan.Key prefixed = CachePlan.Key.of(method, expr, bindings, "cache key", "users:");
    assertThat(prefixed.resolve(new Object[] { "ab", "cd" }, null)).isEqualTo("users:abcd");
    assertThatThrownBy(() -> prefixed.resolve(new Object[] { " ", "  " }, null))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("blank");
  }
}
