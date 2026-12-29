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
package io.github.hyshmily.zeta.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

/** Pins template precedence, inheritance, canonical YAML overrides, Binder syntax, and registry parity. */
@ZetaUnitTest
class CompositeKeyPolicyStoreTest {

  private static KeyPolicyStore newStore(ZetaWarmProperties warm) {
    return new KeyPolicyStore(new ZetaCacheProperties(), warm);
  }

  private static void override(ZetaWarmProperties warm, String pattern, HeatTrigger prewarm, HeatTrigger keepWarm) {
    ZetaWarmProperties.TriggerOverride entry = new ZetaWarmProperties.TriggerOverride();
    entry.setPrewarm(prewarm);
    entry.setKeepWarm(keepWarm);
    warm.getOverrides().put(pattern, entry);
  }

  @Test
  void siblingTemplatesAndPrefixResolveByPrecedenceAndKeepDistinctShards() {
    ZetaWarmProperties warm = new ZetaWarmProperties();
    override(warm, "catalog:42:1", HeatTrigger.OFF, null);
    KeyPolicyStore store = newStore(warm);
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store);

    registry.pattern("catalog:*", rule ->
      rule
        .ttl(Duration.ofMinutes(1), Duration.ofSeconds(10))
        .warm(HeatTrigger.LOCAL)
        .loader(key -> "prefix:" + key)
    );
    registry.pattern("catalog:{categoryId}:{page}", rule ->
      rule
        .ttl(Duration.ofMinutes(5), Duration.ofSeconds(30))
        .warm(HeatTrigger.CLUSTER)
        .templateLoader(Long.class, int.class, (cat, page) -> "cat:" + cat + ":" + page)
    );
    registry.pattern("catalog:featured:{region}", rule ->
      rule.prewarm(HeatTrigger.ANY).templateLoader(String.class, region -> "featured:" + region)
    );
    registry.pattern("catalog:featured:{region}:{page}", rule ->
      rule
        .prewarm(HeatTrigger.CLUSTER)
        .templateLoader(String.class, int.class, (region, page) -> "featured-page:" + region + ":" + page)
    );
    store.validateAndFreeze();

    // Sibling exact override inherits loader, TTL, and keepWarm from matching template.
    ResolvedKeyPolicy exact = store.resolve("catalog:42:1");
    assertThat(exact.matchedPattern()).isEqualTo("catalog:42:1");
    assertThat(exact.prewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(exact.keepWarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(exact.ttl()).isEqualTo(Ttl.of(Duration.ofMinutes(5), Duration.ofSeconds(30)));
    assertThat(exact.loader().load("catalog:42:1")).isEqualTo("cat:42:1");
    assertThat(store.shardOf("catalog:42:1")).isEqualTo("catalog:42:1");

    // Template beats prefix with equal leading literal length ("catalog:").
    ResolvedKeyPolicy list = store.resolve("catalog:42:2");
    assertThat(list.matchedPattern()).isEqualTo("catalog:{0}:{1}");
    assertThat(list.loader().load("catalog:42:2")).isEqualTo("cat:42:2");
    assertThat(store.shardOf("catalog:42:2")).isEqualTo("catalog:{0}:{1}");

    // Single-slot trailing-empty collapses to PREFIX("catalog:featured:*") and beats shorter leading literals.
    ResolvedKeyPolicy featured = store.resolve("catalog:featured:eu");
    assertThat(featured.matchedPattern()).isEqualTo("catalog:featured:*");
    assertThat(featured.prewarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(featured.keepWarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(featured.loader().load("catalog:featured:eu")).isEqualTo("featured:eu");
    assertThat(store.shardOf("catalog:featured:eu")).isEqualTo("catalog:featured:");

    // Two-slot template beats collapsed prefix sharing the same leading literal ("catalog:featured:").
    ResolvedKeyPolicy featuredPage = store.resolve("catalog:featured:eu:2");
    assertThat(featuredPage.matchedPattern()).isEqualTo("catalog:featured:{0}:{1}");
    assertThat(featuredPage.prewarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(featuredPage.loader().load("catalog:featured:eu:2")).isEqualTo("featured-page:eu:2");
    assertThat(store.shardOf("catalog:featured:eu:2")).isEqualTo("catalog:featured:{0}:{1}");

    // Non-matching single segment falls back to prefix.
    ResolvedKeyPolicy fallback = store.resolve("catalog:all");
    assertThat(fallback.matchedPattern()).isEqualTo("catalog:*");
    assertThat(fallback.loader().load("catalog:all")).isEqualTo("prefix:catalog:all");
    assertThat(store.shardOf("catalog:all")).isEqualTo("catalog:");
  }

  @Test
  void rejectsDuplicateCanonicalYamlOverrides() {
    ZetaWarmProperties duplicateTemplate = new ZetaWarmProperties();
    override(duplicateTemplate, "catalog:{0}:{1}", HeatTrigger.OFF, null);
    override(duplicateTemplate, "catalog:{}:{}", HeatTrigger.LOCAL, null);
    assertThatThrownBy(() -> newStore(duplicateTemplate))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("duplicate canonical pattern")
      .hasMessageContaining("catalog:{0}:{1}");

    ZetaWarmProperties duplicateCollapsed = new ZetaWarmProperties();
    override(duplicateCollapsed, "users:{id}", HeatTrigger.OFF, null);
    override(duplicateCollapsed, "users:*", HeatTrigger.LOCAL, null);
    assertThatThrownBy(() -> newStore(duplicateCollapsed))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("duplicate canonical pattern")
      .hasMessageContaining("users:*");
  }

  @Test
  void springBinderBindsBracketedTemplateOverrideKeys() {
    MapConfigurationPropertySource source = new MapConfigurationPropertySource(
      Map.of(
        "zeta.warm.overrides.[catalog:{0}:{1}].prewarm",
        "cluster",
        "zeta.warm.overrides.[catalog:{}:{}].keep-warm",
        "local",
        "zeta.warm.overrides.[orders:{tenant}:{id}].prewarm",
        "off"
      )
    );
    ZetaWarmProperties bound = new Binder(source).bind("zeta.warm", ZetaWarmProperties.class).get();

    assertThat(bound.getOverrides()).containsKeys("catalog:{0}:{1}", "catalog:{}:{}", "orders:{tenant}:{id}");
    assertThat(bound.getOverrides().get("catalog:{0}:{1}").getPrewarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(bound.getOverrides().get("catalog:{}:{}").getKeepWarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(bound.getOverrides().get("orders:{tenant}:{id}").getPrewarm()).isEqualTo(HeatTrigger.OFF);
    assertThatThrownBy(() -> newStore(bound))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("duplicate canonical pattern");
  }

  @Test
  void programmaticRegistrySupportsTemplateAndDecodedLoadersAndRejectsSuffixOnTemplates() {
    KeyPolicyStore store = newStore(new ZetaWarmProperties());
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store);

    registry.pattern("users:{id}", rule -> rule.warm(HeatTrigger.LOCAL).templateLoader(Long.class, id -> "u-" + id));
    assertThatThrownBy(() ->
      registry.pattern("items:{tenant}:{region}:{id}", rule ->
        rule
          .warm(HeatTrigger.LOCAL)
          .templateLoader(
            List.of(String.class, String.class, Long.class),
            args -> args[0] + "/" + args[1] + "/" + args[2]
          )
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("ambiguous");

    KeyPolicyStore validStore = newStore(new ZetaWarmProperties());
    KeyPolicyRegistry valid = DefaultKeyPolicyRegistry.create(validStore);
    valid.pattern("users:{id}", rule -> rule.warm(HeatTrigger.LOCAL).templateLoader(Long.class, id -> "u-" + id));
    valid.pattern("tri:{tenant}:{region}:{id}", rule ->
      rule
        .warm(HeatTrigger.LOCAL)
        .templateLoader(List.of(String.class, char.class, Long.class), args -> args[0] + ":" + args[1] + ":" + args[2])
    );
    valid.pattern("custom:{a}:{b}", rule ->
      rule
        .warm(HeatTrigger.LOCAL)
        .decodedLoader(
          key -> key.endsWith(":bad") ? null : key.substring("custom:".length()).split(":"),
          args -> args[0] + "|" + args[1]
        )
    );
    validStore.validateAndFreeze();

    assertThat(validStore.resolve("users:7").loader().load("users:7")).isEqualTo("u-7");
    assertThat(validStore.resolve("users:07").loader().load("users:07")).isNull();
    assertThat(validStore.resolve("tri:acme:E:9").loader().load("tri:acme:E:9")).isEqualTo("acme:E:9");
    assertThat(validStore.resolve("tri:a:b:E:9").loader().load("tri:a:b:E:9")).isEqualTo("a:b:E:9");
    CacheLoader<Object> custom = validStore.resolve("custom:x:y").loader();
    assertThat(custom.load("custom:x:y")).isEqualTo("x|y");
    assertThat(custom.load("custom:x:bad")).isNull();

    KeyPolicyRegistry errors = DefaultKeyPolicyRegistry.create(newStore(new ZetaWarmProperties()));
    assertThatThrownBy(() -> errors.pattern("catalog:{0}:{1}", rule -> rule.suffixLoader(s -> s)))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("templateLoader");
    assertThatThrownBy(() -> errors.pattern("catalog:{0}:{1}", rule -> rule.suffixBatchLoader(keys -> Map.of())))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("templateLoader");
    assertThatThrownBy(() ->
      errors.pattern("home_banner", rule -> rule.decodedLoader(key -> new Object[0], args -> "v"))
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("exact key");
  }
}
