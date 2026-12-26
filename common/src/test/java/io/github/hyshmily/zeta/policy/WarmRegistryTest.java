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
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pins the startup declaration surface: one pattern, one syntax, one publication. */
@DisplayName("WarmRegistry")
@ZetaUnitTest
class WarmRegistryTest {

  private static KeyPolicyStore store() {
    return new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
  }

  @Test
  @DisplayName("a prefix declaration hands its loader the business key exactly as written")
  void prefixLoaderReceivesTheBusinessKey() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    registry.pattern("users:*", rule ->
      rule
        .hardTtl(Duration.ofSeconds(30))
        .warm(HeatTrigger.ANY)
        .loader(key -> "v:" + key)
    );
    policies.validateAndFreeze();

    ResolvedKeyPolicy policy = policies.resolve("users:42");
    assertThat(policy.prewarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(policy.keepWarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(policy.ttl().hardTtlMs()).isEqualTo(30_000L);
    assertThat(policy.loader()).isNotNull();
    // No envelope, no decode: the loader sees "users:42", not 42.
    assertThat(policy.loader().load("users:42")).isEqualTo("v:users:42");
    assertThat(policy.loader().load("users:sku-1")).isEqualTo("v:users:sku-1");
  }

  @Test
  @DisplayName("an exact-key declaration governs that key alone")
  void exactKeyDeclaration() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    registry.pattern("home_banner", rule -> rule.warm(HeatTrigger.CLUSTER).loader(key -> "banner"));
    policies.validateAndFreeze();

    ResolvedKeyPolicy policy = policies.resolve("home_banner");
    assertThat(policy.prewarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(policy.keepWarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(policy.loader()).isNotNull();
    assertThat(policy.loader().load("home_banner")).isEqualTo("banner");

    assertThat(policies.resolve("home_banner2").prewarm())
      .as("another key is not this rule")
      .isEqualTo(HeatTrigger.OFF);
  }

  @Test
  @DisplayName("a typed CacheLoader variable is accepted without a cast")
  void typedCacheLoaderVariable() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    CacheLoader<Long> typed = key -> 42L;

    registry.pattern("flags:*", rule -> rule.warm(HeatTrigger.LOCAL).loader(typed));
    registry.fallbackLoader(typed);
    policies.validateAndFreeze();

    assertThat(policies.resolve("flags:app").loader().load("flags:app")).isEqualTo(42L);
    assertThat(policies.resolve("other:app").loader().load("other:app")).isEqualTo(42L);
  }

  @Test
  @DisplayName("loader(Supplier) adapts a key-free supplier or method reference")
  void supplierLoaderAdaptsMethodReference() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    BannerSource banners = new BannerSource();

    registry.pattern("home_banner", rule -> rule.warm(HeatTrigger.LOCAL).loader(banners::load));
    policies.validateAndFreeze();

    CacheLoader<Object> bound = policies.resolve("home_banner").loader();
    assertThat(bound).isNotNull();
    assertThat(bound.load("home_banner")).isEqualTo("banner");
    assertThat(bound.reload("home_banner")).isEqualTo("banner");
    assertThat(bound.isCacheable("home_banner", "banner")).isTrue();
  }

  @Test
  @DisplayName("suffixLoader strips the literal prefix in load, reload, and isCacheable")
  void suffixLoaderStripsPrefixAcrossAllLoaderSeams() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);

    registry.pattern("users:*", rule ->
      rule
        .warm(HeatTrigger.LOCAL)
        .suffixLoader(
          CacheLoader.reloading(
            id -> "load:" + id,
            id -> "reload:" + id,
            (id, value) -> "42".equals(id) && value.toString().endsWith(":42")
          )
        )
    );
    policies.validateAndFreeze();

    CacheLoader<Object> bound = policies.resolve("users:42").loader();
    assertThat(bound).isNotNull();
    assertThat(bound.load("users:42")).isEqualTo("load:42");
    assertThat(bound.reload("users:42")).isEqualTo("reload:42");
    assertThat(bound.isCacheable("users:42", "load:42")).isTrue();
    assertThat(bound.isCacheable("users:99", "load:99")).isFalse();
  }

  @Test
  @DisplayName("suffixLoader fails fast on an exact-key pattern")
  void suffixLoaderRejectsExactKeyPattern() {
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store());

    assertThatThrownBy(() -> registry.pattern("home_banner", rule -> rule.suffixLoader(key -> "v")))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("exact key");
  }

  @Test
  @DisplayName("a fallback loader serves only keys no pattern covers")
  void fallbackLoader() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    registry.pattern("users:*", rule -> rule.warm(HeatTrigger.ANY).loader(key -> "own:" + key));
    registry.fallbackLoader(key -> "fallback:" + key);
    policies.validateAndFreeze();

    assertThat(policies.resolve("users:42").loader().load("users:42")).as("the pattern wins").isEqualTo("own:users:42");
    assertThat(policies.resolve("orders:9").loader().load("orders:9")).isEqualTo("fallback:orders:9");
  }

  @Test
  @DisplayName("a key-pattern declaration of an illegal shape fails at pattern()")
  void illegalPatternRejected() {
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store());

    assertThatThrownBy(() -> registry.pattern("users:*:profile", rule -> rule.warm(HeatTrigger.ANY))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> registry.pattern("*", rule -> rule.warm(HeatTrigger.ANY))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  @DisplayName("a builder with neither a loader, a trigger nor a TTL fails registration")
  void emptyDeclaration() {
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store());

    assertThatThrownBy(() -> registry.pattern("flash:*", rule -> {}))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("declares no loader, no trigger and no TTL");
  }

  @Test
  @DisplayName("a second loader for one pattern fails instead of overwriting")
  void duplicateLoader() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    registry.pattern("users:*", rule -> rule.loader(key -> "first"));

    assertThatThrownBy(() -> registry.pattern("users:*", rule -> rule.loader(key -> "second")))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already has a background loader");
  }

  @Test
  @DisplayName("mutating a captured KeyRegistration after pattern() returns throws IllegalStateException")
  void mutatingCapturedBuilderAfterScopeClosesThrows() {
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store());
    AtomicReference<KeyPolicyRegistry.KeyRegistration> captured = new AtomicReference<>();
    registry.pattern("users:*", rule -> {
      captured.set(rule);
      rule.warm(HeatTrigger.ANY);
    });
    KeyPolicyRegistry.KeyRegistration builder = captured.get();

    assertThatThrownBy(() -> builder.prewarm(HeatTrigger.LOCAL))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("registration scope is closed");
    assertThatThrownBy(() -> builder.keepWarm(HeatTrigger.LOCAL))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("registration scope is closed");
    assertThatThrownBy(() -> builder.hardTtl(Duration.ofSeconds(10)))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("registration scope is closed");
    assertThatThrownBy(() -> builder.loader(key -> "v"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("registration scope is closed");
    assertThatThrownBy(() -> builder.suffixLoader(suffix -> "v"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("registration scope is closed");
  }

  @Test
  @DisplayName("a second TTL declaration for one pattern fails instead of overwriting")
  void duplicateTtl() {
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store());

    assertThatThrownBy(() ->
      registry.pattern("flash:*", rule -> rule.hardTtl(Duration.ofSeconds(30)).hardTtl(Duration.ofMinutes(5)))
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already declared");
  }

  @Test
  @DisplayName("a sub-millisecond TTL is rejected instead of rounding into the inherit sentinel")
  void ttlBelowOneMillisecondRejected() {
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(store());

    assertThatThrownBy(() -> registry.pattern("flash:*", rule -> rule.hardTtl(Duration.ofNanos(500))))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("at least 1ms");
  }

  @Test
  @DisplayName("warm sets both triggers and disableWarm turns both off")
  void warmAndDisableWarm() {
    KeyPolicyStore policies = store();
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);

    registry.pattern("a:*", rule -> rule.warm(HeatTrigger.ANY).loader(key -> "v"));
    registry.pattern("b:*", rule -> rule.disableWarm().loader(key -> "v"));
    policies.validateAndFreeze();

    assertThat(policies.resolve("a:1").prewarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(policies.resolve("a:1").keepWarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(policies.resolve("b:1").prewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(policies.resolve("b:1").keepWarm()).isEqualTo(HeatTrigger.OFF);
  }

  @Test
  @DisplayName("ttl(hard, null) pins the hard lifetime and switches the soft window off")
  void ttlWithNullSoftDisablesSoftWindow() {
    ZetaCacheProperties cache = new ZetaCacheProperties();
    KeyPolicyStore policies = new KeyPolicyStore(cache, new ZetaWarmProperties());
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);

    registry.pattern("flash:*", rule -> rule.hardTtl(Duration.ofSeconds(30)).disableSoftTtl());
    policies.validateAndFreeze();

    ResolvedKeyPolicy policy = policies.resolve("flash:7");
    assertThat(policy.ttl().hardTtlMs()).isEqualTo(30_000L);
    assertThat(policy.ttl().softTtlMs()).isZero();
  }

  @Test
  @DisplayName("ttlPermanent declares the engine's never-expire sentinel with optional soft window")
  void ttlPermanent() {
    ZetaCacheProperties cache = new ZetaCacheProperties();
    KeyPolicyStore policies = new KeyPolicyStore(cache, new ZetaWarmProperties());
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);

    registry.pattern("flags:*", KeyPolicyRegistry.KeyRegistration::hardTtlPermanent);
    registry.pattern("static:*", rule -> rule.hardTtlPermanent().disableSoftTtl());
    registry.pattern("refreshable:*", rule -> rule.hardTtlPermanent().softTtl(Duration.ofSeconds(5)));
    policies.validateAndFreeze();

    assertThat(policies.resolve("flags:app").ttl().hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(policies.resolve("flags:app").ttl().softTtlMs()).isZero();
    assertThat(policies.resolve("static:logo").ttl().hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(policies.resolve("static:logo").ttl().softTtlMs()).isZero();
    assertThat(policies.resolve("refreshable:cfg").ttl().hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(policies.resolve("refreshable:cfg").ttl().softTtlMs()).isEqualTo(5_000L);
  }

  @Test
  @DisplayName("the registry reads the live warm switch, not a frozen copy")
  void warmSwitchIsLive() {
    ZetaWarmProperties warm = new ZetaWarmProperties();
    KeyPolicyStore policies = new KeyPolicyStore(new ZetaCacheProperties(), warm);

    assertThat(policies.isWarmEnabled()).isTrue();
    warm.setEnabled(false);
    assertThat(policies.isWarmEnabled()).isFalse();
  }

  private static final class BannerSource {

    String load() {
      return "banner";
    }
  }
}
