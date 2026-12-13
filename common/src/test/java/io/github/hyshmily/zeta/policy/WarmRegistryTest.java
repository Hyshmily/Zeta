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

import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pins the startup declaration surface: one pattern, one syntax, one publication. */
@DisplayName("WarmRegistry")
class WarmRegistryTest {

  private static KeyPolicyRegistry policies() {
    return new KeyPolicyRegistry(new ZetaProperties(), null);
  }

  @Test
  @DisplayName("a prefix declaration hands its loader the business key exactly as written")
  void prefixLoaderReceivesTheBusinessKey() {
    KeyPolicyRegistry policies = policies();
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry
      .pattern("users:*")
      .ttl(Duration.ofSeconds(30))
      .warm(HeatTrigger.ANY)
      .loader(key -> "v:" + key)
      .register();
    registry.assertFullyRegistered();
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
    KeyPolicyRegistry policies = policies();
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry
      .pattern("home_banner")
      .warm(HeatTrigger.CLUSTER)
      .loader(key -> "banner")
      .register();
    registry.assertFullyRegistered();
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
    KeyPolicyRegistry policies = policies();
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    CacheLoader<String, Long> typed = key -> 42L;

    registry.pattern("flags:*").warm(HeatTrigger.LOCAL).loader(typed).register();
    registry.fallbackLoader(typed);
    policies.validateAndFreeze();

    assertThat(policies.resolve("flags:app").loader().load("flags:app")).isEqualTo(42L);
    assertThat(policies.resolve("other:app").loader().load("other:app")).isEqualTo(42L);
  }

  @Test
  @DisplayName("a fallback loader serves only keys no pattern covers")
  void fallbackLoader() {
    KeyPolicyRegistry policies = policies();
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry
      .pattern("users:*")
      .warm(HeatTrigger.ANY)
      .loader(key -> "own:" + key)
      .register();
    registry.fallbackLoader(key -> "fallback:" + key);
    registry.assertFullyRegistered();
    policies.validateAndFreeze();

    assertThat(policies.resolve("users:42").loader().load("users:42")).as("the pattern wins").isEqualTo("own:users:42");
    assertThat(policies.resolve("orders:9").loader().load("orders:9")).isEqualTo("fallback:orders:9");
  }

  @Test
  @DisplayName("a key-pattern declaration of an illegal shape fails at pattern()")
  void illegalPatternRejected() {
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies());

    assertThatThrownBy(() -> registry.pattern("users:*:profile")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> registry.pattern("*")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @DisplayName("a builder with neither a loader, a trigger nor a TTL fails registration")
  void emptyDeclaration() {
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies());

    assertThatThrownBy(() -> registry.pattern("flash:*").register())
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("declares no loader, no trigger and no TTL");
  }

  @Test
  @DisplayName("a builder that was never registered fails the startup check")
  void unregisteredBuilder() {
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies());
    registry.pattern("users:*").warm(HeatTrigger.ANY);

    assertThatThrownBy(registry::assertFullyRegistered)
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("'users:*'");
  }

  @Test
  @DisplayName("a second loader for one pattern fails instead of overwriting")
  void duplicateLoader() {
    KeyPolicyRegistry policies = policies();
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry
      .pattern("users:*")
      .loader(key -> "first")
      .register();

    assertThatThrownBy(() ->
      registry
        .pattern("users:*")
        .loader(key -> "second")
        .register()
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already has a background loader");
  }

  @Test
  @DisplayName("a second register or setter call on one builder fails instead of mutating after publish")
  void duplicateRegister() {
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies());
    WarmRegistry.KeyRegistration builder = registry.pattern("users:*").warm(HeatTrigger.ANY);
    builder.register();

    assertThatThrownBy(builder::register)
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already registered");
    assertThatThrownBy(() -> builder.prewarm(HeatTrigger.LOCAL))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already registered");
    assertThatThrownBy(() -> builder.keepWarm(HeatTrigger.LOCAL))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already registered");
    assertThatThrownBy(() -> builder.ttl(Duration.ofSeconds(10)))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already registered");
    assertThatThrownBy(() -> builder.loader(key -> "v"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already registered");
  }

  @Test
  @DisplayName("a second TTL declaration for one pattern fails instead of overwriting")
  void duplicateTtl() {
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies());
    WarmRegistry.KeyRegistration builder = registry.pattern("flash:*");
    builder.ttl(Duration.ofSeconds(30));

    assertThatThrownBy(() -> builder.ttl(Duration.ofMinutes(5)))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already declared");
  }

  @Test
  @DisplayName("a sub-millisecond TTL is rejected instead of rounding into the inherit sentinel")
  void ttlBelowOneMillisecondRejected() {
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies());

    assertThatThrownBy(() -> registry.pattern("flash:*").ttl(Duration.ofNanos(500)))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("at least 1ms");
  }

  @Test
  @DisplayName("warm sets both triggers and disableWarm turns both off")
  void warmAndDisableWarm() {
    KeyPolicyRegistry policies = policies();
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);

    registry
      .pattern("a:*")
      .warm(HeatTrigger.ANY)
      .loader(key -> "v")
      .register();
    registry
      .pattern("b:*")
      .warm(HeatTrigger.ANY)
      .disableWarm()
      .loader(key -> "v")
      .register();
    policies.validateAndFreeze();

    assertThat(policies.resolve("a:1").prewarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(policies.resolve("a:1").keepWarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(policies.resolve("b:1").prewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(policies.resolve("b:1").keepWarm()).isEqualTo(HeatTrigger.OFF);
  }

  @Test
  @DisplayName("ttl(hard, null) pins the hard lifetime and switches the soft window off")
  void ttlWithNullSoftDisablesSoftWindow() {
    ZetaProperties properties = new ZetaProperties();
    properties.setSoftTtlMs(10_000L);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties, null);
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);

    registry.pattern("flash:*").ttl(Duration.ofSeconds(30), null).register();
    policies.validateAndFreeze();

    ResolvedKeyPolicy policy = policies.resolve("flash:7");
    assertThat(policy.ttl().hardTtlMs()).isEqualTo(30_000L);
    assertThat(policy.ttl().softTtlMs()).isZero();
  }

  @Test
  @DisplayName("ttlPermanent declares the engine's never-expire sentinel with optional soft window")
  void ttlPermanent() {
    ZetaProperties properties = new ZetaProperties();
    properties.setSoftTtlMs(15_000L);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties, null);
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);

    registry.pattern("flags:*").ttlPermanent().register();
    registry.pattern("static:*").ttlPermanent(null).register();
    registry.pattern("refreshable:*").ttlPermanent(Duration.ofSeconds(5)).register();
    policies.validateAndFreeze();

    assertThat(policies.resolve("flags:app").ttl().hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(policies.resolve("flags:app").ttl().softTtlMs()).isEqualTo(15_000L);
    assertThat(policies.resolve("static:logo").ttl().hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(policies.resolve("static:logo").ttl().softTtlMs()).isZero();
    assertThat(policies.resolve("refreshable:cfg").ttl().hardTtlMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(policies.resolve("refreshable:cfg").ttl().softTtlMs()).isEqualTo(5_000L);
  }

  @Test
  @DisplayName("the registry reads the live warm switch, not a frozen copy")
  void warmSwitchIsLive() {
    ZetaProperties properties = new ZetaProperties();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties, null);

    assertThat(policies.isWarmEnabled()).isTrue();
    properties.getWarm().setEnabled(false);
    assertThat(policies.isWarmEnabled()).isFalse();
  }
}
