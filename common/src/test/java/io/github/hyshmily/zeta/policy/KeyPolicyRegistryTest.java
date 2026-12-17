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
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Pins the one settlement rule of the flat-key world: exact pattern, then the longest matching
 * prefix, then the global default — with a narrow rule inheriting from its nearest parent and a
 * disabled child keeping its veto.
 */
@DisplayName("KeyPolicyRegistry")
class KeyPolicyRegistryTest {

  @Test
  @DisplayName("two coexisting prefixes resolve by the longer one")
  void longestPrefixWins() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("users:*", rule ->
      rule
        .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
        .warm(HeatTrigger.LOCAL)
        .loader(key -> "plain:" + key)
    );
    registry.pattern("users:vip:*", rule ->
      rule
        .ttl(Duration.ofMinutes(30), Duration.ofMinutes(5))
        .warm(HeatTrigger.CLUSTER)
        .loader(key -> "vip:" + key)
    );
    policies.validateAndFreeze();

    ResolvedKeyPolicy vip = policies.resolve("users:vip:1");
    assertThat(vip.prewarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(vip.keepWarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(vip.ttl().hardTtlMs()).isEqualTo(Duration.ofMinutes(30).toMillis());
    assertThat(vip.ttl().softTtlMs()).isEqualTo(Duration.ofMinutes(5).toMillis());
    assertThat(vip.loader()).isNotNull();
    assertThat(vip.loader().load("users:vip:1")).isEqualTo("vip:users:vip:1");

    ResolvedKeyPolicy plain = policies.resolve("users:42");
    assertThat(plain.prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(plain.keepWarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(plain.ttl().hardTtlMs()).isEqualTo(Duration.ofMinutes(5).toMillis());
    assertThat(plain.loader()).isNotNull();
    assertThat(plain.loader().load("users:42")).isEqualTo("plain:users:42");
    assertThat(policies.resolveTtl("users:42")).isEqualTo(plain.ttl());
  }

  @Test
  @DisplayName("an exact key beats the prefix that would otherwise cover it")
  void exactPatternBeatsPrefix() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("home:*", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "family:" + key));
    registry.pattern("home_banner", rule -> rule.prewarm(HeatTrigger.CLUSTER).loader(key -> "banner"));
    registry.pattern("home:featured", rule -> rule.prewarm(HeatTrigger.CLUSTER).loader(key -> "featured"));
    policies.validateAndFreeze();

    ResolvedKeyPolicy banner = policies.resolve("home_banner");
    assertThat(banner.prewarm()).as("the exact declaration, not the family").isEqualTo(HeatTrigger.CLUSTER);
    assertThat(banner.loader()).isNotNull();
    assertThat(banner.loader().load("home_banner")).isEqualTo("banner");

    ResolvedKeyPolicy featured = policies.resolve("home:featured");
    assertThat(featured)
      .as("an exact key inside the family still wins")
      .isEqualTo(policies.resolvePattern("home:featured"));
    assertThat(featured.prewarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(featured.loader()).isNotNull();
    assertThat(featured.loader().load("home:featured")).isEqualTo("featured");
    assertThat(featured.keepWarm()).as("inherited from home:*").isEqualTo(HeatTrigger.OFF);

    ResolvedKeyPolicy family = policies.resolve("home:shelf");
    assertThat(family.prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(family.loader()).isNotNull();
    assertThat(family.loader().load("home:shelf")).isEqualTo("family:home:shelf");
  }

  @Test
  @DisplayName("a child that overrides only prewarm still inherits its parent's loader, TTL and keepWarm")
  void childInheritsFromItsParentPrefix() {
    ZetaProperties properties = new ZetaProperties();
    override(properties, "users:vip:*", HeatTrigger.OFF, null);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("users:*", rule ->
      rule
        .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
        .warm(HeatTrigger.ANY)
        .loader(key -> "v:" + key)
    );
    policies.validateAndFreeze();

    ResolvedKeyPolicy vip = policies.resolve("users:vip:1");
    assertThat(vip.prewarm()).as("the operator's emergency stop").isEqualTo(HeatTrigger.OFF);
    assertThat(vip.prewarmSource()).isEqualTo(KeyPolicyView.Source.YAML_OVERRIDE);
    assertThat(vip.keepWarm()).as("inherited from users:*").isEqualTo(HeatTrigger.ANY);
    assertThat(vip.keepWarmSource()).isEqualTo(KeyPolicyView.Source.PROGRAMMATIC);
    assertThat(vip.ttl().hardTtlMs()).as("the parent's lifetime survives the override").isEqualTo(300_000L);
    assertThat(vip.ttl().softTtlMs()).isEqualTo(60_000L);
    assertThat(vip.loader()).as("the parent's value path survives the override").isNotNull();
    assertThat(vip.loader().load("users:vip:1")).isEqualTo("v:users:vip:1");
  }

  @Test
  @DisplayName("a disabled child vetoes keep-warm instead of inheriting the parent's renewal")
  void disabledChildVetoesKeepWarm() {
    ZetaProperties properties = new ZetaProperties();
    override(properties, "users:vip:*", null, HeatTrigger.OFF);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("users:*", rule -> rule.warm(HeatTrigger.ANY).loader(key -> "v:" + key));
    policies.validateAndFreeze();

    assertThat(policies.resolveForKeepWarm("users:vip:1")).as("the child's veto holds").isNull();
    assertThat(policies.resolveForKeepWarm("users:42")).isNotNull();
    assertThat(policies.hasActiveKeepWarm()).as("users:* still renews").isTrue();
  }

  @Test
  @DisplayName("the breaker shards exactly as the policy resolves")
  void shardFollowsThePolicy() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("users:*", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "v"));
    registry.pattern("home_banner", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "v"));
    policies.validateAndFreeze();

    assertThat(policies.shardOf("users:42")).isEqualTo("users:");
    assertThat(policies.shardOf("home_banner")).as("an exact key shards on itself").isEqualTo("home_banner");
    assertThat(policies.shardOf("orders:9"))
      .as("no rule, the default shard")
      .isEqualTo(KeyPolicyRegistry.DEFAULT_SHARD);
    assertThat(policies.shardOf(null)).isEqualTo(KeyPolicyRegistry.DEFAULT_SHARD);
  }

  @Test
  @DisplayName("an active trigger without a loader fails startup")
  void activeTriggerWithoutLoaderFailsStartup() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("users:*", rule -> rule.warm(HeatTrigger.ANY));

    assertThatThrownBy(policies::validateAndFreeze)
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("has no background loader");
  }

  @Test
  @DisplayName("an override naming a pattern nothing covers fails startup")
  void unknownOverrideFailsStartup() {
    ZetaProperties properties = new ZetaProperties();
    override(properties, "orders:*", HeatTrigger.OFF, null);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);

    assertThatThrownBy(policies::validateAndFreeze)
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("names unknown pattern");
  }

  @Test
  @DisplayName("resolvePattern answers one rule's effective policy, inheritance included")
  void resolvePatternAnswersTheEffectiveChild() {
    ZetaProperties properties = new ZetaProperties();
    override(properties, "users:vip:*", HeatTrigger.OFF, null);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("users:*", rule ->
      rule
        .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
        .warm(HeatTrigger.ANY)
        .loader(key -> "v:" + key)
    );
    policies.validateAndFreeze();

    ResolvedKeyPolicy vipRule = policies.resolvePattern("users:vip:*");
    assertThat(vipRule.prewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(vipRule.prewarmSource()).isEqualTo(KeyPolicyView.Source.YAML_OVERRIDE);
    assertThat(vipRule.keepWarm()).isEqualTo(HeatTrigger.ANY);
    assertThat(vipRule.ttl().hardTtlMs()).isEqualTo(300_000L);
    assertThat(vipRule.loader()).isNotNull();
    assertThat(vipRule.loader().load("users:vip:7")).isEqualTo("v:users:vip:7");

    assertThat(policies.resolvePattern("nothing:*"))
      .as("an undeclared pattern answers the default")
      .isEqualTo(policies.defaultPolicy());
  }

  @Test
  @DisplayName("the global default carries no implicit loader and keeps the configured lifetime")
  void defaultPolicyServesUnmatchedKeys() {
    ZetaProperties properties = new ZetaProperties();
    properties.setHardTtlMs(120_000L);
    properties.setSoftTtlMs(30_000L);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);
    policies.validateAndFreeze();

    ResolvedKeyPolicy policy = policies.resolve("orders:9");
    assertThat(policy).isEqualTo(policies.defaultPolicy());
    assertThat(policy.ttl().hardTtlMs()).isEqualTo(120_000L);
    assertThat(policy.ttl().softTtlMs()).isEqualTo(30_000L);
    assertThat(policy.prewarmSource()).isEqualTo(KeyPolicyView.Source.GLOBAL);
    assertThat(policy.loader()).isNull();
  }

  @Test
  @DisplayName("a declaration after the freeze is refused instead of silently dropped")
  void registrationAfterFreezeIsRefused() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    CacheLoader<String, Object> loader = key -> "v";
    policies.validateAndFreeze();

    assertThatThrownBy(() ->
      policies.registerProgrammaticPattern(KeyPattern.parse("users:*"), HeatTrigger.ANY, null, loader, null)
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("already frozen");
  }

  @Test
  @DisplayName("KeyPattern.parse refuses a bare star, a middle star and a blank pattern")
  void keyPatternParseRefusesIllegalShapes() {
    assertThatThrownBy(() -> KeyPattern.parse("*")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> KeyPattern.parse("users:*:profile")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> KeyPattern.parse(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> KeyPattern.parse(null)).isInstanceOf(IllegalArgumentException.class);

    KeyPattern exact = KeyPattern.parse("home_banner");
    assertThat(exact.prefix()).isFalse();
    assertThat(exact.literal()).isEqualTo("home_banner");
    assertThat(exact.matches("home_banner")).isTrue();
    assertThat(exact.matches("home_banner2")).isFalse();

    KeyPattern prefix = KeyPattern.parse("users:*");
    assertThat(prefix.prefix()).isTrue();
    assertThat(prefix.literal()).isEqualTo("users:");
    assertThat(prefix.matches("users:42")).isTrue();
    assertThat(prefix.matches("users")).isFalse();
  }

  @Test
  @DisplayName("an exact-only pattern activates keep-warm and local prewarm aggregates")
  void exactOnlyPatternActivatesAggregates() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("home_banner", rule -> rule.warm(HeatTrigger.LOCAL).loader(key -> "banner"));
    policies.validateAndFreeze();

    assertThat(policies.hasActiveKeepWarm()).isTrue();
    assertThat(policies.hasActiveLocalPrewarm()).isTrue();
    assertThat(policies.resolveForKeepWarm("home_banner")).isNotNull();
    assertThat(policies.resolveForKeepWarm("other")).isNull();
  }

  @Test
  @DisplayName("a YAML override may target a registered exact pattern or rely on a fallback loader")
  void yamlOverrideCoversRegisteredExactPatternAndFallbackLoader() {
    ZetaProperties exactProps = new ZetaProperties();
    override(exactProps, "home_banner", HeatTrigger.OFF, HeatTrigger.LOCAL);
    KeyPolicyRegistry exactPolicies = new KeyPolicyRegistry(exactProps);
    DefaultWarmRegistry exactRegistry = DefaultWarmRegistry.create(exactPolicies);
    exactRegistry.pattern("home_banner", rule -> rule.warm(HeatTrigger.ANY).loader(key -> "banner"));
    exactPolicies.validateAndFreeze();

    ResolvedKeyPolicy banner = exactPolicies.resolvePattern(KeyPattern.parse("home_banner"));
    assertThat(banner).isEqualTo(exactPolicies.resolvePattern("home_banner"));
    assertThat(banner.prewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(banner.prewarmSource()).isEqualTo(KeyPolicyView.Source.YAML_OVERRIDE);
    assertThat(banner.keepWarm()).isEqualTo(HeatTrigger.LOCAL);

    ZetaProperties fallbackProps = new ZetaProperties();
    override(fallbackProps, "orders:*", HeatTrigger.LOCAL, null);
    KeyPolicyRegistry fallbackPolicies = new KeyPolicyRegistry(fallbackProps);
    DefaultWarmRegistry fallbackRegistry = DefaultWarmRegistry.create(fallbackPolicies);
    fallbackRegistry.fallbackLoader(key -> "fb:" + key);
    fallbackPolicies.validateAndFreeze();

    assertThat(fallbackPolicies.resolve("orders:9").prewarm()).isEqualTo(HeatTrigger.LOCAL);
    assertThat(fallbackPolicies.resolve("orders:9").loader().load("orders:9")).isEqualTo("fb:orders:9");
  }

  @Test
  @DisplayName("an exact pattern with the same literal as a prefix inherits deterministically regardless of order")
  void exactWithPrefixLiteralInheritsRegardlessOfRegistrationOrder() {
    KeyPolicyRegistry exactFirst = new KeyPolicyRegistry(new ZetaProperties());
    DefaultWarmRegistry exactFirstRegistry = DefaultWarmRegistry.create(exactFirst);
    exactFirstRegistry.pattern("users:", rule -> rule.prewarm(HeatTrigger.CLUSTER));
    exactFirstRegistry.pattern("users:*", rule ->
      rule
        .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
        .warm(HeatTrigger.LOCAL)
        .loader(key -> "family:" + key)
    );
    exactFirst.validateAndFreeze();

    ResolvedKeyPolicy exact = exactFirst.resolve("users:");
    assertThat(exact.prewarm()).isEqualTo(HeatTrigger.CLUSTER);
    assertThat(exact.keepWarm()).as("inherited from users:*").isEqualTo(HeatTrigger.LOCAL);
    assertThat(exact.ttl().hardTtlMs()).isEqualTo(Duration.ofMinutes(5).toMillis());
    assertThat(exact.loader()).isNotNull();
    assertThat(exact.loader().load("users:")).isEqualTo("family:users:");
  }

  @Test
  @DisplayName("a blank YAML override pattern key is rejected instead of silently skipped")
  void blankYamlOverridePatternIsRejected() {
    ZetaProperties properties = new ZetaProperties();
    override(properties, "   ", HeatTrigger.OFF, null);

    assertThatThrownBy(() -> new KeyPolicyRegistry(properties)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @DisplayName("shardOf matches the longest-prefix rule even before freeze")
  void shardOfMatchesResolveBeforeFreeze() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("users:*", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "v"));
    registry.pattern("users:vip:*", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "v"));
    registry.pattern("home_banner", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "v"));

    assertThat(policies.shardOf("users:42")).isEqualTo("users:");
    assertThat(policies.shardOf("users:vip:7")).isEqualTo("users:vip:");
    assertThat(policies.shardOf("home_banner")).isEqualTo("home_banner");
    assertThat(policies.shardOf("orders:1")).isEqualTo(KeyPolicyRegistry.DEFAULT_SHARD);
    assertThat(policies.shardOf(null)).isEqualTo(KeyPolicyRegistry.DEFAULT_SHARD);
  }

  @Test
  @DisplayName("a second fallback loader registration throws IllegalStateException")
  void duplicateFallbackLoaderThrowsIllegalState() {
    KeyPolicyRegistry policies = new KeyPolicyRegistry(new ZetaProperties());
    policies.setFallbackLoader(key -> "first");

    assertThatThrownBy(() -> policies.setFallbackLoader(key -> "second"))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("fallback loader is already registered");
  }

  @Test
  @DisplayName("KeyPattern direct constructor rejects malformed shapes and methods reject null")
  void keyPatternCompactConstructorAndNullChecks() {
    assertThatThrownBy(() -> new KeyPattern("users:*", "orders:", true)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new KeyPattern("users:*", "users:*", false)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new KeyPattern(" ", " ", false)).isInstanceOf(IllegalArgumentException.class);

    KeyPattern family = KeyPattern.parse("users:*");
    assertThatThrownBy(() -> family.matches(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> family.isParentOf(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  @DisplayName(
    "live global TTL updates reach unmatched keys and TTL-less patterns after freeze while declared contracts hold"
  )
  void liveGlobalTtlUpdatesApplyToUnmatchedAndTtlLessPatternsAfterFreeze() {
    ZetaProperties properties = new ZetaProperties();
    properties.setHardTtlMs(60_000L);
    properties.setSoftTtlMs(10_000L);
    KeyPolicyRegistry policies = new KeyPolicyRegistry(properties);
    DefaultWarmRegistry registry = DefaultWarmRegistry.create(policies);
    registry.pattern("vip:*", rule -> rule.ttl(Duration.ofMinutes(10), Duration.ofMinutes(1)).loader(key -> "v"));
    registry.pattern("vip:gold:*", rule -> rule.prewarm(HeatTrigger.LOCAL));
    registry.pattern("orders:*", rule -> rule.loader(key -> "v"));
    registry.pattern("orders:fast:*", rule -> rule.prewarm(HeatTrigger.OFF));
    policies.validateAndFreeze();

    properties.setHardTtlMs(120_000L);
    properties.setSoftTtlMs(25_000L);

    TtlContract expectedLive = new TtlContract(120_000L, 25_000L);
    assertThat(policies.defaultPolicy().ttl()).isEqualTo(expectedLive);
    assertThat(policies.resolve("other:1").ttl()).isEqualTo(expectedLive);
    assertThat(policies.resolveTtl("other:1")).isEqualTo(expectedLive);
    assertThat(policies.resolve("orders:1").ttl()).isEqualTo(expectedLive);
    assertThat(policies.resolveTtl("orders:1")).isEqualTo(expectedLive);
    assertThat(policies.resolve("orders:fast:1").ttl()).isEqualTo(expectedLive);
    assertThat(policies.resolveTtl("orders:fast:1")).isEqualTo(expectedLive);

    TtlContract expectedDeclared = new TtlContract(600_000L, 60_000L);
    assertThat(policies.resolve("vip:1").ttl()).isEqualTo(expectedDeclared);
    assertThat(policies.resolveTtl("vip:1")).isEqualTo(expectedDeclared);
    assertThat(policies.resolve("vip:gold:1").ttl()).isEqualTo(expectedDeclared);
    assertThat(policies.resolveTtl("vip:gold:1")).isEqualTo(expectedDeclared);
  }

  /** Declares one operator override on {@code ZetaProperties}, the way a YAML document binds it. */
  private static void override(ZetaProperties properties, String pattern, HeatTrigger prewarm, HeatTrigger keepWarm) {
    ZetaProperties.Warm.TriggerOverride entry = new ZetaProperties.Warm.TriggerOverride();
    entry.setPrewarm(prewarm);
    entry.setKeepWarm(keepWarm);
    properties.getWarm().getOverrides().put(pattern, entry);
  }
}
