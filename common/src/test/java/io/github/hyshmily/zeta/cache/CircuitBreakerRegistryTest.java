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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Shard selection: the policy's longest-prefix rule, shared with the breaker. */
@ZetaUnitTest
class CircuitBreakerRegistryTest {

  @Test
  @DisplayName("keys under one prefix share a breaker, keys under another do not")
  void keysShardOnThePolicyPrefix() {
    CircuitBreakerRegistry registry = new CircuitBreakerRegistry(
      new ZetaCircuitBreakerProperties(),
      16,
      frozenPolicies()
    );

    CircuitBreaker users = registry.breakerFor("users:1001");
    assertThat(registry.breakerFor("users:1002")).isSameAs(users);
    assertThat(registry.breakerFor("users:vip:1001")).as("no vip rule, the same family").isSameAs(users);
    assertThat(registry.breakerFor("orders:1001")).isNotSameAs(users);
  }

  @Test
  @DisplayName("an exact pattern shards on its own key")
  void exactKeyShardsOnItself() {
    CircuitBreakerRegistry registry = new CircuitBreakerRegistry(
      new ZetaCircuitBreakerProperties(),
      16,
      frozenPolicies()
    );

    assertThat(registry.shardOf("home_banner")).isEqualTo("home_banner");
    assertThat(registry.breakerFor("home_banner")).isNotSameAs(registry.breakerFor("users:1"));
  }

  @Test
  @DisplayName("a key no pattern governs shards on the default bucket")
  void unmatchedKeyShardsOnTheDefaultBucket() {
    CircuitBreakerRegistry registry = new CircuitBreakerRegistry(
      new ZetaCircuitBreakerProperties(),
      16,
      frozenPolicies()
    );

    assertThat(registry.shardOf("orders:9")).isEqualTo(CircuitBreakerRegistry.DEFAULT_BUCKET);
    assertThat(registry.breakerFor("orders:9")).isSameAs(registry.breakerFor("anything:else"));
  }

  @Test
  @DisplayName("a null key and a registry without policies both use the default bucket")
  void nullKeyAndNoPoliciesUseTheDefaultBucket() {
    CircuitBreakerRegistry withoutPolicies = new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 16, null);

    assertThat(withoutPolicies.shardOf("users:1")).isEqualTo(CircuitBreakerRegistry.DEFAULT_BUCKET);
    assertThat(withoutPolicies.shardOf(null)).isEqualTo(CircuitBreakerRegistry.DEFAULT_BUCKET);
    assertThat(withoutPolicies.breakerFor(null)).isSameAs(withoutPolicies.breakerFor("users:1"));
  }

  @Test
  @DisplayName("breakerForShard creates one breaker per shard and reuses it")
  void breakerPerShardIsReused() {
    CircuitBreakerRegistry registry = new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 16, null);

    CircuitBreaker shard = registry.breakerForShard("users:");
    assertThat(registry.breakerForShard("users:")).isSameAs(shard);
    assertThat(registry.breakerForShard("orders:")).isNotSameAs(shard);
  }

  @Test
  @DisplayName("close drops every live shard")
  void closeDropsEveryShard() {
    CircuitBreakerRegistry registry = new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 16, null);
    CircuitBreaker before = registry.breakerForShard("users:");

    registry.close();

    assertThat(registry.breakerForShard("users:")).isNotSameAs(before);
  }

  /** The policy every shard test reads: one prefix family, one exact key, nothing else. */
  private static KeyPolicyStore frozenPolicies() {
    KeyPolicyStore store = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
    KeyPolicyRegistry policies = DefaultKeyPolicyRegistry.create(store);
    policies.pattern("users:*", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "v"));
    policies.pattern("home_banner", rule -> rule.prewarm(HeatTrigger.LOCAL).loader(key -> "v"));
    store.validateAndFreeze();
    return store;
  }
}
