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

import io.github.hyshmily.zeta.annotation.support.NamespaceKeys;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyFormat;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import java.lang.reflect.Method;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("method-level warming declarations")
class TriggerScopeTest {

  static class MixedService {

    @ZetaCached(cache = "users", key = "#p0", prewarm = HeatTrigger.Option.OFF, keepWarm = HeatTrigger.Option.ANY)
    public String read(Long id) {
      return "v";
    }

    @ZetaPut(cache = "users", key = "#p0", hardTtl = "60000")
    public String write(Long id) {
      return "v";
    }

    @ZetaCached(cache = "orders", key = "#p0")
    public String other(Long id) {
      return "v";
    }
  }

  @Test
  @DisplayName("a write neither declares nor contradicts the read namespace's triggers")
  void writeDoesNotContributeTriggers() throws Exception {
    NamespacePolicyRegistry policies = new NamespacePolicyRegistry(new ZetaProperties(), null);
    policies.registerProgrammaticNamespace("users\u0000", null, null, key -> "v");
    PlanResolver resolver = new PlanResolver(null, () -> policies, () -> new NamespaceKeys(KeyFormat.TYPED));

    Method read = MixedService.class.getDeclaredMethod("read", Long.class);
    Method write = MixedService.class.getDeclaredMethod("write", Long.class);
    assertThat(resolver.matches(read, MixedService.class)).isTrue();
    assertThat(resolver.matches(write, MixedService.class)).isTrue();
    policies.validateAndFreeze();

    assertThat(policies.resolve("users\u0000x").prewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(policies.resolve("users\u0000x").keepWarm()).isEqualTo(HeatTrigger.ANY);
    // A method that names another namespace inherits only the global default.
    assertThat(policies.resolve("orders\u0000x").prewarm()).isEqualTo(HeatTrigger.OFF);
    assertThat(policies.resolve("orders\u0000x").keepWarm()).isEqualTo(HeatTrigger.OFF);
  }
}
