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

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.AnnotationHarness;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Tests Zeta 2.0 annotation contracts: {@link WarmTrigger}, explicit {@code pattern} requirement, quoted prefix rejection, repeatable {@link ZetaPut}, and {@link ZetaInvalidate#immediate()}. */
@ZetaUnitTest
class AnnotationZetaV2Test {

  static class WarmService {

    @ZetaCached(pattern = "auto:{id}", prewarm = WarmTrigger.LOCAL, keepWarm = WarmTrigger.OFF)
    public String loadAuto(String id) {
      return "v:" + id;
    }

    @ZetaCached(pattern = "singleton", prewarm = WarmTrigger.CLUSTER)
    public String loadSingleton() {
      return "one";
    }

    @ZetaCached(pattern = "inh:{id}", prewarm = WarmTrigger.INHERIT, keepWarm = WarmTrigger.INHERIT)
    public String loadInherit(String id) {
      return "i:" + id;
    }

    @ZetaPut(key = "#id", keyPrefix = "first:")
    @ZetaPut(key = "#id", keyPrefix = "second:")
    public String saveBoth(String id) {
      return "saved:" + id;
    }

    @ZetaInvalidate(key = "#id", keyPrefix = "item:", immediate = true)
    public void evictNow(String id) {}

    @ZetaInvalidate(key = "#id", keyPrefix = "item:", immediate = true)
    public void evictNowAndThrow(String id) {
      throw new IllegalStateException("body failed");
    }

    @ZetaInvalidate(key = "#result", keyPrefix = "item:", condition = "#result != null", immediate = true)
    public String evictByResult(String id) {
      return id;
    }

    @ZetaInvalidate(clearPrefix = "'pref:'")
    public void clearPref() {}
  }

  static class QuotedPrefixService {

    @ZetaCached(key = "#id", keyPrefix = "'users:'")
    public String broken(String id) {
      return id;
    }
  }

  static class TriggerWithoutPatternService {

    @ZetaCached(key = "'orphan:' + #id", prewarm = WarmTrigger.LOCAL)
    public String broken(String id) {
      return id;
    }
  }

  @Test
  void explicitPatternsBindDeclaredTriggersAndDistinguishOffFromInherit() {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .freezePolicies(false)
        .warmProperties(warm -> {
          warm.setPrewarm(HeatTrigger.ANY);
          warm.setKeepWarm(HeatTrigger.ANY);
        })
        .build();
      AnnotationHarness harness = AnnotationHarness.create(fixture)
    ) {
      WarmService service = harness.proxy(new WarmService());
      PlanResolver resolver = harness.resolver();
      KeyPolicyStore policies = fixture.policyStore();
      DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
      beanFactory.registerSingleton("warmService", service);
      fixture.policyRegistry().fallbackLoader(k -> "fallback:" + k);
      new AnnotatedWarmLoader(beanFactory, resolver, fixture.policyRegistry()).bindAll();
      policies.validateAndFreeze();

      assertThat(service.loadAuto("42")).isEqualTo("v:42");
      assertThat(policies.resolve("auto:42").prewarm()).isEqualTo(HeatTrigger.LOCAL);
      assertThat(policies.resolve("auto:42").keepWarm()).isEqualTo(HeatTrigger.OFF);
      assertThat(policies.resolve("singleton").prewarm()).isEqualTo(HeatTrigger.CLUSTER);
      assertThat(policies.resolve("inh:9").prewarm()).isEqualTo(HeatTrigger.ANY);
      assertThat(policies.resolve("inh:9").keepWarm()).isEqualTo(HeatTrigger.ANY);
    }
  }

  @Test
  void triggerWithoutPatternFailsFastAtPlanResolution() {
    try (AnnotationHarness harness = AnnotationHarness.create()) {
      assertThatThrownBy(() -> harness.proxy(new TriggerWithoutPatternService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("without pattern");
    }
  }

  @Test
  void repeatableZetaPutWritesAllDeclaredKeysAndClearPrefixRemovesFamily() {
    try (ZetaFixture fixture = ZetaFixture.create(); AnnotationHarness harness = AnnotationHarness.create(fixture)) {
      WarmService service = harness.proxy(new WarmService());
      Zeta zeta = fixture.zeta();

      assertThat(service.saveBoth("7")).isEqualTo("saved:7");
      assertThat(zeta.<String>peek("first:7")).isEqualTo("saved:7");
      assertThat(zeta.<String>peek("second:7")).isEqualTo("saved:7");

      zeta.put("pref:1", "a", PutPolicy.localOnly());
      zeta.put("pref:2", "b", PutPolicy.localOnly());
      service.clearPref();
      assertThat(zeta.<String>peek("pref:1")).isNull();
      assertThat(zeta.<String>peek("pref:2")).isNull();
    }
  }

  @Test
  void invalidateImmediateBypassesTransactionDeferral() {
    try (ZetaFixture fixture = ZetaFixture.create(); AnnotationHarness harness = AnnotationHarness.create(fixture)) {
      WarmService service = harness.proxy(new WarmService());
      fixture.zeta().put("item:1", "present", PutPolicy.localOnly());

      TransactionSynchronizationManager.initSynchronization();
      try {
        service.evictNow("1");
        assertThat(fixture.zeta().<String>peek("item:1")).isNull();
        List<TransactionSynchronization> syncs = TransactionSynchronizationManager.getSynchronizations();
        assertThat(syncs).isEmpty();
      } finally {
        TransactionSynchronizationManager.clearSynchronization();
      }
    }
  }

  @Test
  void invalidateImmediateWithoutBeforeInvocationRunsAfterBodyAndAllowsResult() {
    try (ZetaFixture fixture = ZetaFixture.create(); AnnotationHarness harness = AnnotationHarness.create(fixture)) {
      WarmService service = harness.proxy(new WarmService());
      fixture.zeta().put("item:throw", "still-here", PutPolicy.localOnly());
      fixture.zeta().put("item:res-1", "evict-me", PutPolicy.localOnly());

      assertThatThrownBy(() -> service.evictNowAndThrow("throw"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("body failed");
      assertThat(fixture.zeta().<String>peek("item:throw")).isEqualTo("still-here");

      TransactionSynchronizationManager.initSynchronization();
      try {
        assertThat(service.evictByResult("res-1")).isEqualTo("res-1");
        assertThat(fixture.zeta().<String>peek("item:res-1")).isNull();
        assertThat(TransactionSynchronizationManager.getSynchronizations()).isEmpty();
      } finally {
        TransactionSynchronizationManager.clearSynchronization();
      }
    }
  }

  @Test
  void quotedLiteralKeyPrefixFailsFastAtPlanResolution() {
    try (AnnotationHarness harness = AnnotationHarness.create()) {
      assertThatThrownBy(() -> harness.proxy(new QuotedPrefixService()))
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasStackTraceContaining("single quotes");
    }
  }
}
