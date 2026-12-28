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
package io.github.hyshmily.zeta;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.library.dependencies.SlicesRuleDefinition;
import io.github.hyshmily.zeta.testkit.arch.ZetaArchitectureRules;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Enforces production ArchUnit boundaries across {@code common} main classes. */
@ZetaUnitTest
class CommonArchitectureRulesTest {

  private static final JavaClasses MAIN_CLASSES = ZetaArchitectureRules.importModuleMainClasses(
    CommonArchitectureRulesTest.class
  );
  private static final JavaClasses TEST_CLASSES = ZetaArchitectureRules.importModuleTestClasses(
    CommonArchitectureRulesTest.class
  );

  private static final Set<String> ALLOWED_SPRING_CORE_CLASSES = Set.of(
    "io.github.hyshmily.zeta.cache.AccessCounter",
    "io.github.hyshmily.zeta.cache.BroadcastBuffer",
    "io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport",
    "io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport$SpringTxBridge",
    "io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport$SpringTxBridge$1",
    "io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker",
    "io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker$Spec",
    "io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper",
    "io.github.hyshmily.zeta.counter.WaveCounter",
    "io.github.hyshmily.zeta.sync.DecisionProperties",
    "io.github.hyshmily.zeta.sync.local.CacheSyncProperties"
  );

  private static final String[] ALLOWED_NANO_TIME_CLASSES = {
    "io.github.hyshmily.zeta.util.TimeSource",
    "io.github.hyshmily.zeta.util.executor.PeriodicScheduler",
    "io.github.hyshmily.zeta.reporting.DefaultKeyReporter",
    "io.github.hyshmily.zeta.counter.WaveCounter",
  };

  @Test
  void cleanSubHierarchiesFreeOfCycles() {
    SlicesRuleDefinition.slices()
      .matching("io.github.hyshmily.zeta.transport.(*)..")
      .should()
      .beFreeOfCycles()
      .allowEmptyShould(true)
      .check(MAIN_CLASSES);
    SlicesRuleDefinition.slices()
      .matching("io.github.hyshmily.zeta.util.(*)..")
      .should()
      .beFreeOfCycles()
      .allowEmptyShould(true)
      .check(MAIN_CLASSES);
    SlicesRuleDefinition.slices()
      .matching("io.github.hyshmily.zeta.hotkeydetector.(*)..")
      .should()
      .beFreeOfCycles()
      .allowEmptyShould(true)
      .check(MAIN_CLASSES);
    SlicesRuleDefinition.slices()
      .matching("io.github.hyshmily.zeta.cache.cachesupport.(*)..")
      .should()
      .beFreeOfCycles()
      .allowEmptyShould(true)
      .check(MAIN_CLASSES);
  }

  @Test
  void commonDoesNotImportWorkerOrGrpc() {
    ZetaArchitectureRules.commonDoesNotImportWorkerOrGrpc().check(MAIN_CLASSES);
  }

  @Test
  void noInternalLeakOnPublicApi() {
    ZetaArchitectureRules.noInternalLeakOnPublicApi().check(MAIN_CLASSES);
  }

  @Test
  void coreCacheAndAlgorithmsIndependentOfSpringAndGrpc() {
    ZetaArchitectureRules.coreCacheAndAlgorithmsIndependentOfSpringAndGrpc(ALLOWED_SPRING_CORE_CLASSES).check(
      MAIN_CLASSES
    );
  }

  @Test
  void noLegacyJsr305Annotations() {
    ZetaArchitectureRules.noLegacyJsr305Annotations().check(MAIN_CLASSES);
  }

  @Test
  void noCurrentTimeMillisOutsideTimeSource() {
    ZetaArchitectureRules.noCurrentTimeMillisOutsideTimeSource("io.github.hyshmily.zeta.util.TimeSource").check(
      MAIN_CLASSES
    );
  }

  @Test
  void noNanoTimeOutsideAllowed() {
    ZetaArchitectureRules.noNanoTimeOutsideAllowed(ALLOWED_NANO_TIME_CLASSES).check(MAIN_CLASSES);
  }

  @Test
  void testHygieneRulesPassWithEmptyAllowlists() {
    ZetaArchitectureRules.noJunitAssertions().check(TEST_CLASSES);
    ZetaArchitectureRules.noReflectionInTests(Set.of()).check(TEST_CLASSES);
    ZetaArchitectureRules.noConsoleOutputInTests().check(TEST_CLASSES);
    ZetaArchitectureRules.noBareNewThreadInTests(Set.of()).check(TEST_CLASSES);
    ZetaArchitectureRules.noPerClassLifecycleInTests().check(TEST_CLASSES);
    ZetaArchitectureRules.noRawDisabledInTests().check(TEST_CLASSES);
    ZetaArchitectureRules.noUncontrolledRandomInUnitTests(Set.of()).check(TEST_CLASSES);
    ZetaArchitectureRules.topLevelTestsHaveLayeredAnnotation(Set.of()).check(TEST_CLASSES);
    ZetaArchitectureRules.loopbackAnnotationOnlyOnITClasses().check(TEST_CLASSES);
  }
}
