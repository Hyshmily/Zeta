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
package io.github.hyshmily.zeta.worker;

import com.tngtech.archunit.core.domain.JavaClasses;
import io.github.hyshmily.zeta.testkit.arch.ZetaArchitectureRules;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Enforces shared production ArchUnit rules on {@code worker} main classes. */
@ZetaUnitTest
class WorkerArchitectureRulesTest {

  private static final JavaClasses WORKER_MAIN = ZetaArchitectureRules.importModuleMainClasses(
    WorkerArchitectureRulesTest.class
  );
  private static final JavaClasses WORKER_TEST = ZetaArchitectureRules.importModuleTestClasses(
    WorkerArchitectureRulesTest.class
  );

  @Test
  void noLegacyJsr305Annotations() {
    ZetaArchitectureRules.noLegacyJsr305Annotations().check(WORKER_MAIN);
  }

  @Test
  void productionClockAccessUsesTimeSourceOutsideAllowedDefaults() {
    ZetaArchitectureRules.noCurrentTimeMillisOutsideTimeSource(
      "io.github.hyshmily.zeta.worker.dispatch.connection.WorkerEpochStore"
    ).check(WORKER_MAIN);
  }

  @Test
  void productionNanoTimeIsRestrictedToAllowedDefaults() {
    ZetaArchitectureRules.noNanoTimeOutsideAllowed(
      "io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher",
      "io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler",
      "io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics"
    ).check(WORKER_MAIN);
  }

  @Test
  void topLevelSlicesAreFreeOfCycles() {
    ZetaArchitectureRules.slicesFreeOfCycles("io.github.hyshmily.zeta.worker.(*)..").check(WORKER_MAIN);
  }

  @Test
  void workerDoesNotDependOnGrpcDirectly() {
    ZetaArchitectureRules.workerDoesNotDependOnGrpcDirectly().check(WORKER_MAIN);
  }

  @Test
  void testHygieneRulesPassWithEmptyAllowlists() {
    ZetaArchitectureRules.noJunitAssertions().check(WORKER_TEST);
    ZetaArchitectureRules.noReflectionInTests(Set.of()).check(WORKER_TEST);
    ZetaArchitectureRules.noConsoleOutputInTests().check(WORKER_TEST);
    ZetaArchitectureRules.noBareNewThreadInTests(Set.of()).check(WORKER_TEST);
    ZetaArchitectureRules.noPerClassLifecycleInTests().check(WORKER_TEST);
    ZetaArchitectureRules.noRawDisabledInTests().check(WORKER_TEST);
    ZetaArchitectureRules.noUncontrolledRandomInUnitTests(Set.of()).check(WORKER_TEST);
    ZetaArchitectureRules.topLevelTestsHaveLayeredAnnotation(Set.of()).check(WORKER_TEST);
    ZetaArchitectureRules.loopbackAnnotationOnlyOnITClasses().check(WORKER_TEST);
  }
}
