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
package io.github.hyshmily.zeta.it;

import com.tngtech.archunit.core.domain.JavaClasses;
import io.github.hyshmily.zeta.testkit.arch.ZetaArchitectureRules;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Enforces shared bytecode test-hygiene rules on {@code integration-tests} with empty allowlists. */
@ZetaUnitTest
class IntegrationArchitectureRulesTest {

  private static final JavaClasses IT_TESTS = ZetaArchitectureRules.importModuleTestClasses(
    IntegrationArchitectureRulesTest.class
  );

  @Test
  void testsUseAssertJInsteadOfJunitAssertions() {
    ZetaArchitectureRules.noJunitAssertions().check(IT_TESTS);
  }

  @Test
  void testsDoNotUseReflection() {
    ZetaArchitectureRules.noReflectionInTests(Set.of()).check(IT_TESTS);
  }

  @Test
  void testsDoNotWriteToConsole() {
    ZetaArchitectureRules.noConsoleOutputInTests().check(IT_TESTS);
  }

  @Test
  void testsDoNotConstructBareThreads() {
    ZetaArchitectureRules.noBareNewThreadInTests(Set.of()).check(IT_TESTS);
  }

  @Test
  void testsDoNotUsePerClassLifecycle() {
    ZetaArchitectureRules.noPerClassLifecycleInTests().check(IT_TESTS);
  }

  @Test
  void testsDoNotUseRawDisabled() {
    ZetaArchitectureRules.noRawDisabledInTests().check(IT_TESTS);
  }

  @Test
  void unitTestsDoNotUseUncontrolledRandomness() {
    ZetaArchitectureRules.noUncontrolledRandomInUnitTests(Set.of()).check(IT_TESTS);
  }

  @Test
  void topLevelTestsCarryLayeredAnnotation() {
    ZetaArchitectureRules.topLevelTestsHaveLayeredAnnotation(Set.of()).check(IT_TESTS);
  }

  @Test
  void loopbackAnnotationOnlyOnITClasses() {
    ZetaArchitectureRules.loopbackAnnotationOnlyOnITClasses().check(IT_TESTS);
  }
}
