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
package io.github.hyshmily.zeta.transport.grpc;

import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.core.domain.JavaClasses;
import io.github.hyshmily.zeta.testkit.arch.ZetaArchitectureRules;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppLinks;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Enforces shared production architecture rules across {@code transport-grpc} main classes. */
@ZetaUnitTest
class TransportArchitectureRulesTest {

  private static final JavaClasses MAIN_CLASSES = ZetaArchitectureRules.importModuleMainClasses(
    TransportArchitectureRulesTest.class
  );
  private static final JavaClasses TEST_CLASSES = ZetaArchitectureRules.importModuleTestClasses(
    TransportArchitectureRulesTest.class
  );

  @Test
  void noLegacyJsr305Annotations() {
    ZetaArchitectureRules.noLegacyJsr305Annotations().check(MAIN_CLASSES);
  }

  @Test
  void noCurrentTimeMillisOutsideTimeSource() {
    ZetaArchitectureRules.noCurrentTimeMillisOutsideTimeSource().check(MAIN_CLASSES);
  }

  @Test
  void noNanoTimeOutsideAllowed() {
    ZetaArchitectureRules.noNanoTimeOutsideAllowed(GrpcAppLinks.class.getName(), GrpcTransport.class.getName()).check(
      MAIN_CLASSES
    );
  }

  @Test
  void moduleSlicesAreFreeOfCycles() {
    slices()
      .matching("io.github.hyshmily.zeta.transport.grpc.(*)..")
      .should()
      .beFreeOfCycles()
      .allowEmptyShould(true)
      .check(MAIN_CLASSES);
  }

  @Test
  void noInternalLeakOnPublicApi() {
    ZetaArchitectureRules.noInternalLeakOnPublicApi().check(MAIN_CLASSES);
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
