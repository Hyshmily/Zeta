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
package io.github.hyshmily.zeta.testkit;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import io.github.hyshmily.zeta.testkit.arch.ZetaArchitectureRules;
import io.github.hyshmily.zeta.testkit.junit.ZetaLoopbackTest;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.lang.reflect.Field;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/** Verifies positive and negative behavior of {@link ZetaArchitectureRules} against minimal fixture classes. */
@ZetaUnitTest
class ZetaArchitectureRulesTest {

  private static final ClassFileImporter IMPORTER = new ClassFileImporter();

  @Test
  void acceptsCleanFixtureClasses() {
    JavaClasses clean = IMPORTER.importClasses(CleanFixture.class);
    assertThatCode(() -> {
      ZetaArchitectureRules.noJunitAssertions().check(clean);
      ZetaArchitectureRules.noReflectionInTests(Set.of()).check(clean);
      ZetaArchitectureRules.noConsoleOutputInTests().check(clean);
      ZetaArchitectureRules.noBareNewThreadInTests(Set.of()).check(clean);
      ZetaArchitectureRules.noPerClassLifecycleInTests().check(clean);
      ZetaArchitectureRules.noRawDisabledInTests().check(clean);
      ZetaArchitectureRules.noUncontrolledRandomInUnitTests(Set.of()).check(clean);
      ZetaArchitectureRules.noCurrentTimeMillisOutsideTimeSource().check(clean);
      ZetaArchitectureRules.noNanoTimeOutsideAllowed().check(clean);
      ZetaArchitectureRules.topLevelTestsHaveLayeredAnnotation(Set.of()).check(
        IMPORTER.importClasses(ZetaArchitectureRulesTest.class)
      );
      ZetaArchitectureRules.loopbackAnnotationOnlyOnITClasses().check(IMPORTER.importClasses(ValidLoopbackIT.class));
    }).doesNotThrowAnyException();
  }

  @Test
  void rejectsEachForbiddenTestPattern() {
    assertThatThrownBy(() ->
      ZetaArchitectureRules.noJunitAssertions().check(IMPORTER.importClasses(JunitAssertionFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noReflectionInTests(Set.of()).check(IMPORTER.importClasses(ReflectionFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noConsoleOutputInTests().check(IMPORTER.importClasses(ConsoleFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noBareNewThreadInTests(Set.of()).check(IMPORTER.importClasses(BareThreadFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noPerClassLifecycleInTests().check(IMPORTER.importClasses(PerClassFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noRawDisabledInTests().check(IMPORTER.importClasses(DisabledFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noUncontrolledRandomInUnitTests(Set.of()).check(IMPORTER.importClasses(RandomFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noUncontrolledRandomInUnitTests(Set.of()).check(
        IMPORTER.importClasses(RandomHelperFixture.class)
      )
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noCurrentTimeMillisOutsideTimeSource().check(IMPORTER.importClasses(ClockFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.noNanoTimeOutsideAllowed().check(IMPORTER.importClasses(ClockFixture.class))
    ).isInstanceOf(AssertionError.class);

    assertThatThrownBy(() ->
      ZetaArchitectureRules.loopbackAnnotationOnlyOnITClasses().check(
        IMPORTER.importClasses(MisnamedLoopbackTest.class)
      )
    ).isInstanceOf(AssertionError.class);
  }

  @Test
  void honorsAllowlists() {
    JavaClasses reflection = IMPORTER.importClasses(ReflectionFixture.class);
    assertThatCode(() ->
      ZetaArchitectureRules.noReflectionInTests(Set.of(ReflectionFixture.class.getName())).check(reflection)
    ).doesNotThrowAnyException();

    JavaClasses clock = IMPORTER.importClasses(ClockFixture.class);
    assertThatCode(() -> {
      ZetaArchitectureRules.noCurrentTimeMillisOutsideTimeSource(ClockFixture.class.getName()).check(clock);
      ZetaArchitectureRules.noNanoTimeOutsideAllowed(ClockFixture.class.getName()).check(clock);
    }).doesNotThrowAnyException();
  }

  @ZetaUnitTest
  static class CleanFixture {

    int compute() {
      return 1 + 1;
    }
  }

  static class JunitAssertionFixture {

    void check() {
      Assertions.assertTrue(true);
    }
  }

  static class ReflectionFixture {

    private int secret;

    void poke() throws Exception {
      Field field = ReflectionFixture.class.getDeclaredField("secret");
      field.setAccessible(true);
    }
  }

  static class ConsoleFixture {

    void print() {
      System.out.println("noise");
    }
  }

  static class BareThreadFixture {

    Thread spawn() {
      return new Thread(() -> {});
    }
  }

  @TestInstance(TestInstance.Lifecycle.PER_CLASS)
  static class PerClassFixture {}

  @Disabled("raw disabled fixture")
  static class DisabledFixture {}

  @ZetaUnitTest
  static class RandomFixture {

    int sample() {
      return new Random().nextInt() + ThreadLocalRandom.current().nextInt();
    }
  }

  static class RandomHelperFixture {

    int sample() {
      return new Random().nextInt();
    }
  }

  static class ClockFixture {

    long wall() {
      return System.currentTimeMillis();
    }

    long nano() {
      return System.nanoTime();
    }
  }

  @ZetaLoopbackTest
  static class ValidLoopbackIT {}

  @ZetaLoopbackTest
  static class MisnamedLoopbackTest {}
}
