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
package io.github.hyshmily.zeta.testkit.arch;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.JavaConstructorCall;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaMethodCall;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.domain.JavaType;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.AccessibleObject;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.ThreadLocalRandom;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.TestInstance;

/** Shared ArchUnit production and test-hygiene rules for Zeta modules. */
public final class ZetaArchitectureRules {

  private static final String JQWIK_TAG = "net.jqwik.api.Tag";
  private static final String JQWIK_PROPERTY = "net.jqwik.api.Property";
  private static final String JUNIT_ASSERTIONS = "org.junit.jupiter.api.Assertions";
  private static final String DISABLED_ANNOTATION = "org.junit.jupiter.api.Disabled";
  private static final String INTERNAL_ANNOTATION = "io.github.hyshmily.zeta.util.Internal";
  private static final String REFLECTION_TEST_UTILS = "org.springframework.test.util.ReflectionTestUtils";
  private static final String ZETA_LOOPBACK_TEST = "io.github.hyshmily.zeta.testkit.junit.ZetaLoopbackTest";
  private static final Set<String> DECLARED_MEMBER_LOOKUPS = Set.of(
    "getDeclaredField",
    "getDeclaredFields",
    "getDeclaredMethod",
    "getDeclaredMethods",
    "getDeclaredConstructor",
    "getDeclaredConstructors"
  );
  private static final List<String> LAYERED_ANNOTATIONS = List.of(
    "io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest",
    "io.github.hyshmily.zeta.testkit.junit.ZetaContractTest",
    "io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest",
    "io.github.hyshmily.zeta.testkit.junit.ZetaLoopbackTest",
    "io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest"
  );
  private static final List<String> TEST_METHOD_ANNOTATIONS = List.of(
    "org.junit.jupiter.api.Test",
    "org.junit.jupiter.params.ParameterizedTest",
    "org.junit.jupiter.api.RepeatedTest",
    "org.junit.jupiter.api.TestFactory",
    "org.junit.jupiter.api.TestTemplate"
  );

  private ZetaArchitectureRules() {
    throw new AssertionError("No ZetaArchitectureRules instances");
  }

  /** Imports only the declaring module's {@code target/classes} directory so dependency JARs are excluded. */
  public static JavaClasses importModuleMainClasses(Class<?> anchorTestClass) {
    Path classesDir = resolveModuleTargetDir(anchorTestClass, "classes");
    return new ClassFileImporter().importPath(classesDir);
  }

  /** Imports only the declaring module's {@code target/test-classes} directory so dependency JARs are excluded. */
  public static JavaClasses importModuleTestClasses(Class<?> anchorTestClass) {
    Path testClassesDir = resolveModuleTargetDir(anchorTestClass, "test-classes");
    return new ClassFileImporter().importPath(testClassesDir);
  }

  /** Ensures effectively public non-{@code @Internal} API signatures never expose {@code @Internal} types. */
  public static ArchRule noInternalLeakOnPublicApi() {
    return classes()
      .that(effectivelyPublicAndNotInternal())
      .should(
        new ArchCondition<>("not expose @Internal types on public non-@Internal members") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            for (JavaMethod method : type.getMethods()) {
              if (!isPublicApiMember(method.getModifiers(), method.isAnnotatedWith(INTERNAL_ANNOTATION))) {
                continue;
              }
              checkType(method, "return type", method.getReturnType(), events);
              for (JavaType paramType : method.getParameterTypes()) {
                checkType(method, "parameter type", paramType, events);
              }
              for (JavaClass thrown : method.getThrowsClause().getTypes()) {
                checkType(method, "thrown exception type", thrown, events);
              }
            }
            for (JavaConstructor constructor : type.getConstructors()) {
              if (!isPublicApiMember(constructor.getModifiers(), constructor.isAnnotatedWith(INTERNAL_ANNOTATION))) {
                continue;
              }
              for (JavaType paramType : constructor.getParameterTypes()) {
                checkType(constructor, "parameter type", paramType, events);
              }
              for (JavaClass thrown : constructor.getThrowsClause().getTypes()) {
                checkType(constructor, "thrown exception type", thrown, events);
              }
            }
            for (JavaField field : type.getFields()) {
              if (!isPublicApiMember(field.getModifiers(), field.isAnnotatedWith(INTERNAL_ANNOTATION))) {
                continue;
              }
              checkType(field, "field type", field.getType(), events);
            }
            type.getSuperclass().ifPresent(superclass -> checkType(type, "superclass", superclass, events));
            for (JavaType iface : type.getInterfaces()) {
              checkType(type, "interface", iface, events);
            }
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Ensures top-level {@code io.github.hyshmily.zeta.*} package slices are free of dependency cycles. */
  public static ArchRule slicesFreeOfCycles() {
    return slicesFreeOfCycles("io.github.hyshmily.zeta.(*)..");
  }

  /**
   * Ensures the package slices matched by {@code packagePattern} are free of dependency cycles.
   *
   * @param packagePattern an ArchUnit slice pattern such as {@code "io.github.hyshmily.zeta.worker.(*).."}
   * @return the cycle-free rule
   */
  public static ArchRule slicesFreeOfCycles(String packagePattern) {
    return slices().matching(packagePattern).should().beFreeOfCycles();
  }

  /** Ensures {@code common} never imports {@code worker} classes or gRPC types. */
  public static ArchRule commonDoesNotImportWorkerOrGrpc() {
    return noClasses()
      .should()
      .dependOnClassesThat()
      .resideInAnyPackage("io.github.hyshmily.zeta.worker..", "io.grpc..");
  }

  /** Ensures {@code worker} never imports gRPC types directly. */
  public static ArchRule workerDoesNotDependOnGrpcDirectly() {
    return noClasses()
      .that()
      .resideInAPackage("io.github.hyshmily.zeta.worker..")
      .should()
      .dependOnClassesThat()
      .resideInAPackage("io.grpc..");
  }

  /** Ensures core cache and algorithm packages stay independent of Spring and gRPC. */
  public static ArchRule coreCacheAndAlgorithmsIndependentOfSpringAndGrpc() {
    return coreCacheAndAlgorithmsIndependentOfSpringAndGrpc(Set.of());
  }

  /**
   * Ensures core cache and algorithm packages stay independent of gRPC and (outside
   * {@code allowedSpringClasses}) Spring.
   */
  public static ArchRule coreCacheAndAlgorithmsIndependentOfSpringAndGrpc(Set<String> allowedSpringClasses) {
    return classes()
      .that()
      .resideInAnyPackage(
        "io.github.hyshmily.zeta.cache..",
        "io.github.hyshmily.zeta.hotkeydetector..",
        "io.github.hyshmily.zeta.counter..",
        "io.github.hyshmily.zeta.heat..",
        "io.github.hyshmily.zeta.sharding..",
        "io.github.hyshmily.zeta.policy..",
        "io.github.hyshmily.zeta.transport.wire..",
        "io.github.hyshmily.zeta.reporting..",
        "io.github.hyshmily.zeta.scheduler..",
        "io.github.hyshmily.zeta.sync..",
        "io.github.hyshmily.zeta.util.."
      )
      .should(
        new ArchCondition<>("not depend on gRPC or disallowed Spring types") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            boolean springAllowed = allowedSpringClasses.contains(type.getName());
            type
              .getDirectDependenciesFromSelf()
              .forEach(dependency -> {
                String target = dependency.getTargetClass().getName();
                if (target.startsWith("io.grpc.")) {
                  events.add(
                    SimpleConditionEvent.violated(dependency, type.getName() + " depends on gRPC type " + target)
                  );
                } else if (!springAllowed && target.startsWith("org.springframework.")) {
                  events.add(
                    SimpleConditionEvent.violated(dependency, type.getName() + " depends on Spring type " + target)
                  );
                }
              });
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Bans legacy {@code javax.annotation.*} (JSR-305) imports in Zeta classes; use JSpecify instead. */
  public static ArchRule noLegacyJsr305Annotations() {
    return noClasses()
      .should()
      .dependOnClassesThat()
      .resideInAPackage("javax.annotation..")
      .because(
        "legacy JSR-305 annotations are banned in Zeta sources; use JSpecify (org.jspecify.annotations) or Error Prone @GuardedBy instead"
      );
  }

  /** Bans {@link System#currentTimeMillis()} outside {@code allowedClassNames}. */
  public static ArchRule noCurrentTimeMillisOutsideTimeSource(String... allowedClassNames) {
    return noClasses()
      .that(notIn(Set.of(allowedClassNames)))
      .should()
      .callMethod(System.class, "currentTimeMillis")
      .allowEmptyShould(true);
  }

  /** Bans {@link System#nanoTime()} outside {@code allowedClassNames}. */
  public static ArchRule noNanoTimeOutsideAllowed(String... allowedClassNames) {
    return noClasses()
      .that(notIn(Set.of(allowedClassNames)))
      .should()
      .callMethod(System.class, "nanoTime")
      .allowEmptyShould(true);
  }

  /** Bans {@code org.junit.jupiter.api.Assertions} in favor of AssertJ. */
  public static ArchRule noJunitAssertions() {
    return noClasses().should().dependOnClassesThat().haveFullyQualifiedName(JUNIT_ASSERTIONS).allowEmptyShould(true);
  }

  /** Bans reflection helpers and {@code ReflectionTestUtils} in test classes outside {@code allowedClasses}. */
  public static ArchRule noReflectionInTests(Set<String> allowedClasses) {
    return classes()
      .that(notIn(allowedClasses))
      .should(
        new ArchCondition<>("not use reflective access or ReflectionTestUtils") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            for (JavaMethodCall call : type.getMethodCallsFromSelf()) {
              String name = call.getTarget().getName();
              JavaClass owner = call.getTargetOwner();
              boolean classMemberLookup = owner.isEquivalentTo(Class.class) && DECLARED_MEMBER_LOOKUPS.contains(name);
              boolean accessibleToggle =
                owner.isAssignableTo(AccessibleObject.class) &&
                (name.equals("setAccessible") || name.equals("trySetAccessible"));
              boolean methodHandleLookup = owner.isEquivalentTo(MethodHandles.class) && name.equals("privateLookupIn");
              if (classMemberLookup || accessibleToggle || methodHandleLookup) {
                events.add(
                  SimpleConditionEvent.violated(call, type.getName() + " uses reflection: " + call.getDescription())
                );
              }
            }
            type
              .getDirectDependenciesFromSelf()
              .forEach(dep -> {
                String target = dep.getTargetClass().getName();
                if (target.equals("java.lang.invoke.VarHandle")) {
                  events.add(
                    SimpleConditionEvent.violated(
                      dep,
                      type.getName() + " depends on VarHandle: " + dep.getDescription()
                    )
                  );
                } else if (target.equals(REFLECTION_TEST_UTILS)) {
                  events.add(
                    SimpleConditionEvent.violated(dep, type.getName() + " references " + REFLECTION_TEST_UTILS)
                  );
                }
              });
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Bans direct {@link System#out} and {@link System#err} access in test classes. */
  public static ArchRule noConsoleOutputInTests() {
    return classes()
      .should(
        new ArchCondition<>("not access System.out or System.err") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            type
              .getFieldAccessesFromSelf()
              .forEach(access -> {
                String name = access.getTarget().getName();
                if (
                  access.getTargetOwner().isEquivalentTo(System.class) && (name.equals("out") || name.equals("err"))
                ) {
                  events.add(SimpleConditionEvent.violated(access, type.getName() + " accesses System." + name));
                }
              });
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Bans direct {@code new Thread(...)} construction in test classes outside {@code allowedClasses}. */
  public static ArchRule noBareNewThreadInTests(Set<String> allowedClasses) {
    return classes()
      .that(notIn(allowedClasses))
      .should(
        new ArchCondition<>("not instantiate bare java.lang.Thread") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            for (JavaConstructorCall call : type.getConstructorCallsFromSelf()) {
              if (call.getTargetOwner().isEquivalentTo(Thread.class)) {
                events.add(
                  SimpleConditionEvent.violated(
                    call,
                    type.getName() + " invokes new Thread(...): " + call.getDescription()
                  )
                );
              }
            }
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Bans {@code @TestInstance(Lifecycle.PER_CLASS)} in test classes. */
  public static ArchRule noPerClassLifecycleInTests() {
    return classes()
      .should(
        new ArchCondition<>("not declare @TestInstance(Lifecycle.PER_CLASS)") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            Optional<TestInstance> annotation = type.tryGetAnnotationOfType(TestInstance.class);
            if (annotation.isPresent() && annotation.get().value() == TestInstance.Lifecycle.PER_CLASS) {
              events.add(SimpleConditionEvent.violated(type, type.getName() + " uses @TestInstance(PER_CLASS)"));
            }
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Bans raw JUnit {@code @Disabled} in favor of {@code @Quarantined}. */
  public static ArchRule noRawDisabledInTests() {
    return classes()
      .should(
        new ArchCondition<>("not use raw @Disabled (use @Quarantined instead)") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            if (type.isAnnotatedWith(DISABLED_ANNOTATION)) {
              events.add(SimpleConditionEvent.violated(type, type.getName() + " is annotated with raw @Disabled"));
            }
            for (JavaMethod method : type.getMethods()) {
              if (method.isAnnotatedWith(DISABLED_ANNOTATION)) {
                events.add(
                  SimpleConditionEvent.violated(method, method.getFullName() + " is annotated with raw @Disabled")
                );
              }
            }
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Bans uncontrolled randomness in tests, including jqwik {@code @Property}, {@code @Nested}, and helper classes. */
  public static ArchRule noUncontrolledRandomInUnitTests(Set<String> allowedClasses) {
    return classes()
      .that(notIn(allowedClasses))
      .should(
        new ArchCondition<>("not use uncontrolled randomness in Zeta tests") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            for (JavaConstructorCall call : type.getConstructorCallsFromSelf()) {
              JavaClass owner = call.getTargetOwner();
              boolean unseededRandom =
                owner.isEquivalentTo(Random.class) && call.getTarget().getRawParameterTypes().isEmpty();
              boolean unseededSplittable =
                owner.isEquivalentTo(SplittableRandom.class) && call.getTarget().getRawParameterTypes().isEmpty();
              boolean secureRandom = owner.isEquivalentTo(SecureRandom.class);
              if (unseededRandom || unseededSplittable || secureRandom) {
                events.add(
                  SimpleConditionEvent.violated(
                    call,
                    type.getName() + " constructs uncontrolled randomness: " + call.getDescription()
                  )
                );
              }
            }
            for (JavaMethodCall call : type.getMethodCallsFromSelf()) {
              String name = call.getTarget().getName();
              JavaClass owner = call.getTargetOwner();
              boolean mathRandom = owner.isEquivalentTo(Math.class) && name.equals("random");
              boolean tlrCurrent = owner.isEquivalentTo(ThreadLocalRandom.class) && name.equals("current");
              boolean defaultGenerator = owner.isEquivalentTo(RandomGenerator.class) && name.equals("getDefault");
              if (mathRandom || tlrCurrent || defaultGenerator) {
                events.add(
                  SimpleConditionEvent.violated(
                    call,
                    type.getName() + " uses uncontrolled randomness: " + call.getDescription()
                  )
                );
              }
            }
          }
        }
      )
      .allowEmptyShould(true);
  }

  /**
   * Ensures every concrete top-level Jupiter test class carries one of the five layered Zeta test
   * annotations, and every concrete top-level jqwik {@code @Property} class carries
   * {@code @net.jqwik.api.Tag}.
   */
  public static ArchRule topLevelTestsHaveLayeredAnnotation(Set<String> excludedClasses) {
    return classes()
      .that(isConcreteTopLevelTestOrPropertyClass().and(notIn(excludedClasses)))
      .should(
        new ArchCondition<>("be annotated with a layered Zeta test annotation (or jqwik @Tag)") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            if (hasMethodAnnotatedWith(type, JQWIK_PROPERTY)) {
              if (!type.isAnnotatedWith(JQWIK_TAG) && !type.isMetaAnnotatedWith(JQWIK_TAG)) {
                events.add(
                  SimpleConditionEvent.violated(type, type.getName() + " has @Property without @net.jqwik.api.Tag")
                );
              }
              return;
            }
            if (!hasLayeredAnnotation(type)) {
              events.add(
                SimpleConditionEvent.violated(type, type.getName() + " is missing a layered @Zeta*Test annotation")
              );
            }
          }
        }
      )
      .allowEmptyShould(true);
  }

  /** Ensures {@code @ZetaLoopbackTest} is only placed on {@code *IT} classes executed by Failsafe. */
  public static ArchRule loopbackAnnotationOnlyOnITClasses() {
    return classes()
      .that()
      .areAnnotatedWith(ZETA_LOOPBACK_TEST)
      .or()
      .areMetaAnnotatedWith(ZETA_LOOPBACK_TEST)
      .should(
        new ArchCondition<>("be named *IT so Failsafe executes them") {
          @Override
          public void check(JavaClass type, ConditionEvents events) {
            if (!type.getSimpleName().endsWith("IT")) {
              events.add(
                SimpleConditionEvent.violated(
                  type,
                  type.getName() + " carries @ZetaLoopbackTest but does not end with IT"
                )
              );
            }
          }
        }
      )
      .allowEmptyShould(true);
  }

  private static boolean isPublicApiMember(Set<JavaModifier> modifiers, boolean internal) {
    return (
      modifiers.contains(JavaModifier.PUBLIC) &&
      !modifiers.contains(JavaModifier.SYNTHETIC) &&
      !modifiers.contains(JavaModifier.BRIDGE) &&
      !internal
    );
  }

  private static void checkType(Object member, String role, JavaType type, ConditionEvents events) {
    for (JavaClass rawType : type.getAllInvolvedRawTypes()) {
      if (rawType.isAnnotatedWith(INTERNAL_ANNOTATION)) {
        events.add(
          SimpleConditionEvent.violated(member, member + " exposes @Internal " + role + " " + rawType.getName())
        );
      }
    }
  }

  private static Path resolveModuleTargetDir(Class<?> anchorTestClass, String targetSubdir) {
    try {
      URL location = anchorTestClass.getProtectionDomain().getCodeSource().getLocation();
      if (location != null) {
        URI uri = location.toURI();
        if ("file".equalsIgnoreCase(uri.getScheme())) {
          Path codeSource = Path.of(uri);
          Path candidate = codeSource.getParent() != null ? codeSource.getParent().resolve(targetSubdir) : codeSource;
          if (Files.isDirectory(candidate)) {
            return candidate;
          }
        }
      }
    } catch (Exception ignored) {
      // Fall through to module-relative default.
    }
    return Path.of("target", targetSubdir);
  }

  private static DescribedPredicate<JavaClass> effectivelyPublicAndNotInternal() {
    return new DescribedPredicate<>("effectively public and not annotated or enclosed by @Internal") {
      @Override
      public boolean test(JavaClass input) {
        JavaClass current = input;
        for (;;) {
          if (!current.getModifiers().contains(JavaModifier.PUBLIC) || current.isAnnotatedWith(INTERNAL_ANNOTATION)) {
            return false;
          }
          Optional<JavaClass> enclosing = current.getEnclosingClass();
          if (enclosing.isEmpty()) {
            return true;
          }
          current = enclosing.get();
        }
      }
    };
  }

  private static boolean hasLayeredAnnotation(JavaClass type) {
    for (String annotation : LAYERED_ANNOTATIONS) {
      if (type.isAnnotatedWith(annotation) || type.isMetaAnnotatedWith(annotation)) {
        return true;
      }
    }
    return false;
  }

  private static boolean hasMethodAnnotatedWith(JavaClass type, String annotation) {
    for (JavaMethod method : type.getMethods()) {
      if (method.isAnnotatedWith(annotation)) {
        return true;
      }
    }
    return false;
  }

  private static DescribedPredicate<JavaClass> isConcreteTopLevelTestOrPropertyClass() {
    return new DescribedPredicate<>("concrete top-level class with JUnit test or jqwik @Property methods") {
      @Override
      public boolean test(JavaClass input) {
        if (input.getEnclosingClass().isPresent() || input.getModifiers().contains(JavaModifier.ABSTRACT)) {
          return false;
        }
        if (hasMethodAnnotatedWith(input, JQWIK_PROPERTY)) {
          return true;
        }
        for (String annotation : TEST_METHOD_ANNOTATIONS) {
          if (hasMethodAnnotatedWith(input, annotation)) {
            return true;
          }
        }
        return false;
      }
    };
  }

  private static DescribedPredicate<JavaClass> notIn(Set<String> allowedClasses) {
    return new DescribedPredicate<>("not in " + allowedClasses) {
      @Override
      public boolean test(JavaClass input) {
        return !allowedClasses.contains(input.getName());
      }
    };
  }
}
