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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** Failsafe packaging gate: every packaged JAR must exclude the JUnit Platform test configuration. */
@ZetaIntegrationTest
class PackagingHygieneIT {

  @Test
  void packagedJarsExcludeJunitPlatformProperties() throws IOException {
    Path repoRoot = TestHygieneTest.locateRepoRoot();
    List<String> violations = new ArrayList<>();
    int inspected = 0;
    for (String module : TestHygieneTest.MODULES) {
      Path targetDir = repoRoot.resolve(module).resolve("target");
      if (!Files.isDirectory(targetDir)) {
        continue;
      }
      try (Stream<Path> entries = Files.list(targetDir)) {
        for (Path jar : entries.filter(p -> p.getFileName().toString().endsWith(".jar")).toList()) {
          inspected++;
          try (JarFile jarFile = new JarFile(jar.toFile())) {
            Enumeration<JarEntry> jarEntries = jarFile.entries();
            while (jarEntries.hasMoreElements()) {
              String name = jarEntries.nextElement().getName();
              if (name.equals("junit-platform.properties") || name.endsWith("/junit-platform.properties")) {
                violations.add(repoRoot.relativize(jar.toAbsolutePath().normalize()) + " contains " + name);
              }
            }
          }
        }
      }
    }
    assertThat(inspected).as("packaged JARs inspected under the reactor").isPositive();
    assertThat(violations).as("JARs containing junit-platform.properties").isEmpty();
  }
}
