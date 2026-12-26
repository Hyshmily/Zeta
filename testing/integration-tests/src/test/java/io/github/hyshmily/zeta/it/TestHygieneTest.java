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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Repository-wide source, packaging, and build hygiene gates for Zeta test suites. */
@ZetaUnitTest
class TestHygieneTest {

  private static final Logger log = LoggerFactory.getLogger(TestHygieneTest.class);
  private static final Path REPO_ROOT = locateRepoRoot();
  private static final long FILE_SIZE_WARN_BYTES = 25_600L;
  private static final long FILE_SIZE_FAIL_BYTES = 30_720L;
  private static final String SELF_PATH =
    "testing/integration-tests/src/test/java/io/github/hyshmily/zeta/it/TestHygieneTest.java";

  static final List<String> MODULES = List.of(
    "testing/testkit",
    "common",
    "transport-grpc",
    "worker",
    "testing/integration-tests",
    "testing/coverage-report",
    "benchmark",
    "testing/concurrency-verify"
  );
  private static final List<String> EXTRA_TEST_SOURCE_DIRS = List.of(
    "common/src/fuzz/java",
    "testing/concurrency-verify/src/main/java"
  );
  private static final List<String> NON_PUBLISH_POMS = List.of(
    "testing/testkit/pom.xml",
    "worker/pom.xml",
    "testing/integration-tests/pom.xml",
    "testing/coverage-report/pom.xml",
    "benchmark/pom.xml",
    "testing/concurrency-verify/pom.xml"
  );

  private static final Pattern FLAKY_TAG = Pattern.compile("@Tag\\s*\\(\\s*\"flaky\"\\s*\\)");
  private static final Pattern QUARANTINED = Pattern.compile("@Quarantined\\s*\\(");
  private static final Pattern STRING_ATTR = Pattern.compile("(\\w+)\\s*=\\s*\"([^\"]*)\"");
  private static final Pattern ALLOW_REAL_SLEEP = Pattern.compile("@AllowRealSleep\\b");
  private static final Pattern REAL_SLEEP_CALL = Pattern.compile(
    "\\bThread\\s*\\.\\s*sleep\\s*\\(|\\bTimeUnit\\s*\\.\\s*[A-Z_]+\\s*\\.\\s*sleep\\s*\\(|\\bLockSupport\\s*\\.\\s*(?:parkNanos|parkUntil)\\s*\\(|(?<![\\w.])sleep\\s*\\(|\\.wait\\s*\\("
  );
  private static final Pattern TIME_OFFSET_CALL = Pattern.compile("\\bsetTimeOffsetForTest\\s*\\(");

  private static final int MAX_ALLOW_REAL_SLEEP = 5;

  @Test
  void noFlakyTagInTestSources() throws IOException {
    assertThat(findMatches(FLAKY_TAG, false)).as("disallowed @Tag(\"flaky\") occurrences").isEmpty();
  }

  @Test
  void quarantinedAnnotationsCarryCompleteUnexpiredMetadata() throws IOException {
    LocalDate today = LocalDate.now(ZoneOffset.UTC);
    List<String> violations = new ArrayList<>();
    for (Path file : listTestJavaFiles(true)) {
      String rel = relativePath(file);
      String stripped = stripSource(readUtf8(file), false);
      Matcher matcher = QUARANTINED.matcher(stripped);
      while (matcher.find()) {
        int line = lineNumber(stripped, matcher.start());
        int openParen = matcher.end() - 1;
        String args = extractBalancedArgs(stripped, openParen);
        Map<String, String> attrs = parseStringAttributes(args);
        for (String required : List.of("issue", "owner", "reason", "expires")) {
          String value = attrs.get(required);
          if (value == null || value.isBlank()) {
            violations.add(rel + ":" + line + " missing or blank @Quarantined." + required);
          }
        }
        String expires = attrs.get("expires");
        if (expires != null && !expires.isBlank()) {
          try {
            LocalDate expiresDate = LocalDate.parse(expires);
            if (today.isAfter(expiresDate)) {
              violations.add(rel + ":" + line + " expired @Quarantined(expires=\"" + expires + "\")");
            } else if (expiresDate.isAfter(today.plusDays(14))) {
              violations.add(
                rel +
                  ":" +
                  line +
                  " @Quarantined(expires=\"" +
                  expires +
                  "\") exceeds the 14-day SLA (max " +
                  today.plusDays(14) +
                  ")"
              );
            }
          } catch (DateTimeParseException e) {
            violations.add(rel + ":" + line + " invalid @Quarantined.expires date: " + expires);
          }
        }
      }
    }
    assertThat(violations).as("@Quarantined metadata violations").isEmpty();
  }

  @Test
  void nonPublishModulesSkipPublishing() throws IOException {
    List<String> violations = new ArrayList<>();
    for (String pomRel : NON_PUBLISH_POMS) {
      Path pom = REPO_ROOT.resolve(pomRel);
      assertThat(pom).as("module POM must exist: %s", pomRel).isRegularFile();
      if (!readUtf8(pom).contains("<zeta.publish.skip>true</zeta.publish.skip>")) {
        violations.add(pomRel + " missing <zeta.publish.skip>true</zeta.publish.skip>");
      }
    }
    assertThat(violations).as("non-publish POM hygiene violations").isEmpty();
  }

  @Test
  void ciRejectsGoldenUpdateSystemProperty() {
    String ci = System.getenv("CI");
    boolean inCi = ci != null && !ci.isBlank() && !"false".equalsIgnoreCase(ci.trim()) && !"0".equals(ci.trim());
    assertThat(inCi && Boolean.getBoolean("zeta.golden.update"))
      .as("zeta.golden.update must not be enabled in CI")
      .isFalse();
  }

  @Test
  void testSourceFilesRespectSizeGate() throws IOException {
    List<String> violations = new ArrayList<>();
    for (Path file : listTestJavaFiles(false)) {
      String rel = relativePath(file);
      long size = Files.size(file);
      if (size > FILE_SIZE_FAIL_BYTES) {
        violations.add(rel + " is " + size + " bytes (limit " + FILE_SIZE_FAIL_BYTES + ")");
      } else if (size > FILE_SIZE_WARN_BYTES) {
        log.warn("Test source nearing size limit ({} bytes > {}): {}", size, FILE_SIZE_WARN_BYTES, rel);
      }
    }
    assertThat(violations).as("oversized test source files").isEmpty();
  }

  @Test
  void noRealSleepWithoutAllowRealSleepAnnotation() throws IOException {
    List<String> violations = new ArrayList<>();
    for (Path file : listTestJavaFiles(true)) {
      String rel = relativePath(file);
      String stripped = stripSource(readUtf8(file), true);
      violations.addAll(findUnannotatedSleeps(rel, stripped));
    }
    assertThat(violations).as("sleep/parkNanos calls without @AllowRealSleep").isEmpty();
  }

  @Test
  void allowRealSleepCountStaysWithinBudget() throws IOException {
    assertThat(findMatches(ALLOW_REAL_SLEEP, true))
      .as("@AllowRealSleep occurrences must stay <= %d (excluding import lines)", MAX_ALLOW_REAL_SLEEP)
      .hasSizeLessThanOrEqualTo(MAX_ALLOW_REAL_SLEEP);
  }

  @Test
  void noSetTimeOffsetForTestInTests() throws IOException {
    assertThat(findMatches(TIME_OFFSET_CALL, true)).as("disallowed setTimeOffsetForTest usages").isEmpty();
  }

  private static List<String> findMatches(Pattern pattern, boolean stripStrings) throws IOException {
    List<String> matches = new ArrayList<>();
    for (Path file : listTestJavaFiles(true)) {
      String rel = relativePath(file);
      String stripped = stripSource(readUtf8(file), stripStrings);
      Matcher matcher = pattern.matcher(stripped);
      while (matcher.find()) {
        matches.add(rel + ":" + lineNumber(stripped, matcher.start()));
      }
    }
    return matches;
  }

  private static List<Path> listTestJavaFiles(boolean excludeSelf) throws IOException {
    List<Path> files = new ArrayList<>();
    for (String module : MODULES) {
      collectJavaFiles(REPO_ROOT.resolve(module).resolve("src/test/java"), excludeSelf, files);
    }
    for (String extraDir : EXTRA_TEST_SOURCE_DIRS) {
      collectJavaFiles(REPO_ROOT.resolve(extraDir), excludeSelf, files);
    }
    files.sort(null);
    return files;
  }

  private static void collectJavaFiles(Path dir, boolean excludeSelf, List<Path> files) throws IOException {
    if (!Files.isDirectory(dir)) {
      return;
    }
    try (Stream<Path> walk = Files.walk(dir)) {
      walk
        .filter(Files::isRegularFile)
        .filter(p -> p.getFileName().toString().endsWith(".java"))
        .filter(p -> !excludeSelf || !relativePath(p).equals(SELF_PATH))
        .forEach(files::add);
    }
  }

  private static List<String> findUnannotatedSleeps(String rel, String stripped) {
    List<String> violations = new ArrayList<>();
    int length = stripped.length();
    int parenDepth = 0;
    int braceDepth = 0;
    int allowDepth = -1;
    int exemptUntilDepth = -1;
    for (int i = 0; i < length; ) {
      char ch = stripped.charAt(i);
      if (ch == '(') {
        parenDepth++;
        i++;
      } else if (ch == ')') {
        parenDepth = Math.max(0, parenDepth - 1);
        i++;
      } else if (ch == '{') {
        if (allowDepth == braceDepth && parenDepth == 0) {
          exemptUntilDepth = braceDepth;
          allowDepth = -1;
        }
        braceDepth++;
        i++;
      } else if (ch == '}') {
        braceDepth = Math.max(0, braceDepth - 1);
        if (exemptUntilDepth == braceDepth) {
          exemptUntilDepth = -1;
        }
        i++;
      } else if (ch == '@') {
        Matcher allow = ALLOW_REAL_SLEEP.matcher(stripped).useTransparentBounds(true).region(i, length);
        if (allow.lookingAt()) {
          allowDepth = braceDepth;
          i = allow.end();
        } else {
          i++;
        }
      } else if (ch == 'T' || ch == 'L' || ch == 's' || ch == '.') {
        Matcher sleep = REAL_SLEEP_CALL.matcher(stripped).useTransparentBounds(true).region(i, length);
        if (sleep.lookingAt()) {
          if (exemptUntilDepth == -1) {
            violations.add(rel + ":" + lineNumber(stripped, i));
          }
          i = sleep.end();
        } else {
          i++;
        }
      } else {
        i++;
      }
    }
    return violations;
  }

  private static String extractBalancedArgs(String text, int openParen) {
    int depth = 0;
    boolean inString = false;
    for (int i = openParen; i < text.length(); i++) {
      char ch = text.charAt(i);
      if (inString) {
        if (ch == '\\' && i + 1 < text.length()) {
          i++;
        } else if (ch == '"') {
          inString = false;
        }
      } else if (ch == '"') {
        inString = true;
      } else if (ch == '(') {
        depth++;
      } else if (ch == ')' && --depth == 0) {
        return text.substring(openParen + 1, i);
      }
    }
    return text.substring(openParen + 1);
  }

  private static Map<String, String> parseStringAttributes(String arguments) {
    Map<String, String> attrs = new LinkedHashMap<>();
    Matcher matcher = STRING_ATTR.matcher(arguments);
    while (matcher.find()) {
      attrs.put(matcher.group(1), matcher.group(2));
    }
    return attrs;
  }

  private static String stripSource(String source, boolean stripStrings) {
    int length = source.length();
    StringBuilder out = new StringBuilder(length);
    for (int i = 0; i < length; ) {
      char ch = source.charAt(i);
      char next = i + 1 < length ? source.charAt(i + 1) : '\0';
      if (ch == '/' && next == '/') {
        out.append("  ");
        i += 2;
        while (i < length && source.charAt(i) != '\n') {
          out.append(' ');
          i++;
        }
      } else if (ch == '/' && next == '*') {
        out.append("  ");
        i += 2;
        while (i < length) {
          char c = source.charAt(i);
          if (c == '*' && i + 1 < length && source.charAt(i + 1) == '/') {
            out.append("  ");
            i += 2;
            break;
          }
          out.append(c == '\n' ? '\n' : ' ');
          i++;
        }
      } else if (ch == '"' && next == '"' && i + 2 < length && source.charAt(i + 2) == '"') {
        out.append("\"\"\"");
        i += 3;
        while (i < length) {
          if (source.charAt(i) == '"' && i + 2 < length && source.charAt(i + 1) == '"' && source.charAt(i + 2) == '"') {
            out.append("\"\"\"");
            i += 3;
            break;
          }
          char c = source.charAt(i);
          if (c == '\\' && i + 1 < length) {
            char escaped = source.charAt(i + 1);
            out.append(stripStrings ? ' ' : c).append(escaped == '\n' ? '\n' : (stripStrings ? ' ' : escaped));
            i += 2;
          } else {
            out.append(c == '\n' ? '\n' : (stripStrings ? ' ' : c));
            i++;
          }
        }
      } else if (ch == '"' || ch == '\'') {
        char quote = ch;
        out.append(quote);
        i++;
        while (i < length) {
          char c = source.charAt(i);
          if (c == '\\' && i + 1 < length) {
            char escaped = source.charAt(i + 1);
            out.append(stripStrings ? ' ' : c).append(escaped == '\n' ? '\n' : (stripStrings ? ' ' : escaped));
            i += 2;
          } else if (c == quote) {
            out.append(quote);
            i++;
            break;
          } else {
            out.append(c == '\n' ? '\n' : (stripStrings ? ' ' : c));
            i++;
          }
        }
      } else {
        out.append(ch);
        i++;
      }
    }
    return out.toString();
  }

  private static int lineNumber(String text, int offset) {
    int line = 1;
    for (int i = 0; i < offset; i++) {
      if (text.charAt(i) == '\n') {
        line++;
      }
    }
    return line;
  }

  private static String readUtf8(Path path) throws IOException {
    return Files.readString(path, StandardCharsets.UTF_8);
  }

  private static String relativePath(Path path) {
    return REPO_ROOT.relativize(path.toAbsolutePath().normalize()).toString().replace('\\', '/');
  }

  static Path locateRepoRoot() {
    String configured = System.getProperty("maven.multiModuleProjectDirectory");
    if (configured != null && !configured.isBlank()) {
      Path candidate = Path.of(configured).toAbsolutePath().normalize();
      if (isRepoRoot(candidate)) {
        return candidate;
      }
    }
    Path cursor = Path.of("").toAbsolutePath().normalize();
    while (cursor != null) {
      if (isRepoRoot(cursor)) {
        return cursor;
      }
      cursor = cursor.getParent();
    }
    throw new IllegalStateException("Could not locate repository root containing a multi-module pom.xml");
  }

  private static boolean isRepoRoot(Path directory) {
    Path pom = directory.resolve("pom.xml");
    if (!Files.isRegularFile(pom)) {
      return false;
    }
    try {
      return Files.readString(pom, StandardCharsets.UTF_8).contains("<modules>");
    } catch (IOException e) {
      return false;
    }
  }
}
