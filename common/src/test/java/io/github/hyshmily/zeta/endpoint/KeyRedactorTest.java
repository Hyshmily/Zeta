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
package io.github.hyshmily.zeta.endpoint;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import org.junit.jupiter.api.Test;

@ZetaUnitTest
class KeyRedactorTest {

  @Test
  void rendersATokenThatCarriesNoPartOfTheKey() {
    String key = "13800000000";

    String rendered = KeyRedactor.of(false).redact(key);

    assertThat(rendered).matches("k#[0-9a-f]{12}\\(len=11\\)");
    assertThat(rendered).doesNotContain(key);
  }

  @Test
  void rendersTheSameKeyIdenticallyWithinOneProcess() {
    KeyRedactor redactor = KeyRedactor.of(false);

    assertThat(redactor.redact("user:42")).isEqualTo(redactor.redact("user:42"));
    assertThat(redactor.redact("user:42")).isNotEqualTo(redactor.redact("user:43"));
  }

  @Test
  void distinctLengthsStayDistinguishable() {
    assertThat(KeyRedactor.of(false).redact("a")).endsWith("(len=1)");
    assertThat(KeyRedactor.of(false).redact("abcdef")).endsWith("(len=6)");
  }

  @Test
  void exposingRendersTheKeyVerbatim() {
    assertThat(KeyRedactor.of(true).redact("user:42")).isEqualTo("user:42");
  }

  @Test
  void nullPassesThrough() {
    assertThat(KeyRedactor.of(false).redact(null)).isNull();
    assertThat(KeyRedactor.of(true).redact(null)).isNull();
  }
}
