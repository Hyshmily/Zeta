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
package io.github.hyshmily.zeta.annotation.support;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.policy.KeyFormat;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("NamespaceKeys")
class NamespaceKeysTest {

  @Test
  @DisplayName("TYPED keeps the canonical self-delimiting key")
  void typedKey() {
    NamespaceKeys keys = new NamespaceKeys(KeyFormat.TYPED);
    KeyEncoding encoding = keys.encodingOf("users");

    assertThat(encoding.physicalPrefix()).isEqualTo("users\u0000");
    assertThat(encoding.encodeSingle("42")).isEqualTo("users\u0000[s2:42]");
  }

  @Test
  @DisplayName("a per-namespace override selects PLAIN")
  void plainKey() {
    NamespaceKeys keys = new NamespaceKeys(KeyFormat.TYPED, Map.of("users", KeyFormat.PLAIN));
    KeyEncoding encoding = keys.encodingOf("users");

    assertThat(encoding.physicalPrefix()).isEqualTo("users:");
    assertThat(encoding.encodeSingle(42L)).isEqualTo("users:42");
    assertThat(encoding.encodeSingle("42")).isEqualTo("users:42");
  }

  @Test
  @DisplayName("PLAIN refuses a multi-argument default key")
  void plainRefusesMultiArgumentKey() {
    NamespaceKeys keys = new NamespaceKeys(KeyFormat.TYPED, Map.of("users", KeyFormat.PLAIN));
    KeyEncoding encoding = keys.encodingOf("users");

    assertThatThrownBy(() -> encoding.encodeArgs(new Object[] { 1L, 2L }))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot use a default key");
  }

  @Test
  @DisplayName("PLAIN refuses the zero-argument default key too")
  void plainRefusesZeroArgumentDefaultKey() {
    NamespaceKeys keys = new NamespaceKeys(KeyFormat.TYPED, Map.of("users", KeyFormat.PLAIN));

    assertThatThrownBy(() -> keys.encodingOf("users").encodeArgs(new Object[0]))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("cannot use a default key");
  }

  @Test
  @DisplayName("the logical namespace name rejects both delimiters")
  void nameValidation() {
    NamespaceKeys keys = new NamespaceKeys(KeyFormat.TYPED);

    assertThatThrownBy(() -> keys.encodingOf("us:ers"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("must not contain");
    assertThatThrownBy(() -> keys.encodingOf("us\u0000ers"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("must not contain");
    assertThatThrownBy(() -> new NamespaceKeys(KeyFormat.TYPED, Map.of("us:ers", KeyFormat.PLAIN)))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("must not contain");
  }

  @Test
  @DisplayName("one namespace always resolves to the same encoder")
  void encodingIsCached() {
    NamespaceKeys keys = new NamespaceKeys(KeyFormat.TYPED);

    assertThat(keys.encodingOf("users")).isSameAs(keys.encodingOf("users"));
    assertThat(keys.physicalPrefixOf("users")).isEqualTo("users\u0000");
  }

  @Test
  @DisplayName("formats reports the configured overrides only")
  void formatsReportsOverrides() {
    NamespaceKeys keys = new NamespaceKeys(KeyFormat.TYPED, Map.of("users", KeyFormat.PLAIN));

    assertThat(keys.formats()).containsExactly(Map.entry("users", KeyFormat.PLAIN));
    assertThat(keys.formatOf("users")).isEqualTo(KeyFormat.PLAIN);
    assertThat(keys.formatOf("orders")).isEqualTo(KeyFormat.TYPED);
  }
}
