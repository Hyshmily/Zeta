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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CacheKeysPolicy}: key validity, collection filtering and log rendering. A key is
 * the caller's own string — nothing is prefixed, encoded or decoded.
 */
@ZetaUnitTest
class CacheKeysPolicyTest {

  @Test
  @DisplayName("a null key is invalid")
  void invalidCacheKey_null_shouldReturnTrue() {
    assertThat(CacheKeysPolicy.invalidCacheKey((String) null)).isTrue();
  }

  @Test
  @DisplayName("empty and whitespace-only keys are invalid")
  void invalidCacheKey_blank_shouldReturnTrue() {
    assertThat(CacheKeysPolicy.invalidCacheKey("")).isTrue();
    assertThat(CacheKeysPolicy.invalidCacheKey("   ")).isTrue();
  }

  @Test
  @DisplayName("common business keys are valid")
  void invalidCacheKey_valid_shouldReturnFalse() {
    assertThat(CacheKeysPolicy.invalidCacheKey("validKey")).isFalse();
    assertThat(CacheKeysPolicy.invalidCacheKey("user:123")).isFalse();
  }

  @Test
  @DisplayName("tab, newline and other whitespace-only keys are invalid")
  void invalidCacheKey_tabAndNewline_shouldReturnTrue() {
    assertThat(CacheKeysPolicy.invalidCacheKey("\t")).isTrue();
    assertThat(CacheKeysPolicy.invalidCacheKey("\n")).isTrue();
    assertThat(CacheKeysPolicy.invalidCacheKey("\r\n")).isTrue();
    assertThat(CacheKeysPolicy.invalidCacheKey(" \t ")).isTrue();
  }

  @Test
  @DisplayName("Unicode keys are valid")
  void invalidCacheKey_unicode_shouldReturnFalse() {
    assertThat(CacheKeysPolicy.invalidCacheKey("键")).isFalse();
    assertThat(CacheKeysPolicy.invalidCacheKey("ключ")).isFalse();
    assertThat(CacheKeysPolicy.invalidCacheKey("schlüssel")).isFalse();
    assertThat(CacheKeysPolicy.invalidCacheKey("\u2603")).isFalse();
  }

  @Test
  @DisplayName("a very long key is still valid")
  void invalidCacheKey_veryLong_shouldReturnFalse() {
    String longKey = "k" + "a".repeat(10_000);
    assertThat(CacheKeysPolicy.invalidCacheKey(longKey)).isFalse();
  }

  @Test
  @DisplayName("a key of only special characters is valid")
  void invalidCacheKey_specialChars_shouldReturnFalse() {
    assertThat(CacheKeysPolicy.invalidCacheKey("!@#$%^&*()")).isFalse();
    assertThat(CacheKeysPolicy.invalidCacheKey("user:123:profile:")).isFalse();
  }

  @Test
  @DisplayName("a flat key with prefix-overlapping segments is valid and unchanged")
  void flatKeyShapes_shouldBeValid() {
    assertThat(CacheKeysPolicy.invalidCacheKey("users:vip:42")).isFalse();
    assertThat(CacheKeysPolicy.invalidCacheKey("app:v1:orders:9")).isFalse();
  }

  @Test
  @DisplayName("requireValidKey and requireValidPrefix reject null and blank with IllegalArgumentException")
  void requireValid_rejectsNullAndBlank() {
    assertThatCode(() -> CacheKeysPolicy.requireValidKey("users:1")).doesNotThrowAnyException();
    assertThatCode(() -> CacheKeysPolicy.requireValidPrefix("users:")).doesNotThrowAnyException();
    assertThatThrownBy(() -> CacheKeysPolicy.requireValidKey(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> CacheKeysPolicy.requireValidKey("  ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> CacheKeysPolicy.requireValidPrefix(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> CacheKeysPolicy.requireValidPrefix("")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  @DisplayName("distinctValidKeys collapses duplicates, preserves order, and rejects null or blank keys")
  void distinctValidKeys_shouldDropInvalidCollapseDuplicatesAndKeepOrder() {
    assertThat(CacheKeysPolicy.distinctValidKeys(Arrays.asList("k1", "k2", "k1"))).containsExactly("k1", "k2");
    assertThatThrownBy(() -> CacheKeysPolicy.distinctValidKeys(Arrays.asList("k1", null, "k2"))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> CacheKeysPolicy.distinctValidKeys(Arrays.asList("k1", " ", "k2"))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> CacheKeysPolicy.distinctValidKeys(Arrays.asList("k1", ""))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  @DisplayName("distinctValidKeys handles singleton and empty collections and rejects all-invalid inputs")
  void distinctValidKeys_singletonEmptyAndAllInvalid() {
    assertThat(CacheKeysPolicy.distinctValidKeys(List.of("only"))).containsExactly("only");
    assertThatThrownBy(() -> CacheKeysPolicy.distinctValidKeys(Arrays.asList((String) null))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> CacheKeysPolicy.distinctValidKeys(Arrays.asList(null, "", "  "))).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThat(CacheKeysPolicy.distinctValidKeys(List.of())).isEmpty();
  }

  @Test
  @DisplayName("log rendering escapes control characters")
  void formatForLog_shouldEscapeControlCharacters() {
    assertThat(CacheKeysPolicy.formatForLog("users")).isEqualTo("users");
    assertThat(CacheKeysPolicy.formatForLog("users:42")).isEqualTo("users:42");
    assertThat(CacheKeysPolicy.formatForLog("a\u0000b")).isEqualTo("a\\u0000b");
    assertThat(CacheKeysPolicy.formatForLog("a\nb")).isEqualTo("a\\u000ab");
    assertThat(CacheKeysPolicy.formatForLog("键")).isEqualTo("键");
  }
}
